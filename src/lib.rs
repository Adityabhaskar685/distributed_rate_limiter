use dashmap::DashMap;
use redis::{aio::ConnectionManager, Script};
use serde::{Deserialize, Serialize};
use std::hash::{Hash, Hasher};
use std::str;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use twox_hash::XxHash64;

#[derive(Error, Debug)]
pub enum RateLimitError {
    #[error("Redis error: {0}")]
    Redis(#[from] redis::RedisError),

    #[error("Rate Limit exceeded")]
    LimitExceeded,

    #[error("Invalid configuration: {0}")]
    InvalidConfig(String),
}

pub type Result<T> = std::result::Result<T, RateLimitError>;

fn validate_positive_finite(value: f64, name: &str) -> Result<()> {
    if !value.is_finite() || value <= 0.0 {
        return Err(RateLimitError::InvalidConfig(format!(
            "{} must be positive and finite",
            name
        )));
    }
    Ok(())
}

/// Configuration for token bucket rate limiting
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimitConfig {
    /// Maximum number of tokens (burst capacity)
    pub capacity: f64,
    /// Tokens refilled per second
    pub refill_rate: f64,
}

impl RateLimitConfig {
    pub fn new(capacity: f64, refill_rate: f64) -> Result<Self> {
        validate_positive_finite(capacity, "Capacity")?;
        validate_positive_finite(refill_rate, "Refill rate")?;
        Ok(Self {
            capacity,
            refill_rate,
        })
    }

    /// Create preset configurations
    pub fn free_tier() -> Self {
        Self {
            capacity: 100.0,
            refill_rate: 1.0,
        }
    }
    pub fn pro_tier() -> Self {
        Self {
            capacity: 1000.0,
            refill_rate: 10.0,
        }
    }

    pub fn enterprise_tier() -> Self {
        Self {
            capacity: 10000.0,
            refill_rate: 100.0,
        }
    }
}

/// Response from rate limit check
#[derive(Debug, Clone)]
pub struct RateLimitResult {
    pub allowed: bool,
    pub remaining_tokens: f64,
    pub retry_after_ms: Option<u64>,
}

fn redis_type_error(message: &'static str) -> redis::RedisError {
    redis::RedisError::from((redis::ErrorKind::UnexpectedReturnType, message))
}

fn script_value_to_f64(value: redis::Value) -> std::result::Result<f64, redis::RedisError> {
    match value {
        redis::Value::Int(value) => Ok(value as f64),
        redis::Value::Double(value) => Ok(value),
        redis::Value::BulkString(bytes) => {
            let text =
                str::from_utf8(&bytes).map_err(|_| redis_type_error("script returned non-utf8"))?;
            text.parse::<f64>()
                .map_err(|_| redis_type_error("script returned non-numeric"))
        }
        redis::Value::SimpleString(text) => text
            .parse::<f64>()
            .map_err(|_| redis_type_error("script returned non-numeric")),
        _ => Err(redis_type_error("script returned unexpected type")),
    }
}

fn parse_script_result(
    values: Vec<redis::Value>,
) -> std::result::Result<RateLimitResult, redis::RedisError> {
    let mut iter = values.into_iter();
    let allowed_raw = script_value_to_f64(
        iter.next()
            .ok_or_else(|| redis_type_error("script missing allowed flag"))?,
    )?;
    let remaining_tokens = script_value_to_f64(
        iter.next()
            .ok_or_else(|| redis_type_error("script missing token count"))?,
    )?;
    let retry_after_raw = script_value_to_f64(
        iter.next()
            .ok_or_else(|| redis_type_error("script missing retry after"))?,
    )?;

    let allowed = allowed_raw >= 1.0;
    let retry_after_ms = if retry_after_raw > 0.0 {
        Some(retry_after_raw.ceil() as u64)
    } else {
        None
    };

    Ok(RateLimitResult {
        allowed,
        remaining_tokens,
        retry_after_ms,
    })
}

/// Lua script for atomic token bucket operaitons
const TOKEN_BUCKET_SCRIPT: &str = include_str!("../lua_scripts/token_bucket_script.lua");

const LOCAL_CACHE_TTL: Duration = Duration::from_secs(3600);
#[cfg(test)]
const LOCAL_CACHE_MAX_ENTRIES: usize = 8;
#[cfg(not(test))]
const LOCAL_CACHE_MAX_ENTRIES: usize = 100_000;

/// Single Redis shard with connection pool
pub struct RedisShard {
    connection: ConnectionManager,
    script: Script,
}

impl RedisShard {
    pub async fn new(redis_url: &str) -> Result<Self> {
        let client = redis::Client::open(redis_url)?;
        let connection = ConnectionManager::new(client).await?;
        let script = Script::new(TOKEN_BUCKET_SCRIPT);

        Ok(Self { connection, script })
    }

    async fn check_limit_internal(
        &self,
        user_id: &str,
        config: &RateLimitConfig,
        requested_tokens: f64,
    ) -> Result<RateLimitResult> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs_f64();

        let key = format!("ratelimit:{}", user_id);

        let mut conn = self.connection.clone();

        let result: Vec<redis::Value> = self
            .script
            .key(&key)
            .arg(config.capacity)
            .arg(config.refill_rate)
            .arg(now)
            .arg(requested_tokens)
            .invoke_async(&mut conn)
            .await?;
        let result = parse_script_result(result)?;

        Ok(result)
    }
}

/// Distributed rate limiter with consistent hashing
pub struct DistributedRateLimiter {
    shards: Vec<Arc<RedisShard>>,
    num_shards: usize,
    // Circuit breaker state per shard
    circuit_breakers: Arc<DashMap<usize, CircuitBreaker>>,
    // Local fallback cache
    local_cache: Arc<DashMap<String, LocalBucket>>,
}

impl DistributedRateLimiter {
    /// Create a new distributed rate limiter with multiple Redis shards
    pub async fn new(redis_urls: Vec<String>) -> Result<Self> {
        if redis_urls.is_empty() {
            return Err(RateLimitError::InvalidConfig(
                "At least one Redis URL required".to_string(),
            ));
        }

        let mut shards = Vec::new();
        for url in redis_urls {
            let shard = RedisShard::new(&url).await?;
            shards.push(Arc::new(shard));
        }

        let num_shards = shards.len();
        Ok(Self {
            shards,
            num_shards,
            circuit_breakers: Arc::new(DashMap::new()),
            local_cache: Arc::new(DashMap::new()),
        })
    }

    /// Get shard index using consistent hashing
    #[inline(always)]
    fn get_shard_index(&self, user_id: &str) -> usize {
        let mut hasher = XxHash64::with_seed(0);
        user_id.hash(&mut hasher);
        let key = hasher.finish();
        jump_consistent_hash(key, self.num_shards as i32) as usize
    }

    /// Check rate limit for a user
    pub async fn check_rate_limit(
        &self,
        user_id: &str,
        config: &RateLimitConfig,
    ) -> Result<RateLimitResult> {
        self.check_rate_limit_with_cost(user_id, config, 1.0).await
    }

    /// Check rate limit with custom token cost
    pub async fn check_rate_limit_with_cost(
        &self,
        user_id: &str,
        config: &RateLimitConfig,
        cost: f64,
    ) -> Result<RateLimitResult> {
        validate_positive_finite(config.capacity, "Capacity")?;
        validate_positive_finite(config.refill_rate, "Refill rate")?;
        validate_positive_finite(cost, "Cost")?;

        let shard_idx = self.get_shard_index(user_id);
        let shard = &self.shards[shard_idx];

        // Check circuit breaker
        {
            let mut circuit_breaker = self
                .circuit_breakers
                .entry(shard_idx)
                .or_insert_with(|| CircuitBreaker::new());

            if circuit_breaker.is_open() {
                tracing::warn!(
                    "Circuit breaker open for shard {}, using local fallback",
                    shard_idx
                );
                return self.check_local_limit(user_id, config, cost);
            }

            if circuit_breaker.state == CircuitBreakerState::HalfOpen
                && !circuit_breaker.try_acquire_half_open()
            {
                return self.check_local_limit(user_id, config, cost);
            }
        }

        // Try Redis
        let result = shard.check_limit_internal(user_id, config, cost).await;

        let mut circuit_breaker = self
            .circuit_breakers
            .entry(shard_idx)
            .or_insert_with(|| CircuitBreaker::new());

        match result {
            Ok(result) => {
                circuit_breaker.record_success();
                Ok(result)
            }
            Err(e) => {
                circuit_breaker.record_failure();
                tracing::error!(
                    "Redis error on shard {}: {}, failing back to local",
                    shard_idx,
                    e
                );
                self.check_local_limit(user_id, config, cost)
            }
        }
    }

    fn evict_local_cache_if_needed(&self, user_id: &str) {
        if self.local_cache.len() < LOCAL_CACHE_MAX_ENTRIES {
            return;
        }
        if self.local_cache.contains_key(user_id) {
            return;
        }

        let key_to_remove = {
            let mut candidate = None;
            for entry in self.local_cache.iter() {
                if entry.value().is_expired() {
                    candidate = Some(entry.key().clone());
                    break;
                }
                if candidate.is_none() {
                    candidate = Some(entry.key().clone());
                }
            }
            candidate
        };

        if let Some(key) = key_to_remove {
            self.local_cache.remove(&key);
        }
    }

    /// Fallback to local in-memory rate limiting
    fn check_local_limit(
        &self,
        user_id: &str,
        config: &RateLimitConfig,
        cost: f64,
    ) -> Result<RateLimitResult> {
        self.evict_local_cache_if_needed(user_id);
        let mut entry = self
            .local_cache
            .entry(user_id.to_string())
            .or_insert_with(|| LocalBucket::new(config.clone()));

        if entry.is_expired() {
            *entry = LocalBucket::new(config.clone());
        } else {
            entry.update_config(config);
            entry.refill();
            entry.touch();
        }

        if entry.tokens >= cost {
            entry.tokens -= cost;
            Ok(RateLimitResult {
                allowed: true,
                remaining_tokens: entry.tokens,
                retry_after_ms: None,
            })
        } else {
            let tokens_needed = cost - entry.tokens;
            let retry_after_ms = ((tokens_needed / config.refill_rate) * 1000.0).ceil() as u64;

            Ok(RateLimitResult {
                allowed: false,
                remaining_tokens: entry.tokens,
                retry_after_ms: Some(retry_after_ms),
            })
        }
    }

    /// Get statistics about the rate limiter
    pub fn stats(&self) -> RateLimiterStats {
        let mut total_circuit_breaker_open = 0;
        let mut total_circuit_breaker_half_open = 0;

        for cb in self.circuit_breakers.iter() {
            if matches!(cb.state, CircuitBreakerState::Open) {
                total_circuit_breaker_open += 1;
            } else if cb.is_half_open() {
                total_circuit_breaker_half_open += 1;
            }
        }

        RateLimiterStats {
            num_shards: self.num_shards,
            local_cache_size: self.local_cache.len(),
            circuit_breaker_open: total_circuit_breaker_open,
            circuit_breaker_half_open: total_circuit_breaker_half_open,
        }
    }
}

#[derive(Debug)]
pub struct RateLimiterStats {
    pub num_shards: usize,
    pub local_cache_size: usize,
    pub circuit_breaker_open: usize,
    pub circuit_breaker_half_open: usize,
}

/// Local in-memory token bucket (fallback)
#[derive(Debug, Clone)]
struct LocalBucket {
    tokens: f64,
    last_refill: Instant,
    last_access: Instant,
    config: RateLimitConfig,
}

impl LocalBucket {
    fn new(config: RateLimitConfig) -> Self {
        let now = Instant::now();
        Self {
            tokens: config.capacity,
            last_refill: now,
            last_access: now,
            config,
        }
    }

    fn update_config(&mut self, config: &RateLimitConfig) {
        if self.config.capacity != config.capacity || self.config.refill_rate != config.refill_rate {
            self.config = config.clone();
            if self.tokens > self.config.capacity {
                self.tokens = self.config.capacity;
            }
        }
    }

    fn touch(&mut self) {
        self.last_access = Instant::now();
    }

    fn is_expired(&self) -> bool {
        self.last_access.elapsed() > LOCAL_CACHE_TTL
    }

    fn refill(&mut self) {
        let now = Instant::now();
        let time_passed = now.duration_since(self.last_refill).as_secs_f64();

        self.tokens =
            (self.tokens + time_passed * self.config.refill_rate).min(self.config.capacity);
        self.last_refill = now;
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum CircuitBreakerState {
    Closed,
    Open,
    HalfOpen,
}

#[derive(Debug)]
struct CircuitBreaker {
    failure_count: u32,
    last_failure_time: Option<Instant>,
    state: CircuitBreakerState,
    half_open_in_flight: bool,
}

impl CircuitBreaker {
    const FAILURE_THRESHOLD: u32 = 5;
    const TIMEOUT_SECONDS: u64 = 30;

    fn new() -> Self {
        Self {
            failure_count: 0,
            last_failure_time: None,
            state: CircuitBreakerState::Closed,
            half_open_in_flight: false,
        }
    }

    fn is_open(&mut self) -> bool {
        match self.state {
            CircuitBreakerState::Open => {
                // Check if timeout has elapsed
                if let Some(last_failure_time) = self.last_failure_time {
                    if last_failure_time.elapsed().as_secs() > Self::TIMEOUT_SECONDS {
                        self.state = CircuitBreakerState::HalfOpen;
                        self.half_open_in_flight = false;
                        return false; // Transition to half-open
                    }
                }
                true
            }
            _ => false,
        }
    }

    fn try_acquire_half_open(&mut self) -> bool {
        if self.state == CircuitBreakerState::HalfOpen && !self.half_open_in_flight {
            self.half_open_in_flight = true;
            return true;
        }
        false
    }

    fn is_half_open(&self) -> bool {
        self.state == CircuitBreakerState::HalfOpen
    }

    fn record_success(&mut self) {
        self.failure_count = 0;
        self.state = CircuitBreakerState::Closed;
        self.half_open_in_flight = false;
    }

    fn record_failure(&mut self) {
        self.failure_count += 1;
        self.last_failure_time = Some(Instant::now());
        self.half_open_in_flight = false;

        if self.state == CircuitBreakerState::HalfOpen
            || self.failure_count >= Self::FAILURE_THRESHOLD
        {
            self.state = CircuitBreakerState::Open;
        }
    }
}

#[inline(always)]
fn jump_consistent_hash(mut key: u64, num_buckets: i32) -> i32 {
    let mut b: i64 = -1;
    let mut j: i64 = 0;

    while j < num_buckets as i64 {
        b = j;
        key = key.wrapping_mul(2862933555777941757).wrapping_add(1);
        j = ((b + 1) as f64 * (1u64 << 31) as f64 / ((key >> 33) + 1) as f64) as i64;
    }

    b as i32
}

#[cfg(test)]
mod circuit_breaker_tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn move_to_half_open(cb: &mut CircuitBreaker) {
        for _ in 0..CircuitBreaker::FAILURE_THRESHOLD {
            cb.record_failure();
        }
        cb.last_failure_time = Some(
            Instant::now() - Duration::from_secs(CircuitBreaker::TIMEOUT_SECONDS + 1),
        );
        assert!(!cb.is_open());
        assert_eq!(cb.state, CircuitBreakerState::HalfOpen);
    }

    #[test]
    fn circuit_breaker_opens_after_threshold() {
        let mut cb = CircuitBreaker::new();
        for _ in 0..(CircuitBreaker::FAILURE_THRESHOLD - 1) {
            cb.record_failure();
        }
        assert_eq!(cb.state, CircuitBreakerState::Closed);

        cb.record_failure();
        assert_eq!(cb.state, CircuitBreakerState::Open);
    }

    #[test]
    fn circuit_breaker_transitions_to_half_open_after_timeout() {
        let mut cb = CircuitBreaker::new();
        for _ in 0..CircuitBreaker::FAILURE_THRESHOLD {
            cb.record_failure();
        }
        assert_eq!(cb.state, CircuitBreakerState::Open);

        cb.last_failure_time = Some(
            Instant::now() - Duration::from_secs(CircuitBreaker::TIMEOUT_SECONDS + 1),
        );
        assert!(!cb.is_open());
        assert_eq!(cb.state, CircuitBreakerState::HalfOpen);
    }

    #[test]
    fn circuit_breaker_closes_on_success_from_half_open() {
        let mut cb = CircuitBreaker::new();
        move_to_half_open(&mut cb);

        cb.record_success();
        assert_eq!(cb.state, CircuitBreakerState::Closed);
        assert_eq!(cb.failure_count, 0);
    }

    #[test]
    fn circuit_breaker_reopens_on_failure_from_half_open() {
        let mut cb = CircuitBreaker::new();
        move_to_half_open(&mut cb);

        cb.record_failure();
        assert_eq!(cb.state, CircuitBreakerState::Open);
    }

    #[test]
    fn circuit_breaker_allows_single_half_open_probe() {
        let mut cb = CircuitBreaker::new();
        move_to_half_open(&mut cb);

        assert!(cb.try_acquire_half_open());
        assert!(!cb.try_acquire_half_open());

        cb.record_success();
        assert_eq!(cb.state, CircuitBreakerState::Closed);
    }
}

#[cfg(test)]
mod rate_limiter_tests {
    use super::*;
    use dashmap::DashMap;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    fn local_only_limiter() -> DistributedRateLimiter {
        DistributedRateLimiter {
            shards: Vec::new(),
            num_shards: 1,
            circuit_breakers: Arc::new(DashMap::new()),
            local_cache: Arc::new(DashMap::new()),
        }
    }

    #[test]
    fn validate_positive_finite_rejects_invalid_values() {
        assert!(validate_positive_finite(0.0, "Cost").is_err());
        assert!(validate_positive_finite(-1.0, "Cost").is_err());
        assert!(validate_positive_finite(f64::NAN, "Cost").is_err());
        assert!(validate_positive_finite(f64::INFINITY, "Cost").is_err());
        assert!(validate_positive_finite(1.0, "Cost").is_ok());
    }

    #[test]
    fn parse_script_result_handles_fractional_tokens() {
        let values = vec![
            redis::Value::Int(1),
            redis::Value::BulkString(b"3.5".to_vec()),
            redis::Value::BulkString(b"0".to_vec()),
        ];
        let result = parse_script_result(values).unwrap();

        assert!(result.allowed);
        assert!((result.remaining_tokens - 3.5).abs() < 1e-9);
        assert_eq!(result.retry_after_ms, None);
    }

    #[test]
    fn local_cache_updates_config_on_access() {
        let limiter = local_only_limiter();
        let config_a = RateLimitConfig::new(10.0, 1.0).unwrap();
        let config_b = RateLimitConfig::new(5.0, 2.0).unwrap();

        limiter
            .check_local_limit("user", &config_a, 1.0)
            .unwrap();
        limiter
            .check_local_limit("user", &config_b, 1.0)
            .unwrap();

        let entry = limiter.local_cache.get("user").unwrap();
        assert_eq!(entry.config.capacity, 5.0);
        assert_eq!(entry.config.refill_rate, 2.0);
        assert!(entry.tokens <= entry.config.capacity);
    }

    #[test]
    fn local_cache_evicts_expired_entries_at_capacity() {
        let limiter = local_only_limiter();
        let config = RateLimitConfig::new(10.0, 1.0).unwrap();

        for i in 0..LOCAL_CACHE_MAX_ENTRIES {
            let user_id = format!("user_{i}");
            limiter
                .check_local_limit(&user_id, &config, 1.0)
                .unwrap();
        }

        let expired_key = "user_0".to_string();
        {
            let mut entry = limiter.local_cache.get_mut(&expired_key).unwrap();
            entry.last_access = Instant::now() - (LOCAL_CACHE_TTL + Duration::from_secs(1));
        }

        limiter
            .check_local_limit("user_new", &config, 1.0)
            .unwrap();

        assert_eq!(limiter.local_cache.len(), LOCAL_CACHE_MAX_ENTRIES);
        assert!(!limiter.local_cache.contains_key(&expired_key));
    }
}
