use std::sync::{Mutex, MutexGuard};

use crate::circuit_breaker::{CircuitBreaker, CircuitBreakerState, Ticket};
use crate::config::{
    RateLimitConfig, RateLimitResult, RateLimiterOptions, validate_positive_finite,
};
use crate::error::{RateLimitError, Result};
use crate::hashing::shard_index;
use crate::local::LocalLimiter;
use crate::shard::RedisShard;

/// Distributed rate limiter with consistent hashing
pub struct DistributedRateLimiter {
    shards: Vec<RedisShard>,
    /// One circuit breaker per shard, same index as `shards`.
    breakers: Vec<Mutex<CircuitBreaker>>,
    /// Local fallback limiter
    local: LocalLimiter,
}

impl DistributedRateLimiter {
    /// Create a limiter over the given Redis shards, with default options.
    ///
    /// Every app server must pass the same URLs in the same order, or users
    /// will be routed to different shards by different servers.
    pub async fn new(redis_urls: Vec<String>) -> Result<Self> {
        Self::with_options(redis_urls, RateLimiterOptions::default()).await
    }

    /// Create a limiter over the given Redis shards.
    pub async fn with_options(
        redis_urls: Vec<String>,
        options: RateLimiterOptions,
    ) -> Result<Self> {
        if redis_urls.is_empty() {
            return Err(RateLimitError::InvalidConfig(
                "At least one Redis URL required".to_string(),
            ));
        }

        let mut shards = Vec::with_capacity(redis_urls.len());
        for url in &redis_urls {
            shards.push(RedisShard::new(url, &options).await?);
        }
        let breakers = (0..shards.len())
            .map(|_| {
                Mutex::new(CircuitBreaker::new(
                    options.failure_threshold,
                    options.open_timeout,
                ))
            })
            .collect();

        Ok(Self {
            shards,
            breakers,
            local: LocalLimiter::new(),
        })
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
        if cost > config.capacity {
            // Such a request could never be allowed, so a retry time would lie.
            return Err(RateLimitError::InvalidConfig(format!(
                "Cost {} exceeds bucket capacity {}",
                cost, config.capacity
            )));
        }

        let shard_idx = shard_index(user_id, self.shards.len());

        let Some(ticket) = self.breaker(shard_idx).admit() else {
            tracing::debug!(
                shard = shard_idx,
                "circuit breaker open, using local fallback"
            );
            return Ok(self.local.check(user_id, config, cost));
        };

        // If this future is dropped while awaiting Redis, the guard tells the
        // breaker, so a cancelled probe cannot leave it half-open forever.
        let attempt = Attempt {
            breaker: &self.breakers[shard_idx],
            ticket: Some(ticket),
        };

        match self.shards[shard_idx]
            .check_limit(user_id, config, cost)
            .await
        {
            Ok(result) => {
                attempt.finish(true);
                Ok(result)
            }
            Err(e) => {
                attempt.finish(false);
                tracing::error!(shard = shard_idx, error = %e, "Redis error, falling back to local");
                Ok(self.local.check(user_id, config, cost))
            }
        }
    }

    /// Get statistics about the rate limiter
    pub fn stats(&self) -> RateLimiterStats {
        let mut open = 0;
        let mut half_open = 0;
        for idx in 0..self.breakers.len() {
            match self.breaker(idx).effective_state() {
                CircuitBreakerState::Open => open += 1,
                CircuitBreakerState::HalfOpen => half_open += 1,
                CircuitBreakerState::Closed => {}
            }
        }

        RateLimiterStats {
            num_shards: self.shards.len(),
            local_cache_size: self.local.len(),
            circuit_breaker_open: open,
            circuit_breaker_half_open: half_open,
        }
    }

    fn breaker(&self, idx: usize) -> MutexGuard<'_, CircuitBreaker> {
        lock(&self.breakers[idx])
    }
}

/// Breaker state is always left consistent, so a panic elsewhere while the
/// lock was held is no reason to stop rate limiting.
fn lock(m: &Mutex<CircuitBreaker>) -> MutexGuard<'_, CircuitBreaker> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// One in-flight Redis request admitted by a circuit breaker.
struct Attempt<'a> {
    breaker: &'a Mutex<CircuitBreaker>,
    ticket: Option<Ticket>,
}

impl Attempt<'_> {
    fn finish(mut self, ok: bool) {
        if let Some(ticket) = self.ticket.take() {
            let mut breaker = lock(self.breaker);
            if ok {
                breaker.on_success(ticket);
            } else {
                breaker.on_failure(ticket);
            }
        }
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        if let Some(ticket) = self.ticket.take() {
            lock(self.breaker).on_abandoned(ticket);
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
