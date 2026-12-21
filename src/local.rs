use dashmap::DashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::config::{RateLimitConfig, RateLimitResult};

pub(crate) const LOCAL_CACHE_TTL: Duration = Duration::from_secs(3600);
#[cfg(test)]
pub(crate) const LOCAL_CACHE_MAX_ENTRIES: usize = 8;
#[cfg(not(test))]
pub(crate) const LOCAL_CACHE_MAX_ENTRIES: usize = 100_000;
/// Full sweeps for expired buckets run at most this often.
const PURGE_INTERVAL: Duration = Duration::from_secs(60);
/// Buckets examined to pick an eviction victim when nothing has expired.
const EVICTION_SAMPLE: usize = 32;

/// In-memory fallback limiter used when a Redis shard is unavailable.
///
/// `LOCAL_CACHE_MAX_ENTRIES` is a soft cap: concurrent inserts can overshoot
/// it briefly by the number of threads inserting at once.
pub(crate) struct LocalLimiter {
    buckets: DashMap<String, LocalBucket>,
    last_purge: Mutex<Option<Instant>>,
}

impl LocalLimiter {
    pub(crate) fn new() -> Self {
        Self {
            buckets: DashMap::new(),
            last_purge: Mutex::new(None),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.buckets.len()
    }

    pub(crate) fn check(
        &self,
        user_id: &str,
        config: &RateLimitConfig,
        cost: f64,
    ) -> RateLimitResult {
        self.make_room_for(user_id);
        let mut entry = self
            .buckets
            .entry(user_id.to_string())
            .or_insert_with(|| LocalBucket::new(config.clone()));

        if entry.is_expired() {
            *entry = LocalBucket::new(config.clone());
        } else {
            // Credit the time that passed at the rate that applied then.
            entry.refill();
            entry.update_config(config);
            entry.touch();
        }

        if entry.tokens >= cost {
            entry.tokens -= cost;
            RateLimitResult {
                allowed: true,
                remaining_tokens: entry.tokens,
                retry_after_ms: None,
            }
        } else {
            let tokens_needed = cost - entry.tokens;
            let retry_after_ms = ((tokens_needed / config.refill_rate) * 1000.0).ceil() as u64;

            RateLimitResult {
                allowed: false,
                remaining_tokens: entry.tokens,
                retry_after_ms: Some(retry_after_ms),
            }
        }
    }

    fn make_room_for(&self, user_id: &str) {
        if self.buckets.len() < LOCAL_CACHE_MAX_ENTRIES || self.buckets.contains_key(user_id) {
            return;
        }

        // Dropping expired buckets loses nothing. A full sweep is O(n), so
        // run it at most once per interval, and skip it if another thread is
        // already sweeping.
        if let Ok(mut last_purge) = self.last_purge.try_lock()
            && last_purge.is_none_or(|t| t.elapsed() >= PURGE_INTERVAL)
        {
            *last_purge = Some(Instant::now());
            drop(last_purge);
            self.buckets.retain(|_, bucket| !bucket.is_expired());
        }
        if self.buckets.len() < LOCAL_CACHE_MAX_ENTRIES {
            return;
        }

        // Still full: evict the least recently used of a small sample
        // (approximate LRU, as Redis does), which costs O(sample) not O(n).
        let victim = self
            .buckets
            .iter()
            .take(EVICTION_SAMPLE)
            .min_by_key(|entry| entry.value().last_access)
            .map(|entry| entry.key().clone());
        if let Some(key) = victim {
            self.buckets.remove(&key);
        }
    }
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
        if self.config.capacity != config.capacity || self.config.refill_rate != config.refill_rate
        {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_cache_updates_config_on_access() {
        let local = LocalLimiter::new();
        let config_a = RateLimitConfig::new(10.0, 1.0).unwrap();
        let config_b = RateLimitConfig::new(5.0, 2.0).unwrap();

        local.check("user", &config_a, 1.0);
        local.check("user", &config_b, 1.0);

        let entry = local.buckets.get("user").unwrap();
        assert_eq!(entry.config.capacity, 5.0);
        assert_eq!(entry.config.refill_rate, 2.0);
        assert!(entry.tokens <= entry.config.capacity);
    }

    #[test]
    fn local_cache_evicts_expired_entries_at_capacity() {
        let local = LocalLimiter::new();
        let config = RateLimitConfig::new(10.0, 1.0).unwrap();

        for i in 0..LOCAL_CACHE_MAX_ENTRIES {
            local.check(&format!("user_{i}"), &config, 1.0);
        }

        let expired_key = "user_0".to_string();
        {
            let mut entry = local.buckets.get_mut(&expired_key).unwrap();
            entry.last_access = Instant::now() - (LOCAL_CACHE_TTL + Duration::from_secs(1));
        }

        local.check("user_new", &config, 1.0);

        assert_eq!(local.len(), LOCAL_CACHE_MAX_ENTRIES);
        assert!(!local.buckets.contains_key(&expired_key));
    }

    #[test]
    fn local_cache_evicts_least_recently_used_when_none_expired() {
        let local = LocalLimiter::new();
        let config = RateLimitConfig::new(10.0, 1.0).unwrap();

        for i in 0..LOCAL_CACHE_MAX_ENTRIES {
            local.check(&format!("user_{i}"), &config, 1.0);
        }
        // Make user_3 the stalest without expiring it.
        local.buckets.get_mut("user_3").unwrap().last_access =
            Instant::now() - Duration::from_secs(60);

        local.check("user_new", &config, 1.0);

        assert_eq!(local.len(), LOCAL_CACHE_MAX_ENTRIES);
        assert!(!local.buckets.contains_key("user_3"));
        assert!(local.buckets.contains_key("user_new"));
    }

    #[test]
    fn refill_uses_the_old_rate_before_a_config_change() {
        let local = LocalLimiter::new();
        let slow = RateLimitConfig::new(10.0, 1.0).unwrap();
        let fast = RateLimitConfig::new(10.0, 1000.0).unwrap();

        local.check("user", &slow, 10.0); // empty the bucket
        local.buckets.get_mut("user").unwrap().last_refill =
            Instant::now() - Duration::from_secs(1);

        // One second at the old rate refills ~1 token, not ~10.
        let result = local.check("user", &fast, 1.0);
        assert!(result.allowed);
        assert!(
            result.remaining_tokens < 0.5,
            "got {}",
            result.remaining_tokens
        );
    }
}
