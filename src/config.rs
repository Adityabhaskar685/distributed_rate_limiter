use serde::{Deserialize, Serialize};
use std::time::Duration;

use crate::error::{RateLimitError, Result};

pub(crate) fn validate_positive_finite(value: f64, name: &str) -> Result<()> {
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

/// Connection and failover settings for [`crate::DistributedRateLimiter`].
#[derive(Debug, Clone)]
pub struct RateLimiterOptions {
    /// How long to wait for Redis to answer one check before treating it as a
    /// failure and using the local fallback. Must be well above the network
    /// round-trip time to Redis.
    pub response_timeout: Duration,
    /// How long to wait when (re)connecting to a Redis shard.
    pub connection_timeout: Duration,
    /// Consecutive Redis failures that open a shard's circuit breaker.
    pub failure_threshold: u32,
    /// How long a breaker stays open before one request probes Redis again.
    pub open_timeout: Duration,
}

impl Default for RateLimiterOptions {
    fn default() -> Self {
        Self {
            response_timeout: Duration::from_millis(500),
            connection_timeout: Duration::from_secs(1),
            failure_threshold: 5,
            open_timeout: Duration::from_secs(30),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_positive_finite_rejects_invalid_values() {
        assert!(validate_positive_finite(0.0, "Cost").is_err());
        assert!(validate_positive_finite(-1.0, "Cost").is_err());
        assert!(validate_positive_finite(f64::NAN, "Cost").is_err());
        assert!(validate_positive_finite(f64::INFINITY, "Cost").is_err());
        assert!(validate_positive_finite(1.0, "Cost").is_ok());
    }
}
