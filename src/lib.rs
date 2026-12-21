//! Distributed, Redis-backed token bucket rate limiter with consistent
//! hashing, a per-shard circuit breaker and a local in-memory fallback.

mod circuit_breaker;
mod config;
mod error;
mod hashing;
mod limiter;
mod local;
mod shard;

pub use config::{RateLimitConfig, RateLimitResult, RateLimiterOptions};
pub use error::{RateLimitError, Result};
pub use limiter::{DistributedRateLimiter, RateLimiterStats};
