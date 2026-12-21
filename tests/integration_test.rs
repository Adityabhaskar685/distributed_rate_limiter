//! Integration tests. They need real Redis instances.
//!
//! Set `REDIS_URLS` to a comma-separated list of URLs, e.g.
//! `REDIS_URLS=redis://127.0.0.1:6379,redis://127.0.0.1:6380 cargo test`.
//! Tests that need two shards use the first two URLs.

use distributed_rate_limiter::{DistributedRateLimiter, RateLimitConfig, RateLimiterOptions};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::time::{Duration, Instant};

const DEFAULT_REDIS_URLS: &str = "redis://127.0.0.1:6379,redis://127.0.0.1:6380";

fn redis_urls(count: usize) -> Vec<String> {
    let raw = std::env::var("REDIS_URLS").unwrap_or_else(|_| DEFAULT_REDIS_URLS.to_string());
    let urls: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect();
    assert!(
        urls.len() >= count,
        "test needs {count} Redis URLs, REDIS_URLS has {}",
        urls.len()
    );
    urls.into_iter().take(count).collect()
}

/// A user id that no earlier test run has touched, so Redis state left over
/// from a previous run cannot affect the result.
fn unique_user(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("test:{prefix}:{}:{nanos}", std::process::id())
}

#[tokio::test]
async fn test_rate_limiting() {
    let limiter = DistributedRateLimiter::new(redis_urls(1)).await.unwrap();

    let config = RateLimitConfig::new(10.0, 1.0).unwrap(); // 10 tokens, 1/s refill
    let user_id = unique_user("basic");

    for _ in 0..10 {
        let result = limiter.check_rate_limit(&user_id, &config).await.unwrap();
        assert!(result.allowed);
    }

    let result = limiter.check_rate_limit(&user_id, &config).await.unwrap();
    assert!(!result.allowed);
    assert!(result.retry_after_ms.is_some());

    tokio::time::sleep(Duration::from_secs(2)).await;

    // 2 seconds * 1 token/sec
    for _ in 0..2 {
        let result = limiter.check_rate_limit(&user_id, &config).await.unwrap();
        assert!(result.allowed);
    }
    let stats = limiter.stats();
    assert_eq!(stats.local_cache_size, 0, "Redis path must not fall back");
}

#[tokio::test]
async fn test_fractional_tokens_round_trip() {
    let limiter = DistributedRateLimiter::new(redis_urls(1)).await.unwrap();
    let config = RateLimitConfig::new(10.0, 0.001).unwrap();
    let user_id = unique_user("fractional");

    let result = limiter
        .check_rate_limit_with_cost(&user_id, &config, 2.5)
        .await
        .unwrap();

    assert!(result.allowed);
    assert!(
        (result.remaining_tokens - 7.5).abs() < 0.01,
        "expected ~7.5 remaining, got {}",
        result.remaining_tokens
    );
}

#[tokio::test]
async fn test_cost_above_capacity_is_rejected() {
    let limiter = DistributedRateLimiter::new(redis_urls(1)).await.unwrap();
    let config = RateLimitConfig::new(5.0, 1.0).unwrap();

    let err = limiter
        .check_rate_limit_with_cost(&unique_user("too_big"), &config, 6.0)
        .await;
    assert!(err.is_err());
}

#[tokio::test]
async fn test_key_ttl_matches_refill_time() {
    let urls = redis_urls(1);
    let limiter = DistributedRateLimiter::new(urls.clone()).await.unwrap();
    // Takes 20_000 s to refill from empty: longer than the old fixed 1h TTL.
    let config = RateLimitConfig::new(20_000.0, 1.0).unwrap();
    let user_id = unique_user("ttl");

    limiter.check_rate_limit(&user_id, &config).await.unwrap();

    let client = redis::Client::open(urls[0].as_str()).unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let ttl: i64 = redis::cmd("TTL")
        .arg(format!("ratelimit:{user_id}"))
        .query_async(&mut conn)
        .await
        .unwrap();
    assert!(
        ttl > 3600,
        "TTL should cover the full refill time, got {ttl}"
    );
}

#[tokio::test]
async fn test_consistent_hashing() {
    let urls = redis_urls(2);
    let limiter = DistributedRateLimiter::new(urls.clone()).await.unwrap();
    let config = RateLimitConfig::new(5.0, 1.0).unwrap();

    // Spread users over both shards and check that each user's bucket lives
    // on exactly one shard, and that both shards are used.
    let users: Vec<String> = (0..20).map(|i| unique_user(&format!("hash{i}"))).collect();
    for user in &users {
        limiter.check_rate_limit(user, &config).await.unwrap();
    }

    let mut conns = Vec::new();
    for url in &urls {
        let client = redis::Client::open(url.as_str()).unwrap();
        conns.push(client.get_multiplexed_async_connection().await.unwrap());
    }

    let mut per_shard = vec![0usize; urls.len()];
    for user in &users {
        let mut found_on = 0;
        for (idx, conn) in conns.iter_mut().enumerate() {
            let exists: bool = redis::cmd("EXISTS")
                .arg(format!("ratelimit:{user}"))
                .query_async(conn)
                .await
                .unwrap();
            if exists {
                found_on += 1;
                per_shard[idx] += 1;
            }
        }
        assert_eq!(found_on, 1, "user {user} should live on exactly one shard");
    }
    assert!(
        per_shard.iter().all(|&n| n > 0),
        "both shards should be used, got {per_shard:?}"
    );

    // The same user keeps hitting the same bucket.
    let user = unique_user("sticky");
    for _ in 0..5 {
        assert!(
            limiter
                .check_rate_limit(&user, &config)
                .await
                .unwrap()
                .allowed
        );
    }
    let result = limiter.check_rate_limit(&user, &config).await.unwrap();
    assert!(!result.allowed);
    assert!(result.retry_after_ms.is_some());
}

/// Every call times out (the response timeout is far below the RTT), so the
/// limiter must fall back locally, keep enforcing the limit there, and open
/// the breaker after `failure_threshold` failures.
#[tokio::test]
async fn test_timeout_falls_back_and_opens_breaker() {
    let options = RateLimiterOptions {
        response_timeout: Duration::from_micros(1),
        failure_threshold: 3,
        open_timeout: Duration::from_secs(60),
        ..RateLimiterOptions::default()
    };
    let limiter = DistributedRateLimiter::with_options(redis_urls(1), options)
        .await
        .unwrap();
    let config = RateLimitConfig::new(5.0, 0.001).unwrap();
    let user_id = unique_user("fallback");

    for _ in 0..5 {
        assert!(
            limiter
                .check_rate_limit(&user_id, &config)
                .await
                .unwrap()
                .allowed
        );
    }
    assert!(
        !limiter
            .check_rate_limit(&user_id, &config)
            .await
            .unwrap()
            .allowed
    );

    let stats = limiter.stats();
    assert_eq!(stats.local_cache_size, 1);
    assert_eq!(stats.circuit_breaker_open, 1);
}

#[tokio::test]
async fn test_enterprise_users_high_volume() {
    let limiter = Arc::new(DistributedRateLimiter::new(redis_urls(2)).await.unwrap());
    let config = RateLimitConfig::enterprise_tier(); // 10k capacity, 100/s refill

    let requests = 1_000;
    let user_1 = unique_user("enterprise_1");
    let user_2 = unique_user("enterprise_2");

    let start_time = Instant::now();
    for i in 0..requests {
        let user_id = if i % 2 == 0 { &user_1 } else { &user_2 };
        let result = limiter.check_rate_limit(user_id, &config).await.unwrap();
        assert!(result.allowed);
    }
    println!(
        "{requests} sequential checks took {:?}",
        start_time.elapsed()
    );
    println!("Limiter stats: {:?}", limiter.stats());
}

async fn measure_latencies(
    limiter: Arc<DistributedRateLimiter>,
    config: RateLimitConfig,
    user_id: &str,
    iterations: usize,
) -> Vec<Duration> {
    let mut samples = Vec::with_capacity(iterations);

    for _ in 0..iterations {
        let start = Instant::now();
        limiter.check_rate_limit(user_id, &config).await.unwrap();
        samples.push(start.elapsed());
    }

    samples
}

fn percentile(sorted: &[Duration], pct: f64) -> Duration {
    let idx = ((sorted.len() as f64) * pct).ceil() as usize;
    sorted[idx.saturating_sub(1).min(sorted.len() - 1)]
}

#[tokio::test]
async fn latency_percentiles() {
    let limiter = Arc::new(DistributedRateLimiter::new(redis_urls(1)).await.unwrap());

    let config = RateLimitConfig::enterprise_tier();
    let mut samples = measure_latencies(limiter, config, &unique_user("latency"), 1_000).await;
    samples.sort_unstable();

    println!("Latency stats:");
    println!("  p50: {:?}", percentile(&samples, 0.50));
    println!("  p90: {:?}", percentile(&samples, 0.90));
    println!("  p99: {:?}", percentile(&samples, 0.99));
    println!("  max: {:?}", samples.last().unwrap());
}
