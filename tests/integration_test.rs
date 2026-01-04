use distributed_rate_limiter::{DistributedRateLimiter, RateLimitConfig};
use std::sync::Arc;
use tokio::time::{Duration, Instant};

#[tokio::test]
async fn test_rate_limiting() {
    let urls = vec!["redis://10.30.30.93:6379".to_string()];
    let limiter = DistributedRateLimiter::new(urls).await.unwrap();

    let config = RateLimitConfig::new(10.0, 1.0).unwrap(); // 10 tokens, 1/s refill
    let user_id = "test_user";

    // First 10 requests should success

    for _ in 0..10 {
        let result = limiter.check_rate_limit(user_id, &config).await.unwrap();
        assert!(result.allowed);
    }

    // 11th request should fail
    let result = limiter.check_rate_limit(user_id, &config).await.unwrap();
    assert!(!result.allowed);
    assert!(result.retry_after_ms.is_some());

    // wait for refill
    tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;

    // should allow 2 more request (2 seconds * 1 token/sec)
    for _ in 0..2 {
        let result = limiter.check_rate_limit(user_id, &config).await.unwrap();
        assert!(result.allowed);
    }
    println!("Limiter stats: {:?}", limiter.stats());
}

#[tokio::test]
async fn test_consistent_hashing() {
    let urls = vec![
        "redis://10.30.30.93:6379".to_string(),
        "redis://10.30.30.93:6380".to_string(),
    ];
    let limiter = DistributedRateLimiter::new(urls).await.unwrap();

    let config = RateLimitConfig::new(5.0, 1.0).unwrap(); // 10 tokens, 1/s refill
    let user_id = "user_1234";

    for _ in 0..5 {
        let result = limiter.check_rate_limit(user_id, &config).await.unwrap();
        assert!(result.allowed);
    }

    // should be rate limited (same shard every time)
    let result = limiter.check_rate_limit(user_id, &config).await.unwrap();
    assert!(!result.allowed);
    assert!(result.retry_after_ms.is_some());
    println!("retry after ms {:?}", result.retry_after_ms);
    println!("Limiter stats: {:?}", limiter.stats());
}

#[tokio::test]
async fn test_enterprise_users_high_volume() {
    let urls = vec![
        "redis://10.30.30.93:6379".to_string(),
        "redis://10.30.30.93:6380".to_string(),
    ];

    let limiter = Arc::new(DistributedRateLimiter::new(urls).await.unwrap());
    let config = RateLimitConfig::enterprise_tier(); // 10k capacity, 100/s refill

    let requests_per_user = 1_000; // TOTAL, not per second

    let start_time = Instant::now();
    let user_1 = format!("user_1");
    let user_2 = format!("user_2");
    for i in 0..requests_per_user {
        let user_id: &str = if i % 2 == 0 {
            user_1.as_str()
        } else {
            user_2.as_str()
        };
        let time_2 = Instant::now();
        let result = limiter.check_rate_limit(user_id, &config).await.unwrap();
        if i % 100 == 0 {
            println!(
                "check_rate_limit took {} µs, user_id: {}",
                time_2.elapsed().as_micros(),
                user_id
            );
        }
        assert!(result.allowed);
    }

    if start_time.elapsed() >= Duration::from_secs(1) {
        println!(
            "Time elapsed more than 1 sec, elapsed: {}",
            start_time.elapsed().as_secs()
        );
    }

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

fn percentile(samples: &mut [Duration], pct: f64) -> Duration {
    samples.sort_unstable();
    let idx = ((samples.len() as f64) * pct).ceil() as usize - 1;
    samples[idx.min(samples.len() - 1)]
}

fn report_latency_stats(samples: Vec<Duration>) {
    let p50 = percentile(&mut samples.clone(), 0.50);
    let p90 = percentile(&mut samples.clone(), 0.90);
    let p99 = percentile(&mut samples.clone(), 0.99);
    let max = samples.iter().max().unwrap();

    println!("Latency stats:");
    println!("  p50: {:?} µs", p50.as_micros());
    println!("  p90: {:?} µs", p90.as_micros());
    println!("  p99: {:?} µs", p99.as_micros());
    println!("  max: {:?} µs", max.as_micros());
}

#[tokio::test]
async fn latency_percentiles() {
    let limiter = Arc::new(
        DistributedRateLimiter::new(vec!["redis://10.30.30.93:6379".to_string()])
            .await
            .unwrap(),
    );

    let config = RateLimitConfig::enterprise_tier();
    let samples = measure_latencies(limiter, config, "user_123", 1_000).await;

    report_latency_stats(samples);
}
