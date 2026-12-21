# distributed_rate_limiter

Distributed, Redis-backed token bucket rate limiter with consistent hashing, a per-shard circuit breaker and a local in-memory fallback.

## Features
- Token bucket enforced by a Redis Lua script, so each check is one atomic round trip.
- Time comes from the Redis server clock, so clock skew between app servers cannot change the result.
- Jump consistent hashing routes each user to one shard. The hash is pinned by a test, so routing does not change between builds.
- A circuit breaker per shard with a single half-open probe, and an in-memory fallback while a shard is unavailable.
- Explicit, configurable Redis timeouts.
- Fractional token costs and tier presets.

## Layout
| Module | Contents |
| --- | --- |
| `src/lib.rs` | Public re-exports |
| `src/config.rs` | `RateLimitConfig`, `RateLimiterOptions`, `RateLimitResult`, validation |
| `src/error.rs` | `RateLimitError`, `Result` |
| `src/limiter.rs` | `DistributedRateLimiter`: validation, routing, breaker, fallback |
| `src/shard.rs` | One Redis shard: connection and Lua script call |
| `src/circuit_breaker.rs` | Breaker state machine |
| `src/local.rs` | In-memory fallback buckets with bounded size |
| `src/hashing.rs` | Shard routing (xxHash64 + jump consistent hash) |
| `lua_scripts/token_bucket_script.lua` | The atomic token bucket |

## How it works
1. The user id is hashed (xxHash64 of its bytes, seed 0) and mapped to a shard with jump consistent hashing.
2. The shard's circuit breaker decides whether the request may go to Redis.
3. The Lua script reads the Redis clock with `TIME`, refills the bucket, tries to consume `cost` tokens and saves the state.
4. If Redis fails or times out, or the breaker is open, the request is checked against a local in-memory bucket instead.

## Usage
```rust
use distributed_rate_limiter::{DistributedRateLimiter, RateLimitConfig};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let urls = vec![
        "redis://127.0.0.1:6379".to_string(),
        "redis://127.0.0.1:6380".to_string(),
    ];

    let limiter = DistributedRateLimiter::new(urls).await?;
    let config = RateLimitConfig::new(100.0, 5.0)?;

    let result = limiter.check_rate_limit("user_123", &config).await?;
    if result.allowed {
        println!("allowed, remaining: {}", result.remaining_tokens);
    } else {
        println!("rate limited, retry after: {:?} ms", result.retry_after_ms);
    }

    Ok(())
}
```

Variable cost:
```rust
let result = limiter
    .check_rate_limit_with_cost("user_123", &config, 2.5)
    .await?;
```

A cost greater than the bucket capacity can never be allowed, so it returns `RateLimitError::InvalidConfig` rather than a misleading retry time.

### Options
```rust
use distributed_rate_limiter::{DistributedRateLimiter, RateLimiterOptions};
use std::time::Duration;

let options = RateLimiterOptions {
    response_timeout: Duration::from_millis(100),
    ..RateLimiterOptions::default()
};
let limiter = DistributedRateLimiter::with_options(urls, options).await?;
```

| Option | Default | Meaning |
| --- | --- | --- |
| `response_timeout` | 500 ms | How long to wait for one Redis check before falling back. Keep it well above your RTT to Redis. |
| `connection_timeout` | 1 s | Timeout for connecting and reconnecting to a shard |
| `failure_threshold` | 5 | Consecutive failures that open a shard's breaker |
| `open_timeout` | 30 s | How long a breaker stays open before one request probes Redis |

## Web framework example (Actix-web)
```rust
use actix_web::{web, App, HttpResponse, HttpServer};
use distributed_rate_limiter::{DistributedRateLimiter, RateLimitConfig};

struct AppState {
    limiter: DistributedRateLimiter,
    config: RateLimitConfig,
}

async fn index() -> HttpResponse {
    HttpResponse::Ok().body("ok")
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    let limiter = DistributedRateLimiter::new(vec![
        "redis://127.0.0.1:6379".to_string(),
    ])
    .await
    .expect("rate limiter");

    let state = web::Data::new(AppState {
        limiter,
        config: RateLimitConfig::free_tier(),
    });

    HttpServer::new(move || {
        let state = state.clone();
        App::new()
            .app_data(state)
            .wrap_fn(|req, srv| {
                let state = req.app_data::<web::Data<AppState>>().cloned();
                async move {
                    let state = match state {
                        Some(state) => state,
                        None => {
                            return Ok(req
                                .into_response(HttpResponse::InternalServerError().finish()));
                        }
                    };

                    let user_id = req
                        .headers()
                        .get("x-user-id")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("anonymous");

                    match state.limiter.check_rate_limit(user_id, &state.config).await {
                        Ok(r) if r.allowed => srv.call(req).await,
                        Ok(r) => Ok(req.into_response(
                            HttpResponse::TooManyRequests()
                                .body(format!("retry after: {:?} ms", r.retry_after_ms)),
                        )),
                        Err(_) => Ok(
                            req.into_response(HttpResponse::InternalServerError().finish())
                        ),
                    }
                }
            })
            .route("/", web::get().to(index))
    })
    .bind(("127.0.0.1", 8080))?
    .run()
    .await
}
```

## Configuration
- `RateLimitConfig::new(capacity, refill_rate)` validates and returns a config. Both values must be positive and finite.
- Presets: `free_tier` (100, 1/s), `pro_tier` (1 000, 10/s), `enterprise_tier` (10 000, 100/s).
- A user's bucket is keyed by user id only. If you call it with different configs for the same user, they share one bucket.

## Redis script
`lua_scripts/token_bucket_script.lua` stores a hash at `ratelimit:<user_id>` with two fields:
- `tokens`: current token count (may be fractional)
- `last_refill`: Redis server time of the last update, in seconds

Each key expires after `ceil(capacity / refill_rate) + 1` seconds, the time an empty bucket takes to refill completely. After that the stored state carries no information, so expiring it never gives away tokens.

Requires Redis 5 or later, because the script calls `TIME` before it writes. Tested on Redis 7.4.

## Operational notes
- **Shard list:** every app server must pass the same Redis URLs in the same order. Adding or removing a shard moves about 1/n of users to a new shard, and those users start with a full bucket.
- **Startup:** `DistributedRateLimiter::new` connects to every shard and fails if any of them is unreachable. The fallback only covers failures after startup.
- **Fallback is per process and lenient.** A local bucket starts full, so when a shard fails, its users get a fresh `capacity` worth of tokens. With N app servers, the effective limit during the outage is up to N × capacity. Local buckets are not synced back to Redis when it recovers.
- **Local cache bounds:** up to 100 000 users per process, as a soft cap. Expired entries (idle for 1 h) are swept at most once a minute. If the cache is still full, the least recently used of a 32-entry sample is evicted.
- **Upgrading from 0.1.0:** shard routing changed (the old code went through `std::hash::Hash`, which is not stable across Rust versions). On the first deploy, users on more than one shard may move once and start with a full bucket.

## Tests
Unit tests need no Redis:
```bash
cargo test --lib
```

Integration tests in `tests/integration_test.rs` need two local Redis instances on ports 6379 and 6380:
```bash
docker run --rm -d --name redis-6379 -p 6379:6379 redis:7
docker run --rm -d --name redis-6380 -p 6380:6379 redis:7
cargo test
```

The tests read `REDIS_URLS` (comma-separated), which defaults to `redis://127.0.0.1:6379,redis://127.0.0.1:6380`. Set it to use other instances:
```bash
REDIS_URLS=redis://my-redis-a:6379,redis://my-redis-b:6379 cargo test
```
Every test uses fresh keys, so you can re-run them straight away.

Stop the instances when you are done:
```bash
docker stop redis-6379 redis-6380
```
