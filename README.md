# distributed_rate_limiter

Distributed, Redis-backed token bucket rate limiter with consistent hashing and a local fallback path.

## Features
- Token bucket enforcement via Redis Lua script for atomic updates.
- Consistent hashing (jump hash) to route a user to a shard.
- Circuit breaker per shard with in-memory fallback bucket.
- Supports variable request cost and simple tier presets.

## How it works
- Each user maps to a shard index using jump consistent hashing.
- The shard runs a Lua script that refills and consumes tokens atomically.
- If a shard fails or the circuit breaker is open, a local in-memory bucket is used.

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
        println!("rate limited, retry after: {:?}", result.retry_after_ms);
    }

    Ok(())
}
```

You can also use `check_rate_limit_with_cost` for variable token costs:
```rust
let result = limiter
    .check_rate_limit_with_cost("user_123", &config, 2.5)
    .await?;
```

## Web framework examples
### Actix-web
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
                                .body(format!("retry after: {:?}", r.retry_after_ms)),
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
- `RateLimitConfig::new(capacity, refill_rate)` validates and returns a config.
- Presets are available: `free_tier`, `pro_tier`, and `enterprise_tier`.

## Redis script
The Lua script is located at `lua_scripts/token_bucket_script.lua`. It stores:
- `tokens`
- `last_refill`

Each key is set to expire after 1 hour.

## Run locally
Start two Redis instances for local sharding:
```bash
docker run --rm -d --name redis-6379 -p 6379:6379 redis:7
docker run --rm -d --name redis-6380 -p 6380:6379 redis:7
```

## Tests
Tests live in `tests/integration_test.rs` and require Redis instances.
The current tests use hardcoded URLs:
- `redis://127.0.0.1:6379`
- `redis://127.0.0.1:6380`

Update the Redis URLs in `tests/integration_test.rs` to match your environment, then run:
```bash
cargo test
```
