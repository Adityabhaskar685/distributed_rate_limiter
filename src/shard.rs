use redis::{
    Script,
    aio::{ConnectionManager, ConnectionManagerConfig},
};
use std::str;

use crate::config::{RateLimitConfig, RateLimitResult, RateLimiterOptions};
use crate::error::Result;

/// Lua script for atomic token bucket operations
const TOKEN_BUCKET_SCRIPT: &str = include_str!("../lua_scripts/token_bucket_script.lua");

/// One Redis shard: a self-reconnecting multiplexed connection and the script.
pub(crate) struct RedisShard {
    connection: ConnectionManager,
    script: Script,
}

impl RedisShard {
    pub(crate) async fn new(redis_url: &str, options: &RateLimiterOptions) -> Result<Self> {
        let client = redis::Client::open(redis_url)?;
        let manager_config = ConnectionManagerConfig::new()
            .set_response_timeout(Some(options.response_timeout))
            .set_connection_timeout(Some(options.connection_timeout));
        let connection = ConnectionManager::new_with_config(client, manager_config).await?;
        let script = Script::new(TOKEN_BUCKET_SCRIPT);

        Ok(Self { connection, script })
    }

    pub(crate) async fn check_limit(
        &self,
        user_id: &str,
        config: &RateLimitConfig,
        requested_tokens: f64,
    ) -> Result<RateLimitResult> {
        let key = format!("ratelimit:{}", user_id);

        let mut conn = self.connection.clone();

        let result: Vec<redis::Value> = self
            .script
            .key(&key)
            .arg(config.capacity)
            .arg(config.refill_rate)
            .arg(requested_tokens)
            .invoke_async(&mut conn)
            .await?;
        let result = parse_script_result(result)?;

        Ok(result)
    }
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
