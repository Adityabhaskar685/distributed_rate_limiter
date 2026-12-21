-- Atomic token bucket.
-- KEYS[1]  bucket key
-- ARGV[1]  capacity (tokens)
-- ARGV[2]  refill rate (tokens per second)
-- ARGV[3]  tokens requested
-- Returns { allowed (0|1), remaining tokens (string), retry after ms (int) }

local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])

-- Use the Redis server clock, so every app server sees the same time for a
-- given bucket and clock skew between app servers cannot mint tokens.
local time = redis.call('TIME')
local now = tonumber(time[1]) + tonumber(time[2]) / 1000000

local state = redis.call('HMGET', key, 'tokens', 'last_refill')
local tokens = tonumber(state[1])
local last_refill = tonumber(state[2])

if not tokens or not last_refill then
    tokens = capacity
    last_refill = now
end

-- Refill
local elapsed = math.max(0, now - last_refill)
tokens = math.min(capacity, tokens + elapsed * refill_rate)

-- Consume
local allowed = 0
local retry_after = 0
if tokens >= requested then
    tokens = tokens - requested
    allowed = 1
else
    retry_after = math.ceil(((requested - tokens) / refill_rate) * 1000)
end

-- Persist. Once a bucket has been idle long enough to refill completely its
-- state carries no information, so it can expire exactly then.
redis.call('HSET', key, 'tokens', tokens, 'last_refill', now)
redis.call('EXPIRE', key, math.ceil(capacity / refill_rate) + 1)

-- Redis truncates Lua numbers to integers in replies, so return the token
-- count as a string to keep its fractional part.
return { allowed, tostring(tokens), retry_after }
