
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])

local allowed = 0
local retry_after = 0

-- Fetch state
local tokens = tonumber(redis.call('HGET', key, 'tokens'))
local last_refill = tonumber(redis.call('HGET', key, 'last_refill'))

if not tokens or not last_refill then
    tokens = capacity
    last_refill = now
end

-- Refill
local time_passed = math.max(0, now - last_refill)
tokens = math.min(capacity, tokens + time_passed * refill_rate)
last_refill = now

-- Consume
if tokens >= requested then
    tokens = tokens - requested
    allowed = 1
else
    local tokens_needed = requested - tokens
    retry_after = math.ceil((tokens_needed / refill_rate) * 1000)
end

-- Persist
redis.call(
    'HMSET', key,
    'tokens', tokens,
    'last_refill', last_refill
)
redis.call('EXPIRE', key, 3600)

return { allowed, tokens, retry_after }
