-- Atomic distributed token bucket.
--
-- KEYS[1]  bucket key (hash: "tokens" -> fractional token count, "ts" -> last refill ms)
-- ARGV[1]  now in ms from the caller; 0 (or <= 0) means "read the Redis server clock"
-- ARGV[2]  bucket capacity in tokens (max burst), integer >= 1
-- ARGV[3]  refill rate in tokens per second, float > 0
-- ARGV[4]  requested cost in tokens, integer >= 1
-- ARGV[5]  key TTL in ms; garbage-collects idle buckets so cold tenants cost nothing
--
-- Returns {allowed, remaining_tokens, retry_after_ms, reset_after_ms}
--   allowed           1 if the request may proceed, else 0
--   remaining_tokens  floor of the tokens left after the spend
--   retry_after_ms    ms until a retry could succeed (0 when allowed)
--   reset_after_ms    ms until the bucket is completely full again
--
-- Reading the clock on the server (when ARGV[1] <= 0) gives every gateway
-- instance one shared time source; redis.replicate_commands() keeps the
-- script deterministic-replication compatible on Redis >= 4.
redis.replicate_commands()

local key      = KEYS[1]
local now      = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local rate     = tonumber(ARGV[3])
local cost     = tonumber(ARGV[4])
local ttl      = tonumber(ARGV[5])

if now == nil or now <= 0 then
    local t = redis.call('TIME')
    now = t[1] * 1000 + math.floor(t[2] / 1000)
end

-- Load current state. A missing bucket starts full: cold tenants get an
-- immediate burst instead of being penalized for gateway downtime.
local st    = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(st[1])
local ts     = tonumber(st[2])

if tokens == nil or ts == nil then
    tokens = capacity
    ts = now
end

-- Refill for the elapsed wall time, capped at capacity.
local elapsed = now - ts
if elapsed < 0 then
    -- Small backwards clock steps (NTP corrections) must not destroy
    -- tokens; clamp to "no refill" rather than going negative.
    elapsed = 0
end
tokens = math.min(capacity, tokens + elapsed * rate / 1000.0)

local allowed       = 0
local retry_after   = 0
local reset_after   = 0

if cost > capacity then
    -- A spend larger than the bucket can never succeed; report the full
    -- TTL as backoff so clients give up instead of hammering.
    retry_after = ttl
elseif tokens >= cost then
    tokens  = tokens - cost
    allowed = 1
else
    if rate > 0 then
        retry_after = math.ceil((cost - tokens) / rate * 1000)
    else
        retry_after = ttl
    end
    if retry_after < 1 then
        retry_after = 1
    end
end

if rate > 0 then
    reset_after = math.ceil((capacity - tokens) / rate * 1000)
end

redis.call('HSET', key, 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', key, ttl)

return {allowed, math.floor(tokens), retry_after, reset_after}
