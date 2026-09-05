-- Atomic distributed sliding window counter (ZSET based).
--
-- KEYS[1]  sorted-set key (members: "<request-id>:<i>", scores: entry ms)
-- ARGV[1]  now in ms from the caller; 0 (or <= 0) means "read the Redis server clock"
-- ARGV[2]  window size in ms
-- ARGV[3]  limit: max events allowed inside any window
-- ARGV[4]  cost: how many events this request adds (usually 1)
-- ARGV[5]  unique member id for this request (never reused, keeps entries distinct)
--
-- Returns {allowed, remaining, retry_after_ms}
--   allowed         1 if the request may proceed, else 0
--   remaining       events the caller may still spend in the current window
--   retry_after_ms  ms until the oldest entry leaves the window (0 when allowed)
--
-- Rejected requests are NOT recorded: only traffic that was actually
-- admitted occupies window budget. Trimming happens on every call so the
-- set stays bounded by the real traffic rate.
redis.replicate_commands()

local key    = KEYS[1]
local now    = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit  = tonumber(ARGV[3])
local cost   = tonumber(ARGV[4])
local member = ARGV[5]

if now == nil or now <= 0 then
    local t = redis.call('TIME')
    now = t[1] * 1000 + math.floor(t[2] / 1000)
end

-- Evict entries that slid out of the window, then count what remains.
redis.call('ZREMRANGEBYSCORE', key, 0, now - window)
local count = redis.call('ZCARD', key)

local allowed       = 0
local remaining     = 0
local retry_after   = 0

if cost > limit then
    -- A single request needing more budget than the whole window allows
    -- can never succeed; back off for the full window.
    retry_after = window
    remaining = 0
elseif count + cost <= limit then
    allowed = 1
    for i = 1, cost do
        redis.call('ZADD', key, now, member .. ':' .. tostring(i))
    end
    redis.call('PEXPIRE', key, window)
    remaining = limit - count - cost
else
    remaining = limit - count
    -- Retry as soon as the oldest admitted entries slide out.
    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    if oldest[2] ~= nil then
        retry_after = math.ceil(tonumber(oldest[2]) + window - now)
        if retry_after < 1 then
            retry_after = 1
        end
    else
        retry_after = window
    end
end

return {allowed, remaining, retry_after}
