-- Token bucket rate limiter, executed atomically by Redis.
--
-- KEYS[1]  bucket key, e.g. "ratelimit:ip:203.0.113.7"
-- ARGV[1]  refill rate in tokens per second
-- ARGV[2]  burst (bucket capacity)
--
-- Returns {allowed (1|0), tokens_left, retry_after_seconds} as strings,
-- because Redis truncates Lua numbers to integers in replies.
--
-- The bucket stores only two fields: how many tokens it had and when that
-- was. Tokens are "refilled" lazily on each call from the elapsed time, so
-- no background job is needed.

local key   = KEYS[1]
local rate  = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])

-- Use Redis's clock, not the caller's: gateway replicas on different hosts
-- may disagree about the time, but Redis is one clock for everyone.
local t   = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local state  = redis.call("HMGET", key, "tokens", "ts")
local tokens = tonumber(state[1]) or burst   -- new client: full bucket
local ts     = tonumber(state[2]) or now

-- Refill for the time that has passed, capped at the bucket size.
tokens = math.min(burst, tokens + math.max(0, now - ts) * rate)

local allowed = 0
local retry_after = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
else
  retry_after = (1 - tokens) / rate        -- time until one whole token
end

redis.call("HSET", key, "tokens", tokens, "ts", now)
-- Forget idle clients: after this long the bucket would be full anyway.
redis.call("EXPIRE", key, math.ceil(burst / rate) + 1)

return { tostring(allowed), tostring(tokens), tostring(retry_after) }
