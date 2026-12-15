# Rate limiting

[← Back to README](../README.md)

How the gateway stops one client from flooding the system, and why the limit is stored in Redis rather than in each gateway.

- [Why rate limit?](#why-rate-limit)
- [The token bucket](#the-token-bucket)
- [Why the bucket lives in Redis](#why-the-bucket-lives-in-redis)
- [The code, file by file](#the-code-file-by-file)
- [Who is "the client"? (X-Forwarded-For)](#who-is-the-client-x-forwarded-for)
- [When Redis is slow or down](#when-redis-is-slow-or-down)
- [Settings](#settings)
- [Try it](#try-it)

---

## Why rate limit?

In a flash sale, bots and impatient users hammer "buy". Without a limit, one client can use up capacity meant for everyone. The gateway allows each client IP a short **burst** and a steady **rate**, and answers anything beyond that with `429 Too Many Requests` before it costs the rest of the system any work.

## The token bucket

Picture a bucket for each client:

```
   +10 tokens per second (refill)
            │
            ▼
       ┌─────────┐
       │ ● ● ● ● │   holds at most 20 tokens (burst)
       │ ● ● ● ● │
       └────┬────┘
            │  each request takes 1 token
            ▼
    token available → allowed
    bucket empty    → 429 Too Many Requests, Retry-After: 1
```

- A new or quiet client starts with a **full bucket**, so a quick burst of up to 20 requests is fine.
- After that, the client can send about **10 requests per second**, the refill rate.

**Example:** 60 requests arrive within 0.3 seconds. 20 are allowed from the full bucket, about 3 more tokens refill in that time, so **~23 are allowed and ~37 get `429`**.

**No timer refills the bucket.** It stores just two numbers: `tokens` and `ts` (when it was last updated). On each request:
```
tokens = min(burst, tokens + (now - ts) × rate)
```
This is called **lazy refill**: the refill is calculated only when someone asks.

## Why the bucket lives in Redis

The first version kept the buckets in a Go map inside each gateway process. That's fine with one gateway, but with three:

```
In memory (old):                         In Redis (now):
  gateway #1 → its own bucket (20)          gateway #1 ─┐
  gateway #2 → its own bucket (20)          gateway #2 ─┼─► one shared bucket (20)
  gateway #3 → its own bucket (20)          gateway #3 ─┘
  client gets up to 60                      client gets 20
```

With in-memory buckets, every gateway you add raises everyone's limit. With one shared bucket in Redis, the limit stays correct however many gateways you run.

## The code, file by file

| File | Job |
| :--- | :--- |
| `services/api-gateway/internal/middleware/token_bucket.lua` | The algorithm. Runs inside Redis. |
| `services/api-gateway/internal/middleware/rate_limiter.go` | The Go side: `Allow`, the HTTP middleware, `ClientIP` |
| `services/api-gateway/cmd/main.go` | Wiring: Redis client, settings, which routes are limited |
| `services/api-gateway/internal/middleware/rate_limiter_test.go` | Tests against a real Redis |

### 1. `token_bucket.lua`: the algorithm

```lua
local key   = KEYS[1]                       -- e.g. "ratelimit:ip:172.18.0.1"
local rate  = tonumber(ARGV[1])             -- tokens per second
local burst = tonumber(ARGV[2])             -- bucket size

local t   = redis.call("TIME")              -- Redis's clock (seconds, microseconds)
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local state  = redis.call("HMGET", key, "tokens", "ts")
local tokens = tonumber(state[1]) or burst  -- never seen this client: full bucket
local ts     = tonumber(state[2]) or now

tokens = math.min(burst, tokens + math.max(0, now - ts) * rate)   -- lazy refill

local allowed, retry_after = 0, 0
if tokens >= 1 then
  tokens = tokens - 1                       -- spend a token
  allowed = 1
else
  retry_after = (1 - tokens) / rate         -- seconds until the next whole token
end

redis.call("HSET", key, "tokens", tokens, "ts", now)
redis.call("EXPIRE", key, math.ceil(burst / rate) + 1)
return { tostring(allowed), tostring(tokens), tostring(retry_after) }
```

Each choice has a reason:

| Choice | Why |
| :--- | :--- |
| **A Lua script** | Redis runs a script start to finish with nothing in between. "Read → refill → spend → save" is one step, so two gateways can't both see "1 token left" and both spend it. Separate `GET` and `SET` calls from Go would have exactly that race. |
| **`redis.call("TIME")`** | The gateways may run on machines whose clocks disagree. Redis's clock is one timeline for everyone. |
| **`EXPIRE`** | After `burst / rate` seconds (2 s) of silence the bucket would be full anyway, so Redis can delete it. Memory only grows with *active* clients. |
| **`tostring(...)`** | Redis turns Lua numbers into integers in its reply, which would drop the fraction in `0.4 tokens`. |

### 2. `rate_limiter.go`: the Go side

```go
//go:embed token_bucket.lua      // the .lua file is compiled into the Go binary
var tokenBucketLua string
```

- **`NewRedisRateLimiter(client, rate, burst)`** wraps the script in `redis.NewScript`. `script.Run` sends only the script's SHA hash (`EVALSHA`). If Redis hasn't seen it yet, it sends the full script once (`EVAL`).
- **`Allow(ctx, key)`** runs the script on `ratelimit:<key>` and returns a `Decision{Allowed, Remaining, RetryAfter}`.
- **`RateLimitMiddleware(limiter, trustProxy)`** wraps every protected request:
  1. Works out the client IP with `ClientIP` (next section).
  2. Calls `Allow` with a **50 ms** time limit.
  3. If Redis errors or is too slow: logs a warning and **lets the request through** (fail open).
  4. Sets `X-RateLimit-Limit` and `X-RateLimit-Remaining` on the response.
  5. If not allowed: responds `429` with `Retry-After` (seconds, rounded up) and `{"error":"rate limit exceeded"}`.

### 3. `cmd/main.go`: the wiring

```go
redisClient := redis.NewClient(&redis.Options{
    Addr:                  getEnv("REDIS_ADDR", "localhost:6379"),
    ContextTimeoutEnabled: true,   // make go-redis respect the 50 ms limit
})
limiter := middleware.NewRedisRateLimiter(redisClient,
    getEnvFloat("RATE_LIMIT_RPS", 10), int(getEnvFloat("RATE_LIMIT_BURST", 20)))

r.Get("/healthz", ...)                                         // outside the limiter
r.Group(func(r chi.Router) {
    r.Use(middleware.RateLimitMiddleware(limiter, trustProxy)) // 1. rate limit (cheapest check first)
    r.Use(middleware.JWTAuth(jwtSecret))                       // 2. login check
    r.HandleFunc("/api/v1/tickets/*", ...)                     // 3. forward to inventory
})
```

The **order matters**: the rate limit runs before the JWT check, so a flood is rejected before the gateway spends CPU verifying signatures.

**`/healthz` is outside the limiter on purpose.** Traefik calls it every 5 seconds to decide whether a gateway is alive. If it depended on Redis, a slow Redis would make *every* gateway look dead, and Traefik would remove them all.

## Who is "the client"? (X-Forwarded-For)

Every request reaches the gateway **from Traefik**, so the connection's address (`r.RemoteAddr`) is always Traefik's. Rate limiting on that would put all users in one bucket.

Traefik writes the real client address into the `X-Forwarded-For` header. Each proxy *appends* the address it received the connection from:

```
X-Forwarded-For: 1.2.3.4, 10.0.0.5, 172.18.0.1
                 └ written by the client? (can be faked)   └ written by our Traefik (trusted)
```

A client can put anything in the header before it reaches us, so only the **rightmost** entry, added by our own Traefik, can be trusted. `ClientIP` uses that entry, and only when `TRUST_PROXY_HEADERS=true`. Without a proxy in front, it uses `RemoteAddr`.

A test confirms this: 40 requests, each with a different fake `X-Forwarded-For`, still share one bucket, and 20 are allowed.

## When Redis is slow or down

| Situation | Behaviour |
| :--- | :--- |
| Redis answers within 50 ms | Normal rate limiting |
| Redis is slow or unreachable | After 50 ms the limiter gives up, logs a warning and **allows** the request (fail open) |
| `/healthz` | Always fast (~3 ms). It never touches Redis. |

**Why fail open?** A broken limiter shouldn't turn into a full outage. The trade-off is that while Redis is down, nothing is rate limited. Here that doesn't matter much, because inventory also needs Redis and can't sell tickets anyway.

**Why `ContextTimeoutEnabled`?** By default, go-redis ignores the request's time limit and uses its own 3-second read timeout plus a retry. Without this option, each request hung for **5 seconds** when Redis was paused. With it, the 50 ms limit holds.

## Settings

Set on the `api-gateway` service in `build/docker-compose.yml`:

| Variable | Default | Meaning |
| :--- | :--- | :--- |
| `RATE_LIMIT_RPS` | `10` | Refill rate: tokens per second |
| `RATE_LIMIT_BURST` | `20` | Bucket size: the largest burst allowed |
| `REDIS_ADDR` | `localhost:6379` | Where the buckets are stored (`redis:6379` in compose) |
| `TRUST_PROXY_HEADERS` | `false` | Read the client IP from `X-Forwarded-For`. Set `true` only behind Traefik. |

## Try it

```bash
scripts/ratelimit-test.sh 60 $PORT
```
```
Status codes:
     24   202
     36   429
Answered by gateway replica:
     19   4aaacb3d6b7c
     26   a6d6231e4e6b
     15   a74bafb65256
```
Requests landed on all 3 gateways, but only ~20 + refill were allowed in total. That's the shared bucket at work.

Watch the buckets in Redis:
```bash
docker exec flashsale-redis redis-cli --scan --pattern 'ratelimit:*'
docker exec flashsale-redis redis-cli HGETALL ratelimit:ip:172.18.0.1    # use an IP from the scan
```

Unit tests and more experiments: [Testing](testing.md).
