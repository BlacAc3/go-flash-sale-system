package middleware

import (
	"context"
	_ "embed"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/blacac3/flash-sale/pkg/metrics"
	"github.com/redis/go-redis/v9"
)

// tokenBucketLua runs the whole read-refill-take-write cycle inside Redis.
// Redis runs one script at a time, so two gateway replicas can never both
// read "1 token left" and both spend it: the check and the update are atomic.
//
//go:embed token_bucket.lua
var tokenBucketLua string

// Decision is the outcome of one rate-limit check.
type Decision struct {
	Allowed    bool
	Remaining  int           // whole tokens left after this request
	RetryAfter time.Duration // when the next token arrives (only if !Allowed)
}

// RedisRateLimiter is a token bucket whose state lives in Redis, so every
// gateway replica shares one bucket per client.
type RedisRateLimiter struct {
	client *redis.Client
	script *redis.Script
	rate   float64 // tokens added per second
	burst  int     // bucket capacity
	prefix string
}

func NewRedisRateLimiter(client *redis.Client, ratePerSec float64, burst int) *RedisRateLimiter {
	return &RedisRateLimiter{
		client: client,
		script: redis.NewScript(tokenBucketLua),
		rate:   ratePerSec,
		burst:  burst,
		prefix: "ratelimit:",
	}
}

// Allow takes one token from key's bucket if one is available.
func (l *RedisRateLimiter) Allow(ctx context.Context, key string) (Decision, error) {
	// redis.Script.Run uses EVALSHA and falls back to EVAL the first time,
	// so the script body is only sent over the network once per Redis.
	res, err := l.script.Run(ctx, l.client, []string{l.prefix + key}, l.rate, l.burst).StringSlice()
	if err != nil {
		return Decision{}, err
	}
	if len(res) != 3 {
		return Decision{}, fmt.Errorf("rate limiter: unexpected script reply %v", res)
	}

	tokens, _ := strconv.ParseFloat(res[1], 64)
	retryAfter, _ := strconv.ParseFloat(res[2], 64)
	return Decision{
		Allowed:    res[0] == "1",
		Remaining:  int(math.Floor(tokens)),
		RetryAfter: time.Duration(retryAfter * float64(time.Second)),
	}, nil
}

// rateLimitDecisions counts what the limiter decided for each request:
// allowed, denied (429) or error (Redis unavailable, request let through).
var rateLimitDecisions = metrics.NewCounterVec(
	"gateway_rate_limit_decisions_total",
	"Rate limiter decisions: allowed, denied, or error (Redis unavailable, failed open).",
	[]string{"result"},
	[]string{"allowed"}, []string{"denied"}, []string{"error"},
)

// RateLimitMiddleware limits each client IP using the shared Redis bucket.
//
// trustProxy must be true only when the gateway sits behind a proxy that sets
// X-Forwarded-For (Traefik here). Otherwise clients could pick their own
// rate-limit key by sending a fake header.
//
// If Redis is unreachable the request is let through (fail open) and the
// error is logged: a rate-limiter outage should not take the whole API down.
func RateLimitMiddleware(limiter *RedisRateLimiter, trustProxy bool) func(http.Handler) http.Handler {
	burst := strconv.Itoa(limiter.burst)

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ip := ClientIP(r, trustProxy)

			// Short timeout: a slow Redis must not stall every request.
			ctx, cancel := context.WithTimeout(r.Context(), 50*time.Millisecond)
			decision, err := limiter.Allow(ctx, "ip:"+ip)
			cancel()

			if err != nil {
				rateLimitDecisions.WithLabelValues("error").Inc()
				slog.Warn("rate limiter unavailable, failing open", "error", err, "ip", ip)
				next.ServeHTTP(w, r)
				return
			}

			w.Header().Set("X-RateLimit-Limit", burst)
			w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(decision.Remaining))

			if !decision.Allowed {
				rateLimitDecisions.WithLabelValues("denied").Inc()
				// Retry-After is in whole seconds; round up so clients never retry too early.
				w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(decision.RetryAfter.Seconds()))))
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests) // 429
				_, _ = w.Write([]byte(`{"error":"rate limit exceeded"}`))
				return
			}

			rateLimitDecisions.WithLabelValues("allowed").Inc()
			next.ServeHTTP(w, r)
		})
	}
}

// ClientIP returns the address of the real client.
//
// Behind a proxy, r.RemoteAddr is the proxy's address, which would put every
// client in one shared bucket. The proxy records the real client in
// X-Forwarded-For as "client, proxy1, proxy2, ...". Each proxy appends the
// address it received the connection from, so the RIGHTMOST entry was written
// by our own proxy and can be trusted; anything to its left could have been
// sent by the client.
func ClientIP(r *http.Request, trustProxy bool) string {
	if trustProxy {
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			parts := strings.Split(xff, ",")
			if ip := strings.TrimSpace(parts[len(parts)-1]); ip != "" {
				return ip
			}
		}
	}
	ip, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return ip
}
