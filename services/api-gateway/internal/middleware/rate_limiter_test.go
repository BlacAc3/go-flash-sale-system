package middleware_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blacac3/flash-sale/services/api-gateway/internal/middleware"
	"github.com/redis/go-redis/v9"
)

func redisOrSkip(t *testing.T) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
	if err := client.Ping(context.Background()).Err(); err != nil {
		t.Skip("Redis is not running on localhost:6379; skipping test")
	}
	t.Cleanup(func() { client.Close() })
	return client
}

// uniqueKey keeps test runs from sharing buckets with each other or with a
// running gateway.
func uniqueKey(t *testing.T) string {
	return fmt.Sprintf("test:%s:%d", t.Name(), time.Now().UnixNano())
}

func TestBurstThenDeny(t *testing.T) {
	client := redisOrSkip(t)
	limiter := middleware.NewRedisRateLimiter(client, 1, 5) // 1 token/s, burst 5
	ctx, key := context.Background(), uniqueKey(t)

	for i := 1; i <= 5; i++ {
		d, err := limiter.Allow(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if !d.Allowed {
			t.Fatalf("request %d: denied, want allowed (within burst)", i)
		}
	}

	d, err := limiter.Allow(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if d.Allowed {
		t.Fatal("request 6: allowed, want denied (burst exhausted)")
	}
	if d.RetryAfter <= 0 || d.RetryAfter > time.Second {
		t.Fatalf("RetryAfter = %v, want in (0, 1s]", d.RetryAfter)
	}
}

func TestRefillOverTime(t *testing.T) {
	client := redisOrSkip(t)
	limiter := middleware.NewRedisRateLimiter(client, 20, 1) // 1 token every 50ms
	ctx, key := context.Background(), uniqueKey(t)

	if d, _ := limiter.Allow(ctx, key); !d.Allowed {
		t.Fatal("first request denied")
	}
	if d, _ := limiter.Allow(ctx, key); d.Allowed {
		t.Fatal("second immediate request allowed; bucket should be empty")
	}
	time.Sleep(70 * time.Millisecond)
	if d, _ := limiter.Allow(ctx, key); !d.Allowed {
		t.Fatal("request after refill interval denied")
	}
}

// TestSharedAcrossReplicas is the reason the limiter lives in Redis.
// Three limiter instances stand in for three gateway replicas. They hammer
// the same client key concurrently. With in-memory limiters each replica
// would allow a full burst (3 x 20 = 60). With the shared Redis bucket the
// total must be exactly one burst, no matter how the requests interleave.
func TestSharedAcrossReplicas(t *testing.T) {
	client := redisOrSkip(t)
	const burst = 20
	key := uniqueKey(t)

	var allowed atomic.Int64
	var wg sync.WaitGroup
	for replica := 0; replica < 3; replica++ {
		// Separate instances, like separate processes. The rate is tiny so
		// no tokens refill during the test.
		limiter := middleware.NewRedisRateLimiter(client, 0.001, burst)
		for g := 0; g < 50; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				d, err := limiter.Allow(context.Background(), key)
				if err != nil {
					t.Error(err)
					return
				}
				if d.Allowed {
					allowed.Add(1)
				}
			}()
		}
	}
	wg.Wait()

	if got := allowed.Load(); got != burst {
		t.Fatalf("allowed %d requests across 3 replicas, want exactly %d", got, burst)
	}
}

func TestClientIP(t *testing.T) {
	tests := []struct {
		name       string
		remoteAddr string
		xff        string
		trustProxy bool
		want       string
	}{
		{"direct, no proxy", "203.0.113.7:51000", "", false, "203.0.113.7"},
		{"untrusted XFF is ignored", "203.0.113.7:51000", "1.2.3.4", false, "203.0.113.7"},
		{"behind proxy uses XFF", "172.27.0.3:40000", "203.0.113.7", true, "203.0.113.7"},
		// A client sends a fake XFF; our proxy appends the real address.
		// Taking the rightmost entry defeats the spoof.
		{"spoofed XFF, rightmost wins", "172.27.0.3:40000", "1.2.3.4, 203.0.113.7", true, "203.0.113.7"},
		{"trusted but header missing", "172.27.0.3:40000", "", true, "172.27.0.3"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := httptest.NewRequest("GET", "/", nil)
			r.RemoteAddr = tt.remoteAddr
			if tt.xff != "" {
				r.Header.Set("X-Forwarded-For", tt.xff)
			}
			if got := middleware.ClientIP(r, tt.trustProxy); got != tt.want {
				t.Fatalf("ClientIP() = %q, want %q", got, tt.want)
			}
		})
	}
}
