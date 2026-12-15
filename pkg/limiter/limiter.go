// Package limiter caps how many requests a service handles at the same time.
//
// It's a concurrency limit, not a rate limit: it counts requests that are
// in progress right now, not requests per second. When the cap is reached,
// new requests are rejected immediately with 503 + Retry-After instead of
// waiting in a queue, so latency stays low for the requests that are accepted.
//
// See docs/concurrency-limiting.md for the full explanation.
package limiter

import (
	"net/http"
	"sync/atomic"

	"github.com/blacac3/flash-sale/pkg/metrics"
)

// Limiter is a fixed HTTP concurrency limiter. Create it with New and wrap
// handlers with Middleware.
type Limiter struct {
	limit    int64 // 0 or less: no limit
	inflight atomic.Int64
	shed     atomic.Uint64
}

// New creates a limiter that admits at most limit concurrent requests.
// A limit of 0 or less disables it: every request goes through.
func New(limit int) *Limiter {
	return &Limiter{limit: int64(limit)}
}

// Limit returns the configured limit (0 when disabled).
func (l *Limiter) Limit() int { return int(max(l.limit, 0)) }

// Enabled reports whether the limiter rejects anything at all.
func (l *Limiter) Enabled() bool { return l.limit > 0 }

// InFlight returns how many requests are being handled right now.
func (l *Limiter) InFlight() int64 { return l.inflight.Load() }

// Shed returns how many requests were rejected since start.
func (l *Limiter) Shed() uint64 { return l.shed.Load() }

// RegisterMetrics exposes concurrency_limit and concurrency_limit_shed_total
// through pkg/metrics, so they carry the replica label. Call it once per
// process; registering the same names twice panics.
func (l *Limiter) RegisterMetrics() {
	metrics.NewGaugeFunc("concurrency_limit",
		"Concurrency limit: requests this replica accepts at the same time (0 = no limit).",
		func() float64 { return float64(l.Limit()) })
	metrics.NewCounterFunc("concurrency_limit_shed_total",
		"Requests rejected with 503 because the concurrency limit was reached.",
		func() float64 { return float64(l.Shed()) })
}

// Middleware rejects requests over the limit with 503 + Retry-After: 1 and
// passes the rest to next.
func (l *Limiter) Middleware(next http.Handler) http.Handler {
	if !l.Enabled() {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Increment first, then check. "Check, then increment" would let two
		// requests both see room for one and both get in.
		if l.inflight.Add(1) > l.limit {
			l.inflight.Add(-1)
			l.shed.Add(1)
			w.Header().Set("Retry-After", "1")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"server busy, retry later"}`))
			return
		}
		defer l.inflight.Add(-1)
		next.ServeHTTP(w, r)
	})
}
