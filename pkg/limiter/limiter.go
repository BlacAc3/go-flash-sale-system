// Package limiter caps how many requests a service handles at the same time.
//
// It's a concurrency limit, not a rate limit: it counts requests that are
// in progress right now, not requests per second. When the cap is reached,
// new requests are rejected immediately with 503 + Retry-After instead of
// waiting in a queue, so latency stays low for the requests that are accepted.
//
// In adaptive mode the cap moves on its own (AIMD, like TCP congestion
// control): it grows slowly while latency stays close to its baseline and
// shrinks by 10% as soon as latency shows that requests are queueing.
//
// See docs/concurrency-limiting.md for the full explanation.
package limiter

import (
	"fmt"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blacac3/flash-sale/pkg/metrics"
)

// Mode selects how the limit behaves.
type Mode string

const (
	// Adaptive moves the limit between Min and Max based on latency.
	Adaptive Mode = "adaptive"
	// Fixed always uses Max. Useful to compare against Adaptive.
	Fixed Mode = "fixed"
	// Off lets every request through. Useful to measure the system without limits.
	Off Mode = "off"
)

// Config holds the limiter settings. Zero values get sensible defaults.
type Config struct {
	Mode    Mode
	Min     int // the adaptive limit never goes below this
	Max     int // the adaptive limit never goes above this; Fixed uses it as the limit
	Initial int // starting limit in Adaptive mode

	// Tolerance: if a window's average latency is more than Tolerance times
	// the baseline, requests are queueing and the limit backs off.
	Tolerance float64

	// Tick is the length of one measurement window.
	Tick time.Duration
	// BaselineReset is how often the baseline is re-measured, so it can
	// follow real changes (a slower Redis, a new deploy) instead of being
	// stuck at the best latency ever seen.
	BaselineReset time.Duration
}

func (c Config) withDefaults() Config {
	if c.Mode == "" {
		c.Mode = Adaptive
	}
	if c.Min <= 0 {
		c.Min = 10
	}
	if c.Max < c.Min {
		c.Max = c.Min
	}
	if c.Initial <= 0 {
		c.Initial = c.Min
	}
	c.Initial = min(max(c.Initial, c.Min), c.Max)
	if c.Tolerance <= 1 {
		c.Tolerance = 2.0
	}
	if c.Tick <= 0 {
		c.Tick = 250 * time.Millisecond
	}
	if c.BaselineReset <= 0 {
		c.BaselineReset = 10 * time.Second
	}
	return c
}

// ParseMode turns "adaptive", "fixed" or "off" into a Mode.
func ParseMode(s string) (Mode, error) {
	switch m := Mode(s); m {
	case Adaptive, Fixed, Off:
		return m, nil
	}
	return "", fmt.Errorf("unknown concurrency limit mode %q (want adaptive, fixed or off)", s)
}

// Limiter is an HTTP concurrency limiter. Create it with New, wrap handlers
// with Middleware, and call Close when done.
type Limiter struct {
	cfg Config

	// Hot path: everything a request touches is atomic, no locks.
	inflight atomic.Int64
	allowed  atomic.Int64 // floor(limit), what the middleware compares against
	shed     atomic.Uint64

	// Current window, emptied by the controller on every tick.
	winCount atomic.Int64
	winNanos atomic.Int64
	winPeak  atomic.Int64

	// Controller state. Only the controller goroutine writes these; the
	// mutex is for Limit(), which metrics read from another goroutine.
	mu    sync.Mutex
	limit float64

	stop chan struct{}
	done chan struct{}
}

// New creates a limiter and, in Adaptive mode, starts its controller.
func New(cfg Config) *Limiter {
	cfg = cfg.withDefaults()
	l := &Limiter{cfg: cfg, stop: make(chan struct{}), done: make(chan struct{})}

	start := cfg.Initial
	if cfg.Mode == Fixed {
		start = cfg.Max
	}
	l.setLimit(float64(start))

	if cfg.Mode == Adaptive {
		go l.run()
	} else {
		close(l.done)
	}
	return l
}

// Config returns the effective configuration (with defaults applied).
func (l *Limiter) Config() Config { return l.cfg }

// Limit returns the current limit.
func (l *Limiter) Limit() float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.limit
}

// InFlight returns how many requests are being handled right now.
func (l *Limiter) InFlight() int64 { return l.inflight.Load() }

// Shed returns how many requests were rejected since start.
func (l *Limiter) Shed() uint64 { return l.shed.Load() }

// Close stops the controller goroutine.
func (l *Limiter) Close() {
	select {
	case <-l.stop:
	default:
		close(l.stop)
	}
	<-l.done
}

// RegisterMetrics exposes concurrency_limit and concurrency_limit_shed_total
// through pkg/metrics, so they carry the replica label. Call it once per
// process; registering the same names twice panics.
func (l *Limiter) RegisterMetrics() {
	metrics.NewGaugeFunc("concurrency_limit",
		"Current concurrency limit: requests this replica accepts at the same time.",
		l.Limit)
	metrics.NewCounterFunc("concurrency_limit_shed_total",
		"Requests rejected with 503 because the concurrency limit was reached.",
		func() float64 { return float64(l.Shed()) })
}

// Middleware rejects requests over the limit with 503 + Retry-After: 1 and
// passes the rest to next, timing them for the adaptive controller.
func (l *Limiter) Middleware(next http.Handler) http.Handler {
	if l.cfg.Mode == Off {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Increment first, then check. "Check, then increment" would let two
		// requests both see room for one and both get in.
		n := l.inflight.Add(1)
		if n > l.allowed.Load() {
			l.inflight.Add(-1)
			l.shed.Add(1)
			w.Header().Set("Retry-After", "1")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"server busy, retry later"}`))
			return
		}
		storeMax(&l.winPeak, n)

		start := time.Now()
		defer func() {
			l.inflight.Add(-1)
			l.winNanos.Add(int64(time.Since(start)))
			l.winCount.Add(1)
		}()
		next.ServeHTTP(w, r)
	})
}

func (l *Limiter) setLimit(v float64) {
	l.mu.Lock()
	l.limit = v
	l.mu.Unlock()
	l.allowed.Store(int64(math.Floor(v)))
}

// run is the AIMD controller loop: once per Tick it reads the window that
// just ended, updates the baseline, and moves the limit.
func (l *Limiter) run() {
	defer close(l.done)
	t := time.NewTicker(l.cfg.Tick)
	defer t.Stop()

	var (
		baseline  float64 // lowest window average seen (seconds)
		periodMin float64 // lowest window average in the current reset period
		lastReset = time.Now()
	)
	for {
		select {
		case <-l.stop:
			return
		case now := <-t.C:
			count := l.winCount.Swap(0)
			nanos := l.winNanos.Swap(0)
			peak := l.winPeak.Swap(0)

			var avg float64
			if count > 0 {
				avg = time.Duration(nanos / count).Seconds()
				if baseline == 0 || avg < baseline {
					baseline = avg
				}
				if periodMin == 0 || avg < periodMin {
					periodMin = avg
				}
			}

			l.setLimit(nextLimit(l.Limit(), avg, baseline, float64(peak), l.cfg))

			// Re-measure the baseline: forget the all-time best and keep
			// the best of the last period. If latency really got worse
			// (slower dependency), the limit stops backing off forever.
			if now.Sub(lastReset) >= l.cfg.BaselineReset {
				if periodMin > 0 {
					baseline = periodMin
				}
				periodMin = 0
				lastReset = now
			}
		}
	}
}

// nextLimit is one AIMD step. It's a pure function so it can be tested
// without timers or goroutines.
//
//   - Empty window (avg == 0): nothing was measured, keep the limit.
//   - avg > Tolerance × baseline: requests are queueing. Multiplicative
//     decrease: back off 10% at once.
//   - peak ≥ 80% of the limit: the limit is actually being used and latency
//     is fine. Additive increase: try 2 more.
//   - Otherwise the limit isn't the bottleneck; growing it would only let a
//     future burst in without having tested that level. Keep it.
func nextLimit(limit, avg, baseline, peak float64, cfg Config) float64 {
	lo, hi := float64(cfg.Min), float64(cfg.Max)
	switch {
	case avg <= 0 || baseline <= 0:
		return limit
	case avg > cfg.Tolerance*baseline:
		return max(lo, limit*0.9)
	case peak >= 0.8*limit:
		return min(hi, limit+2)
	default:
		return limit
	}
}

// storeMax sets *a to v if v is larger.
func storeMax(a *atomic.Int64, v int64) {
	for {
		cur := a.Load()
		if v <= cur || a.CompareAndSwap(cur, v) {
			return
		}
	}
}
