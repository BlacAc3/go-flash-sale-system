package limiter

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestNextLimit(t *testing.T) {
	cfg := Config{Min: 10, Max: 67, Tolerance: 2.0}
	ms := func(n float64) float64 { return n / 1000 }

	tests := []struct {
		name                       string
		limit, avg, baseline, peak float64
		want                       float64
	}{
		{"backs off when latency doubles", 40, ms(5), ms(2), 40, 36},
		{"backs off even if limit is not reached", 40, ms(5), ms(2), 5, 36},
		{"grows when limit is used and latency is fine", 40, ms(3), ms(2), 32, 42},
		{"holds when limit is not used", 40, ms(2), ms(2), 10, 40},
		{"clamps to max", 66, ms(2), ms(2), 66, 67},
		{"clamps to min", 10.5, ms(10), ms(2), 10, 10},
		{"holds on empty window", 40, 0, ms(2), 0, 40},
		{"holds without a baseline", 40, ms(2), 0, 40, 40},
		{"exactly at tolerance is not queueing", 40, ms(4), ms(2), 40, 42},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := nextLimit(tt.limit, tt.avg, tt.baseline, tt.peak, cfg)
			if diff := got - tt.want; diff > 1e-9 || diff < -1e-9 {
				t.Errorf("nextLimit = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestDefaults(t *testing.T) {
	c := Config{Min: 10, Max: 67, Initial: 500}.withDefaults()
	if c.Initial != 67 {
		t.Errorf("Initial should be clamped to Max, got %d", c.Initial)
	}
	if c.Mode != Adaptive || c.Tolerance != 2.0 || c.Tick != 250*time.Millisecond {
		t.Errorf("unexpected defaults: %+v", c)
	}
}

func TestParseMode(t *testing.T) {
	for _, s := range []string{"adaptive", "fixed", "off"} {
		if _, err := ParseMode(s); err != nil {
			t.Errorf("ParseMode(%q): %v", s, err)
		}
	}
	if _, err := ParseMode("bogus"); err == nil {
		t.Error("ParseMode(bogus) should fail")
	}
}

// blockingHandler holds every request until release is closed, so the test
// controls exactly how many requests are in flight.
func blockingHandler() (h http.Handler, entered chan struct{}, release chan struct{}) {
	entered = make(chan struct{}, 100)
	release = make(chan struct{})
	h = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		<-release
		w.WriteHeader(http.StatusAccepted)
	})
	return h, entered, release
}

func serve(h http.Handler) int {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", nil))
	return rec.Code
}

func TestMiddlewareShedsOverLimit(t *testing.T) {
	l := New(Config{Mode: Fixed, Min: 1, Max: 2})
	defer l.Close()

	next, entered, release := blockingHandler()
	h := l.Middleware(next)

	var wg sync.WaitGroup
	codes := make(chan int, 2)
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); codes <- serve(h) }()
	}
	<-entered
	<-entered // both slots are taken now

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("third request: got %d, want 503", rec.Code)
	}
	if rec.Header().Get("Retry-After") != "1" {
		t.Errorf("Retry-After = %q, want 1", rec.Header().Get("Retry-After"))
	}
	if l.Shed() != 1 {
		t.Errorf("Shed = %d, want 1", l.Shed())
	}

	close(release)
	wg.Wait()
	close(codes)
	for c := range codes {
		if c != http.StatusAccepted {
			t.Errorf("admitted request: got %d, want 202", c)
		}
	}
	if l.InFlight() != 0 {
		t.Errorf("InFlight = %d after all requests finished", l.InFlight())
	}
	// A slot is free again.
	next2 := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusAccepted) })
	if c := serve(l.Middleware(next2)); c != http.StatusAccepted {
		t.Errorf("after release: got %d, want 202", c)
	}
}

func TestOffModeNeverSheds(t *testing.T) {
	l := New(Config{Mode: Off, Min: 1, Max: 1})
	defer l.Close()

	next, entered, release := blockingHandler()
	h := l.Middleware(next)

	const n = 20
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() { defer wg.Done(); serve(h) }()
	}
	for range n {
		<-entered // all 20 got in despite Max=1
	}
	close(release)
	wg.Wait()
	if l.Shed() != 0 {
		t.Errorf("Shed = %d, want 0", l.Shed())
	}
}

// The controller backs off under queueing: once the baseline is set by fast
// requests, slow requests that use the limit push it down.
func TestAdaptiveBacksOffUnderQueueing(t *testing.T) {
	l := New(Config{Mode: Adaptive, Min: 2, Max: 50, Initial: 40, Tick: 20 * time.Millisecond, BaselineReset: time.Hour})
	defer l.Close()

	var mu sync.Mutex
	delay := time.Millisecond
	h := l.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		d := delay
		mu.Unlock()
		time.Sleep(d)
	}))

	load := func(d time.Duration) {
		deadline := time.Now().Add(d)
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Now().Before(deadline) {
					serve(h)
				}
			}()
		}
		wg.Wait()
	}

	load(150 * time.Millisecond) // establish a ~1 ms baseline
	before := l.Limit()

	mu.Lock()
	delay = 20 * time.Millisecond // latency jumps far above 2× baseline
	mu.Unlock()
	load(300 * time.Millisecond)

	if after := l.Limit(); after >= before {
		t.Errorf("limit did not back off: before %.1f, after %.1f", before, after)
	}
}

func TestFixedModeKeepsMax(t *testing.T) {
	l := New(Config{Mode: Fixed, Min: 10, Max: 67, Initial: 20})
	defer l.Close()
	if l.Limit() != 67 {
		t.Errorf("Fixed limit = %v, want 67", l.Limit())
	}
}
