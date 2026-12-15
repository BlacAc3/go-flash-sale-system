package limiter

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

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

func serve(h http.Handler) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", nil))
	return rec
}

func TestShedsOverLimit(t *testing.T) {
	l := New(2)
	next, entered, release := blockingHandler()
	h := l.Middleware(next)

	var wg sync.WaitGroup
	codes := make(chan int, 2)
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); codes <- serve(h).Code }()
	}
	<-entered
	<-entered // both slots are taken now

	rec := serve(h)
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
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusAccepted) })
	if c := serve(l.Middleware(ok)).Code; c != http.StatusAccepted {
		t.Errorf("after release: got %d, want 202", c)
	}
}

// Many goroutines racing for few slots: never more than the limit inside.
func TestNeverExceedsLimit(t *testing.T) {
	const limit, n = 5, 200
	l := New(limit)

	var mu sync.Mutex
	cur, peak := 0, 0
	release := make(chan struct{})
	h := l.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		cur++
		peak = max(peak, cur)
		mu.Unlock()
		<-release
		mu.Lock()
		cur--
		mu.Unlock()
	}))

	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() { defer wg.Done(); serve(h) }()
	}
	close(release)
	wg.Wait()
	if peak > limit {
		t.Errorf("peak in flight %d > limit %d", peak, limit)
	}
}

func TestZeroDisables(t *testing.T) {
	l := New(0)
	if l.Enabled() {
		t.Fatal("New(0) should be disabled")
	}
	next, entered, release := blockingHandler()
	h := l.Middleware(next)

	const n = 20
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() { defer wg.Done(); serve(h) }()
	}
	for range n {
		<-entered // all 20 got in
	}
	close(release)
	wg.Wait()
	if l.Shed() != 0 {
		t.Errorf("Shed = %d, want 0", l.Shed())
	}
}
