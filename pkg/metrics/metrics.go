// Package metrics gives every flash-sale service the same Prometheus metrics.
//
// Each service:
//  1. wraps its HTTP handlers with Instrument("route-name"), which records
//     request count, latency and in-flight requests;
//  2. creates its own business counters with NewCounterVec;
//  3. calls Serve(":9091") to expose /metrics on a separate, internal port.
//
// Every metric automatically gets a "replica" label set to the container's
// hostname: the same ID the X-Served-By and X-Gateway-Instance headers show.
// That's what lets Grafana draw one line per replica.
package metrics

import (
	"log/slog"
	"net/http"
	"os"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	// registry holds exactly the metrics this process exposes. A dedicated
	// registry (not prometheus.DefaultRegisterer) means nothing gets exposed
	// by accident just because some library registered it globally.
	registry = prometheus.NewRegistry()

	// reg adds replica="<hostname>" to everything registered through it.
	reg prometheus.Registerer

	httpRequests *prometheus.CounterVec
	httpDuration *prometheus.HistogramVec
	httpInFlight *prometheus.GaugeVec
)

func init() {
	host, _ := os.Hostname()
	reg = prometheus.WrapRegistererWith(prometheus.Labels{"replica": host}, registry)

	// Go runtime (goroutines, GC, heap) and process (CPU, memory, open files).
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	f := promauto.With(reg)
	httpRequests = f.NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total",
		Help: "HTTP requests handled, by route, method and status code.",
	}, []string{"route", "method", "code"})

	httpDuration = f.NewHistogramVec(prometheus.HistogramOpts{
		Name: "http_request_duration_seconds",
		Help: "Time to handle an HTTP request, by route and method.",
		// From 1 ms to 2.5 s. Percentiles (p95, p99) are estimated from these buckets.
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5},
	}, []string{"route", "method"})

	httpInFlight = f.NewGaugeVec(prometheus.GaugeOpts{
		Name: "http_requests_in_flight",
		Help: "HTTP requests currently being handled, by route.",
	}, []string{"route"})
}

// Instrument returns middleware that records metrics for one route.
//
// route must be a fixed name ("reserve", "tickets"), never the raw URL path:
// every distinct label value creates a new time series, so putting user input
// in a label (IDs, paths) can create millions of series and sink Prometheus.
func Instrument(route string) func(http.Handler) http.Handler {
	l := prometheus.Labels{"route": route}
	counter := httpRequests.MustCurryWith(l)
	duration := httpDuration.MustCurryWith(l)
	inFlight := httpInFlight.With(l)

	return func(next http.Handler) http.Handler {
		return promhttp.InstrumentHandlerInFlight(inFlight,
			promhttp.InstrumentHandlerDuration(duration,
				promhttp.InstrumentHandlerCounter(counter, next)))
	}
}

// NewCounterVec creates and registers a counter with the replica label.
// Pass the label values you know in advance to initValues so the series exist
// at 0 from the start; otherwise rate() can't see the first increment.
func NewCounterVec(name, help string, labels []string, initValues ...[]string) *prometheus.CounterVec {
	c := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, labels)
	for _, v := range initValues {
		c.WithLabelValues(v...)
	}
	return c
}

// NewGaugeFunc registers a gauge (with the replica label) whose value is read
// from fn at scrape time. Use it for values the code already keeps, like a
// current limit, so there's nothing to keep in sync.
func NewGaugeFunc(name, help string, fn func() float64) {
	promauto.With(reg).NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, fn)
}

// NewCounterFunc registers a counter (with the replica label) whose value is
// read from fn at scrape time. fn must only ever go up.
func NewCounterFunc(name, help string, fn func() float64) {
	promauto.With(reg).NewCounterFunc(prometheus.CounterOpts{Name: name, Help: help}, fn)
}

// Serve exposes /metrics on addr (e.g. ":9091") in the background.
//
// It's a separate port on purpose: Traefik routes only the service's main
// port, so metrics are reachable by Prometheus inside the Docker network but
// never through the public API.
func Serve(addr string) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{Registry: registry}))
	go func() {
		slog.Info("metrics endpoint online", "addr", addr)
		if err := http.ListenAndServe(addr, mux); err != nil {
			slog.Error("metrics endpoint failed", "error", err)
		}
	}()
}
