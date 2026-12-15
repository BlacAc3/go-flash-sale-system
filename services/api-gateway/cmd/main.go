package main

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/blacac3/flash-sale/pkg/metrics"
	"github.com/blacac3/flash-sale/services/api-gateway/internal/middleware"
	"github.com/go-chi/chi/v5"
	chiMiddleware "github.com/go-chi/chi/v5/middleware"
	"github.com/redis/go-redis/v9"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	jwtSecret := getEnv("JWT_SECRET", "super-super-secret-flash-sale-key")
	inventoryURL := getEnv("INVENTORY_SERVICE_URL", "http://localhost:8081")

	target, err := url.Parse(inventoryURL)
	if err != nil {
		slog.Error("Invalid target URL for inventory service", "error", err)
		os.Exit(1)
	}

	proxy := httputil.NewSingleHostReverseProxy(target)

	// NewSingleHostReverseProxy rewrites the URL but keeps the client's Host
	// header (e.g. localhost:8088). Send the upstream's own host instead:
	// it's what a proxy should do, and Traefik's in-flight ceiling groups
	// requests by Host, so every request to the inventory service must carry
	// the same one to share a single counter.
	director := proxy.Director
	proxy.Director = func(req *http.Request) {
		director(req)
		req.Host = target.Host
	}

	// Reuse upstream connections. http.DefaultTransport keeps only 2 idle
	// connections per host, so under load the proxy would open and close a
	// TCP connection per request, burning ephemeral ports (TIME_WAIT) and
	// adding a handshake to every call. All traffic goes to one host (the
	// load balancer), so allow a large idle pool for it.
	upstream := http.DefaultTransport.(*http.Transport).Clone()
	upstream.MaxIdleConns = 512
	upstream.MaxIdleConnsPerHost = 512
	upstream.IdleConnTimeout = 90 * time.Second
	proxy.Transport = upstream

	r := chi.NewRouter()

	// Tag responses with this gateway replica's ID (the container hostname),
	// so you can see the gateway tier being load-balanced too.
	instanceID, _ := os.Hostname()
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Gateway-Instance", instanceID)
			next.ServeHTTP(w, r)
		})
	})

	// Global HTTP Middlewares
	r.Use(chiMiddleware.RequestID)
	r.Use(chiMiddleware.Logger)
	r.Use(chiMiddleware.Recoverer)
	r.Use(chiMiddleware.Timeout(5 * time.Second))

	// Perimeter Rate Limiter: token bucket per client IP, stored in Redis so
	// every gateway replica shares the same budget. Defaults: 10 req/s, burst 20.
	redisClient := redis.NewClient(&redis.Options{
		Addr: getEnv("REDIS_ADDR", "localhost:6379"),
		// go-redis ignores context deadlines unless this is set, and would
		// fall back to its own multi-second socket timeouts. The limiter
		// passes a 50ms context, so this makes a slow Redis fail fast.
		ContextTimeoutEnabled: true,
	})
	limiter := middleware.NewRedisRateLimiter(redisClient,
		getEnvFloat("RATE_LIMIT_RPS", 10), int(getEnvFloat("RATE_LIMIT_BURST", 20)))
	// Only trust X-Forwarded-For when a proxy we control (Traefik) sits in front.
	trustProxy := getEnv("TRUST_PROXY_HEADERS", "false") == "true"

	// Health Check: registered OUTSIDE the rate limiter. Health checks must not
	// depend on Redis, or a Redis hiccup would make Traefik mark every gateway
	// unhealthy and take the whole API offline.
	r.Get("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"gateway operational"}`))
	})

	// Rate-limited, JWT-protected Reverse-Proxy Endpoints
	r.Group(func(r chi.Router) {
		// Metrics first, so they also count requests the limiter (429) or the
		// JWT check (401) reject: those are exactly what you want to see.
		r.Use(metrics.Instrument("tickets"))
		r.Use(middleware.RateLimitMiddleware(limiter, trustProxy))
		r.Use(middleware.JWTAuth(jwtSecret))

		r.HandleFunc("/api/v1/tickets/*", func(w http.ResponseWriter, r *http.Request) {
			if userID, ok := r.Context().Value(middleware.UserIDKey).(string); ok {
				r.Header.Set("X-User-ID", userID)
			}
			proxy.ServeHTTP(w, r)
		})
	})

	// /metrics on its own port: the public Traefik router sends every path on
	// port 8080 to the gateway, so serving it there would publish it.
	metrics.Serve(":" + getEnv("METRICS_PORT", "9091"))

	port := getEnv("PORT", "8080")
	slog.Info("API Gateway online", "port", port, "inventory_target", inventoryURL)

	if err := http.ListenAndServe(fmt.Sprintf(":%s", port), r); err != nil {
		slog.Error("Gateway failed to start", "error", err)
	}
}

func getEnvFloat(key string, fallback float64) float64 {
	if val, ok := os.LookupEnv(key); ok {
		if f, err := strconv.ParseFloat(val, 64); err == nil {
			return f
		}
	}
	return fallback
}

func getEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok {
		return val
	}
	return fallback
}
