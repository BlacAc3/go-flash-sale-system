package main

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"time"

	"github.com/blacac3/flash-sale/services/api-gateway/internal/middleware"
	"github.com/go-chi/chi/v5"
	chiMiddleware "github.com/go-chi/chi/v5/middleware"
	"golang.org/x/time/rate"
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

	r := chi.NewRouter()

	// Global HTTP Middlewares
	r.Use(chiMiddleware.RequestID)
	r.Use(chiMiddleware.Logger)
	r.Use(chiMiddleware.Recoverer)
	r.Use(chiMiddleware.Timeout(5 * time.Second))

	// Perimeter Rate Limiter: 10 req/sec, burst allowance 20
	ipLimiter := middleware.NewIPRateLimiter(rate.Limit(10), 20)
	r.Use(middleware.RateLimitMiddleware(ipLimiter))

	// Health Check
	r.Get("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"gateway operational"}`))
	})

	// Protected Reverse-Proxy Endpoints
	r.Group(func(r chi.Router) {
		r.Use(middleware.JWTAuth(jwtSecret))

		r.HandleFunc("/api/v1/tickets/*", func(w http.ResponseWriter, r *http.Request) {
			if userID, ok := r.Context().Value(middleware.UserIDKey).(string); ok {
				r.Header.Set("X-User-ID", userID)
			}
			proxy.ServeHTTP(w, r)
		})
	})

	port := getEnv("PORT", "8080")
	slog.Info("API Gateway online", "port", port, "inventory_target", inventoryURL)

	if err := http.ListenAndServe(fmt.Sprintf(":%s", port), r); err != nil {
		slog.Error("Gateway failed to start", "error", err)
	}
}

func getEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok {
		return val
	}
	return fallback
}
