package main

import (
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/blacac3/flash-sale/pkg/limiter"
	"github.com/blacac3/flash-sale/pkg/metrics"
	"github.com/blacac3/flash-sale/services/inventory-service/internal/handler"
	"github.com/blacac3/flash-sale/services/inventory-service/internal/kafka"
	"github.com/blacac3/flash-sale/services/inventory-service/internal/repository"
	"github.com/redis/go-redis/v9"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	redisAddr := getEnv("REDIS_ADDR", "localhost:6379")
	kafkaBrokers := strings.Split(getEnv("KAFKA_BROKERS", "localhost:9092"), ",")
	kafkaTopic := getEnv("KAFKA_TOPIC", "ticket.reserved")
	port := getEnv("PORT", "8081")

	// 1. Initialize Redis Client & Repo
	redisClient := redis.NewClient(&redis.Options{Addr: redisAddr})
	repo := repository.NewRedisInventoryRepository(redisClient)

	// 2. Initialize Kafka Producer
	producer := kafka.NewKafkaProducer(kafkaBrokers, kafkaTopic)
	defer producer.Close()

	// 3. Setup HTTP Handler
	invHandler := handler.NewInventoryHandler(repo, producer)

	mux := http.NewServeMux()
	// ARTIFICIAL_DELAY_MS simulates a slow replica (GC pauses, noisy neighbour,
	// overloaded host). Used to demo how the load balancer strategy reacts.
	// 0 (default) disables it. Never set it in production.
	delay := time.Duration(getEnvInt("ARTIFICIAL_DELAY_MS", 0)) * time.Millisecond
	// Concurrency limiter: caps how many reservations this replica handles
	// at once and rejects the rest with 503 + Retry-After. In adaptive mode
	// the cap moves between MIN and MAX based on latency (AIMD).
	// See docs/concurrency-limiting.md.
	mode, err := limiter.ParseMode(getEnv("CONCURRENCY_LIMIT_MODE", string(limiter.Adaptive)))
	if err != nil {
		slog.Error("invalid config", "error", err)
		os.Exit(1)
	}
	lim := limiter.New(limiter.Config{
		Mode:      mode,
		Min:       getEnvInt("CONCURRENCY_LIMIT_MIN", 10),
		Max:       getEnvInt("CONCURRENCY_LIMIT_MAX", 67),
		Initial:   getEnvInt("CONCURRENCY_LIMIT_INITIAL", 20),
		Tolerance: getEnvFloat("CONCURRENCY_LIMIT_TOLERANCE", 2.0),
	})
	defer lim.Close()
	lim.RegisterMetrics()
	cfg := lim.Config()
	slog.Info("concurrency limiter", "mode", cfg.Mode, "min", cfg.Min, "max", cfg.Max,
		"initial", cfg.Initial, "tolerance", cfg.Tolerance)

	// Order matters, outermost first:
	//   metrics.Instrument: counts every request, including the 503s the
	//     limiter sheds, so they show up in http_requests_total.
	//   lim.Middleware: admits or sheds, and times what it admits.
	//   withDelay: inside the limiter, so a slow replica's delay counts
	//     against its own limit, like real slowness would.
	mux.Handle("/api/v1/tickets/reserve", metrics.Instrument("reserve")(
		lim.Middleware(withDelay(delay, http.HandlerFunc(invHandler.ReserveTicket)))))
	// CHAOS_ENABLED=true exposes POST /debug/crash, which kills the process
	// the way a real crash would (non-zero exit, no graceful shutdown). Used to
	// test self-healing and failover. Traefik only routes /api/v1/tickets, so
	// this is reachable only from inside the container network.
	if os.Getenv("CHAOS_ENABLED") == "true" {
		mux.HandleFunc("POST /debug/crash", func(w http.ResponseWriter, r *http.Request) {
			slog.Error("chaos: crashing on request")
			os.Exit(2)
		})
	}
	// /healthz is deliberately NOT behind the limiter. A busy replica is
	// still healthy; if its health checks were shed, Traefik would remove
	// it, pushing its load onto the others until they fail too.
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	// Prometheus scrapes /metrics on this separate port. Traefik only routes
	// to port 8081, so metrics are never reachable through the public API.
	metrics.Serve(":" + getEnv("METRICS_PORT", "9091"))

	// Inside Docker the hostname is the container ID, so it uniquely
	// identifies this replica. Lets you see the load balancer at work.
	instanceID, _ := os.Hostname()

	slog.Info("Inventory service running", "port", port, "instance", instanceID, "artificial_delay", delay)
	if err := http.ListenAndServe(fmt.Sprintf(":%s", port), servedBy(instanceID, mux)); err != nil {
		slog.Error("Server failed to start", "error", err)
	}
}

// servedBy tags every response with the replica that handled it.
func servedBy(instanceID string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Served-By", instanceID)
		next.ServeHTTP(w, r)
	})
}

// withDelay sleeps before handling each request. The sleep respects the
// request context, so a cancelled client doesn't keep the goroutine busy.
func withDelay(d time.Duration, next http.Handler) http.Handler {
	if d <= 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(d):
			next.ServeHTTP(w, r)
		case <-r.Context().Done():
		}
	})
}

func getEnvInt(key string, fallback int) int {
	if val, ok := os.LookupEnv(key); ok {
		if n, err := strconv.Atoi(val); err == nil {
			return n
		}
	}
	return fallback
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
