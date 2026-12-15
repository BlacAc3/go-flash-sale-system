package main

import (
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"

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
	mux.HandleFunc("/api/v1/tickets/reserve", invHandler.ReserveTicket)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	slog.Info("Inventory service running", "port", port)
	if err := http.ListenAndServe(fmt.Sprintf(":%s", port), mux); err != nil {
		slog.Error("Server failed to start", "error", err)
	}
}

func getEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok {
		return val
	}
	return fallback
}
