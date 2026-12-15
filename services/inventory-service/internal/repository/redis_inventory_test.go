package repository_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blacac3/flash-sale/services/inventory-service/internal/repository"
	"github.com/redis/go-redis/v9"
)

func TestConcurrentReservations_ZeroDoubleBooking(t *testing.T) {
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})

	ctx := context.Background()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Skip("Redis is not running on localhost:6379; skipping test")
	}

	repo := repository.NewRedisInventoryRepository(client)
	eventID := "rock_concert_2026"
	initialStock := 10

	// Pre-seed stock with 10 tickets
	_ = repo.SetStock(ctx, eventID, initialStock)

	totalRequests := 100
	var successfulReservations int64
	var soldOutErrors int64
	var wg sync.WaitGroup

	// Launch 100 concurrent goroutines fighting for 10 tickets
	for i := 1; i <= totalRequests; i++ {
		wg.Add(1)
		go func(userID int) {
			defer wg.Done()

			uID := fmt.Sprintf("user_%d", userID)
			oID := fmt.Sprintf("order_%d", userID)

			err := repo.ReserveTicket(ctx, eventID, uID, oID, 10*time.Minute)
			switch err {
			case nil:
				atomic.AddInt64(&successfulReservations, 1)
			case repository.ErrSoldOut:
				atomic.AddInt64(&soldOutErrors, 1)

			}
			// if err == nil {
			// 	atomic.AddInt64(&successfulReservations, 1)
			// } else if err == repository.ErrSoldOut {
			// 	atomic.AddInt64(&soldOutErrors, 1)
			// }
		}(i)
	}

	wg.Wait()

	finalStock, _ := repo.GetStock(ctx, eventID)

	t.Logf("Successful Reservations: %d", successfulReservations)
	t.Logf("Sold Out Responses: %d", soldOutErrors)
	t.Logf("Final Stock Remaining: %d", finalStock)

	if successfulReservations != int64(initialStock) {
		t.Fatalf("CRITICAL: Expected exactly %d reservations, got %d", initialStock, successfulReservations)
	}

	if finalStock != 0 {
		t.Fatalf("CRITICAL: Expected final stock to be 0, got %d", finalStock)
	}
}
