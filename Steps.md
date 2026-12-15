## Phase 1: Workspace Initialization & Shared Events Package

In a Go monorepo housing multiple microservices, standard `go.mod` files can quickly become a dependency nightmare. We utilize **Go Workspaces (`go.work`)** (introduced in Go 1.18) to allow local cross-module references without cluttering production code with `replace` directives.

### 1. Root Directory & Go Workspace Setup

Run the following in your terminal:

```bash
mkdir -p flash-sale-system/pkg/events
mkdir -p flash-sale-system/services/inventory-service/internal/repository
cd flash-sale-system

# Initialize the multi-module workspace
go work init ./pkg/events ./services/inventory-service

```

### 2. Define the Event Contract (`pkg/events`)

Go emphasizes clear, explicit data contracts. We create a shared `events` module that defines the CloudEvents-compliant payload emitted when stock is claimed.

Navigate to `pkg/events` and initialize its module:

```bash
cd pkg/events
go mod init github.com/flash-sale/pkg/events

```

Create `pkg/events/ticket_events.go`:

```go
package events

import (
	"time"
)

// TicketReservedEvent represents the immutable CloudEvent payload published to Kafka.
type TicketReservedEvent struct {
	SpecVersion     string            `json:"specversion"`
	Type            string            `json:"type"`
	Source          string            `json:"source"`
	ID              string            `json:"id"`
	Time            time.Time         `json:"time"`
	DataContentType string            `json:"datacontenttype"`
	Data            TicketReserveData `json:"data"`
}

type TicketReserveData struct {
	OrderID     string `json:"order_id"`
	UserID      string `json:"user_id"`
	EventID     string `json:"event_id"`
	TicketCount int    `json:"ticket_count"`
	AmountCents int64  `json:"amount_cents"`
	ExpiresAt   int64  `json:"expires_at"` // Unix timestamp
}

// NewTicketReservedEvent acts as a constructor function guaranteeing valid event defaults.
func NewTicketReservedEvent(orderID, userID, eventID string, ticketCount int, amountCents int64, ttlSeconds int64) TicketReservedEvent {
	now := time.Now().UTC()
	return TicketReservedEvent{
		SpecVersion:     "1.0",
		Type:            "com.flashsale.ticket.reserved",
		Source:          "/services/inventory",
		ID:              "evt_" + orderID,
		Time:            now,
		DataContentType: "application/json",
		Data: TicketReserveData{
			OrderID:     orderID,
			UserID:      userID,
			EventID:     eventID,
			TicketCount: ticketCount,
			AmountCents: amountCents,
			ExpiresAt:   now.Add(time.Duration(ttlSeconds) * time.Second).Unix(),
		},
	}
}

```

> **Go Concept Mastery**: Notice how struct field tags (e.g., ``json:"order_id"``) dictate reflection-based JSON marshaling. Unlike Python or JavaScript, field names in Go must be **Capitalized** to be exported (public) across packages.

---

## Phase 2: The Core Inventory Engine & Atomic Redis Lua Script

Relational database locks (`SELECT ... FOR UPDATE`) under a 50,000 RPS surge will exhaust your connection pool in milliseconds. To enforce zero double-booking, we execute single-threaded, atomic Lua scripts directly inside Redis.

Navigate to `services/inventory-service`:

```bash
cd ../services/inventory-service
go mod init github.com/blacac3/flash-sale/services/inventory-service
go get github.com/redis/go-redis/v9

```

### 1. Repository Interface & Lua Script Implementation

Create `services/inventory-service/internal/repository/redis_inventory.go`:

```go
package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrSoldOut             = errors.New("ticket inventory is sold out")
	ErrAlreadyReserved     = errors.New("user already has an active reservation for this event")
	ErrUnexpectedLuaResult = errors.New("unexpected return status from redis lua script")
)

// Embedded Lua script for atomic stock check and reservation.
// Executed directly inside Redis engine memory thread.
const reserveStockLua = `
local stock_key = KEYS[1]
local user_lock_key = KEYS[2]

local order_id = ARGV[1]
local ttl_seconds = ARGV[2]

-- Check if user already holds an active reservation
if redis.call("EXISTS", user_lock_key) == 1 then
    return -1
end

-- Check stock availability
local stock = tonumber(redis.call("GET", stock_key) or "0")
if stock <= 0 then
    return 0
end

-- Atomic state updates
redis.call("DECR", stock_key)
redis.call("SET", user_lock_key, order_id, "EX", ttl_seconds)

return 1
`

type InventoryRepository interface {
	ReserveTicket(ctx context.Context, eventID, userID, orderID string, lockTTL time.Duration) error
	SetStock(ctx context.Context, eventID string, amount int) error
	GetStock(ctx context.Context, eventID string) (int, error)
}

type RedisInventoryRepository struct {
	client     *redis.Client
	luaSHA     string
	scriptExec *redis.Script
}

func NewRedisInventoryRepository(client *redis.Client) *RedisInventoryRepository {
	return &RedisInventoryRepository{
		client:     client,
		scriptExec: redis.NewScript(reserveStockLua),
	}
}

func (r *RedisInventoryRepository) SetStock(ctx context.Context, eventID string, amount int) error {
	key := fmt.Sprintf("ticket:%s:stock", eventID)
	return r.client.Set(ctx, key, amount, 0).Err()
}

func (r *RedisInventoryRepository) GetStock(ctx context.Context, eventID string) (int, error) {
	key := fmt.Sprintf("ticket:%s:stock", eventID)
	return r.client.Get(ctx, key).Int()
}

func (r *RedisInventoryRepository) ReserveTicket(ctx context.Context, eventID, userID, orderID string, lockTTL time.Duration) error {
	stockKey := fmt.Sprintf("ticket:%s:stock", eventID)
	userLockKey := fmt.Sprintf("ticket:%s:lock:%s", eventID, userID)

	ttlSeconds := int(lockTTL.Seconds())

	// EVALSHA optimization via go-redis: compiles script once on Redis server
	res, err := r.scriptExec.Run(ctx, r.client, []string{stockKey, userLockKey}, orderID, ttlSeconds).Int64()
	if err != nil {
		return fmt.Errorf("redis script execution failed: %w", err)
	}

	switch res {
	case 1:
		return nil // Success
	case 0:
		return ErrSoldOut
	case -1:
		return ErrAlreadyReserved
	default:
		return ErrUnexpectedLuaResult
	}
}

```

> **Go Idiom Deep-Dive**:
> 1. **Implicit Interfaces**: `RedisInventoryRepository` does not explicitly declare `implements InventoryRepository`. In Go, if a struct methods signature matches an interface, it implicitly implements it.
> 2. **Context Propagation (`ctx context.Context`)**: Idiomatic Go functions that do network I/O must accept `ctx` as their first parameter to enable request cancellation, deadlines, and trace propagation.
> 3. **Error Wrapping (`%w`)**: We wrap lower-level errors using `fmt.Errorf("...: %w", err)` to preserve error chains, allowing callers to inspect root causes using `errors.Is()`.
> 
> 

---

## Phase 3: Verifying Zero Double-Booking Under Concurrency

To prove our architecture holds firm before launching HTTP servers, we construct a concurrent test running 100 parallel goroutines fighting over 10 tickets.

Create `services/inventory-service/internal/repository/redis_inventory_test.go`:

```go
package repository_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/flash-sale/services/inventory-service/internal/repository"
	"github.com/redis/go-redis/v9"
)

func TestConcurrentReservations_ZeroDoubleBooking(t *testing.T) {
	// Standup local test client (assumes Redis running locally on default port)
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})

	ctx := context.Background()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Skip("Redis is not reachable on localhost:6379; skipping integration test")
	}

	repo := repository.NewRedisInventoryRepository(client)
	eventID := "test_event_101"
	initialStock := 10

	// Pre-seed stock
	_ = repo.SetStock(ctx, eventID, initialStock)

	totalRequests := 100
	var successfulReservations int64
	var soldOutErrors int64
	var wg sync.WaitGroup

	// Launch 100 concurrent goroutines simultaneously
	for i := 1; i <= totalRequests; i++ {
		wg.Add(1)
		go func(userID int) {
			defer wg.Done()

			uID := fmt.Sprintf("user_%d", userID)
			oID := fmt.Sprintf("order_%d", userID)

			err := repo.ReserveTicket(ctx, eventID, uID, oID, 10*time.Minute)
			if err == nil {
				atomic.AddInt64(&successfulReservations, 1)
			} else if err == repository.ErrSoldOut {
				atomic.AddInt64(&soldOutErrors, 1)
			}
		}(i)
	}

	wg.Wait()

	finalStock, _ := repo.GetStock(ctx, eventID)

	t.Logf("Successful Reservations: %d", successfulReservations)
	t.Logf("Sold Out Declared: %d", soldOutErrors)
	t.Logf("Final Stock Remaining: %d", finalStock)

	if successfulReservations != int64(initialStock) {
		t.Fatalf("CRITICAL FAILURE: Expected exactly %d successful reservations, got %d", initialStock, successfulReservations)
	}

	if finalStock != 0 {
		t.Fatalf("CRITICAL FAILURE: Expected stock to be exactly 0, got %d", finalStock)
	}
}

```

To run this test with Go's built-in Data Race Detector:

```bash
go test -v -race ./internal/repository/

```

---

## Immediate Action Items

1. **Start Redis infrastructure via Docker**:
```bash
docker run -d --name redis-flashsale -p 6379:6379 redis:7-alpine

```


2. **Execute the race-condition unit test**: Verify that `go test -v -race ./...` yields zero race conditions and guarantees that exactly 10 reservations succeed out of 100 concurrent calls.

Once you have validated this step locally, inform me, sir, and we shall proceed immediately to **Phase 2: Building the High-Throughput API Gateway with Fiber/Chi, JWT Claims Validation, and Token-Bucket Rate Limiting**.
