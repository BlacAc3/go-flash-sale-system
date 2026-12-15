package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrSoldOut             = errors.New("Ticket inventory is sold out")
	ErrAlreadyReserved     = errors.New("User already has an active reservation for this event")
	ErrUnexpectedLuaResult = errors.New("Unexpected return status from redis lua script")
)

// Atomic Lua script executed inside Redis.
const reserveStockLua = `
local stock_key = KEYS[1]
local user_lock_key = KEYS[2]

local order_id = ARGV[1]
local ttl_seconds = ARGV[2]

-- 1. Check if user already holds an active reservation
if redis.call("EXISTS", user_lock_key) == 1 then
    return -1
end

-- 2. Check stock availability
local stock = tonumber(redis.call("GET", stock_key) or "0")
if stock <= 0 then
    return 0
end

-- 3. Atomic state updates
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

	// Run executes EVALSHA internally: compiles script once on Redis server for performance
	res, err := r.scriptExec.Run(ctx, r.client, []string{stockKey, userLockKey}, orderID, ttlSeconds).Int64()
	if err != nil {
		return fmt.Errorf("redis script execution failed: %w", err)
	}

	switch res {
	case 1:
		return nil // Successfully reserved
	case 0:
		return ErrSoldOut
	case -1:
		return ErrAlreadyReserved
	default:
		return ErrUnexpectedLuaResult
	}
}
