package handler

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/blacac3/flash-sale/pkg/events"
	"github.com/blacac3/flash-sale/pkg/metrics"
	"github.com/blacac3/flash-sale/services/inventory-service/internal/kafka"
	"github.com/blacac3/flash-sale/services/inventory-service/internal/repository"
	"github.com/google/uuid"
)

// reservations counts the outcome of every reservation attempt. Unlike
// http_requests_total (which only sees status codes), this names the
// business result, so a dashboard can show "tickets sold per second".
var reservations = metrics.NewCounterVec(
	"inventory_reservations_total",
	"Reservation attempts by result: reserved, sold_out, already_reserved, error.",
	[]string{"result"},
	[]string{"reserved"}, []string{"sold_out"}, []string{"already_reserved"}, []string{"error"},
)

type ReserveRequest struct {
	EventID     string `json:"event_id"`
	TicketCount int    `json:"ticket_count"`
	AmountCents int64  `json:"amount_cents"`
}

type ReserveResponse struct {
	OrderID   string `json:"order_id"`
	Status    string `json:"status"`
	ExpiresAt int64  `json:"expires_at"`
}

type InventoryHandler struct {
	repo     repository.InventoryRepository
	producer kafka.EventProducer
}

func NewInventoryHandler(repo repository.InventoryRepository, producer kafka.EventProducer) *InventoryHandler {
	return &InventoryHandler{
		repo:     repo,
		producer: producer,
	}
}

func (h *InventoryHandler) ReserveTicket(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
		return
	}

	// Extract User ID attached by the API Gateway
	userID := r.Header.Get("X-User-ID")
	if userID == "" {
		http.Error(w, `{"error":"missing x-user-id header"}`, http.StatusBadRequest)
		return
	}

	var req ReserveRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid request payload"}`, http.StatusBadRequest)
		return
	}

	orderID := "ord_" + uuid.New().String()
	ttlSeconds := int64(600) // 10 minute reservation TTL

	// 1. Attempt atomic Redis reservation
	err := h.repo.ReserveTicket(r.Context(), req.EventID, userID, orderID, time.Duration(ttlSeconds)*time.Second)
	if err != nil {
		if errors.Is(err, repository.ErrSoldOut) {
			reservations.WithLabelValues("sold_out").Inc()
			w.WriteHeader(http.StatusGone) // 410 Gone
			_, _ = w.Write([]byte(`{"error":"tickets sold out"}`))
			return
		}
		if errors.Is(err, repository.ErrAlreadyReserved) {
			reservations.WithLabelValues("already_reserved").Inc()
			w.WriteHeader(http.StatusConflict) // 409 Conflict
			_, _ = w.Write([]byte(`{"error":"active reservation already exists"}`))
			return
		}

		reservations.WithLabelValues("error").Inc()
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}
	reservations.WithLabelValues("reserved").Inc()

	// 2. Build CloudEvent contract from pkg/events
	event := events.NewTicketReservedEvent(
		orderID,
		userID,
		req.EventID,
		req.TicketCount,
		req.AmountCents,
		ttlSeconds,
	)

	// 3. Publish event asynchronously to Kafka
	_ = h.producer.PublishTicketReserved(r.Context(), event)

	// 4. Return HTTP 202 Accepted to customer
	resp := ReserveResponse{
		OrderID:   orderID,
		Status:    "PENDING_PAYMENT",
		ExpiresAt: event.Data.ExpiresAt,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(resp)
}
