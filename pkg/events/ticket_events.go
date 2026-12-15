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
