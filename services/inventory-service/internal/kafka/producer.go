package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/blacac3/flash-sale/pkg/events"
	"github.com/blacac3/flash-sale/pkg/metrics"
	"github.com/segmentio/kafka-go"
)

// kafkaMessages counts messages Kafka actually confirmed (or rejected).
// The writer is asynchronous: WriteMessages only queues the message and
// returns nil straight away, so its error says nothing about delivery. The
// real outcome arrives later in the Completion callback, which feeds this.
var kafkaMessages = metrics.NewCounterVec(
	"inventory_kafka_messages_total",
	"Messages sent to Kafka by result: delivered or failed.",
	[]string{"result"},
	[]string{"delivered"}, []string{"failed"},
)

type EventProducer interface {
	PublishTicketReserved(ctx context.Context, event events.TicketReservedEvent) error
	Close() error
}

type KafkaProducer struct {
	writer *kafka.Writer
}

func NewKafkaProducer(brokers []string, topic string) *KafkaProducer {
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  topic,
		Balancer:               &kafka.Hash{}, // Routes by Message Key (EventID) for partition ordering
		AllowAutoTopicCreation: true,
		Async:                  true, // Non-blocking write buffer for high throughput
		Completion: func(messages []kafka.Message, err error) {
			if err != nil {
				kafkaMessages.WithLabelValues("failed").Add(float64(len(messages)))
				slog.Error("kafka delivery failed", "messages", len(messages), "error", err)
				return
			}
			kafkaMessages.WithLabelValues("delivered").Add(float64(len(messages)))
		},
	}

	return &KafkaProducer{writer: writer}
}

func (p *KafkaProducer) PublishTicketReserved(ctx context.Context, event events.TicketReservedEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal TicketReservedEvent: %w", err)
	}

	// Use EventID as the partition Key to guarantee in-order delivery per event
	msg := kafka.Message{
		Key:   []byte(event.Data.EventID),
		Value: payload,
	}

	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("failed to publish message to kafka: %w", err)
	}

	slog.Info("Published TicketReservedEvent", "order_id", event.Data.OrderID, "event_id", event.Data.EventID)
	return nil
}

func (p *KafkaProducer) Close() error {
	return p.writer.Close()
}
