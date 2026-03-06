package kafka

import (
	"context"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/pkg/logger"
)

// kafkaErrLogger wraps our structured logger to satisfy kafka.Logger interface
type kafkaErrLogger struct{ log *logger.Logger }

func (k *kafkaErrLogger) Printf(msg string, args ...interface{}) {
	k.log.Warnw("kafka writer error", "msg", fmt.Sprintf(msg, args...))
}

// Producer wraps kafka-go writer for async event publishing
type Producer struct {
	writer *kafka.Writer
	topic  string
	log    *logger.Logger
}

// NewProducer creates a new Kafka producer
// Uses OrgID as partition key for ordered processing per tenant
func NewProducer(brokers []string, topic string, log *logger.Logger) *Producer {
	errLog := &kafkaErrLogger{log: log.WithService("kafka-writer")}
	writer := &kafka.Writer{
		Addr:            kafka.TCP(brokers...),
		Topic:           topic,
		Balancer:        &kafka.Hash{},         // Partition by key (OrgID)
		BatchSize:       5000,                  // 5k messages max per partition batch
		BatchTimeout:    5 * time.Millisecond,  // Flush every 5ms for low latency
		BatchBytes:      8 * 1024 * 1024,       // 8MB max per batch
		Async:           true,                  // Non-blocking: queue and return immediately
		RequiredAcks:    kafka.RequireOne,      // Leader-ack only — fast
		Compression:     kafka.Snappy,
		MaxAttempts:     3,
		WriteBackoffMax: 50 * time.Millisecond,
		WriteTimeout:    30 * time.Second,
		ReadTimeout:     10 * time.Second,
		ErrorLogger:     errLog, // surface async write errors to our log
	}

	return &Producer{
		writer: writer,
		topic:  topic,
		log:    log.WithService("kafka-producer"),
	}
}

// NewProducerWithWriter creates a producer with a custom writer (for testing)
func NewProducerWithWriter(writer *kafka.Writer, topic string, log *logger.Logger) *Producer {
	return &Producer{
		writer: writer,
		topic:  topic,
		log:    log.WithService("kafka-producer"),
	}
}

// Publish sends a single event to Kafka
// Uses OrgID as partition key for tenant isolation
func (p *Producer) Publish(ctx context.Context, event *models.UsageEvent) error {
	data, err := event.ToJSON()
	if err != nil {
		return err
	}

	msg := kafka.Message{
		Key:   []byte(event.OrgID), // Partition key = OrgID
		Value: data,
		Time:  time.Now(),
		Headers: []kafka.Header{
			{Key: "event_id", Value: []byte(event.EventID)},
			{Key: "event_type", Value: []byte(event.EventType)},
		},
	}

	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		p.log.Errorw("failed to publish event",
			"event_id", event.EventID,
			"org_id", event.OrgID,
			"error", err,
		)
		return err
	}

	p.log.Debugw("event published",
		"event_id", event.EventID,
		"org_id", event.OrgID,
	)

	return nil
}

// PublishBatch sends multiple events to Kafka.
// Uses context.Background() so the write is never cancelled when the HTTP request
// context finishes. With Async: true the call returns as soon as messages are
// placed in the writer's internal buffer — no Kafka ACK wait.
func (p *Producer) PublishBatch(_ context.Context, events []*models.UsageEvent) error {
	messages := make([]kafka.Message, 0, len(events))

	for _, event := range events {
		data, err := event.ToJSON()
		if err != nil {
			p.log.Warnw("failed to serialize event, skipping",
				"event_id", event.EventID,
				"error", err,
			)
			continue
		}

		messages = append(messages, kafka.Message{
			Key:   []byte(event.OrgID),
			Value: data,
			Headers: []kafka.Header{
				{Key: "event_id", Value: []byte(event.EventID)},
				{Key: "event_type", Value: []byte(event.EventType)},
			},
		})
	}

	// Use Background context: the async writer must not cancel mid-flight when the
	// HTTP request context finishes (caller already sent 202 Accepted).
	if err := p.writer.WriteMessages(context.Background(), messages...); err != nil {
		p.log.Errorw("failed to publish batch", "count", len(messages), "error", err)
		return err
	}

	p.log.Debugw("batch published", "count", len(messages))
	return nil
}

// Close closes the producer
func (p *Producer) Close() error {
	return p.writer.Close()
}

// GetPartition returns the partition for a given OrgID
func GetPartition(orgID string, numPartitions int) int {
	h := fnv.New32a()
	h.Write([]byte(orgID))
	return int(h.Sum32()) % numPartitions
}
