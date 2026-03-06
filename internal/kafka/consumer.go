package kafka

import (
	"context"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/pkg/logger"
)

// Consumer wraps kafka-go reader for consuming events
type Consumer struct {
	reader  *kafka.Reader
	log     *logger.Logger
	groupID string
}

// MessageHandler is the function type for processing messages
type MessageHandler func(ctx context.Context, event *models.UsageEvent) error

// NewConsumer creates a new Kafka consumer
func NewConsumer(brokers []string, topic, groupID string, log *logger.Logger) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       1e3,             // 1KB min batch
		MaxBytes:       10e6,            // 10MB max batch
		MaxWait:        100 * time.Millisecond,
		CommitInterval: time.Second,     // Auto-commit every second
		StartOffset:    kafka.LastOffset, // Start from latest
	})

	return &Consumer{
		reader:  reader,
		log:     log.WithService("kafka-consumer"),
		groupID: groupID,
	}
}

// NewConsumerWithReader creates a consumer with a custom reader (for testing)
func NewConsumerWithReader(reader *kafka.Reader, groupID string, log *logger.Logger) *Consumer {
	return &Consumer{
		reader:  reader,
		log:     log.WithService("kafka-consumer"),
		groupID: groupID,
	}
}

// Consume starts consuming messages and calls the handler for each
func (c *Consumer) Consume(ctx context.Context, handler MessageHandler) error {
	c.log.Infow("starting consumer", "group_id", c.groupID)

	for {
		select {
		case <-ctx.Done():
			c.log.Info("consumer context cancelled, shutting down")
			return ctx.Err()
		default:
			msg, err := c.reader.FetchMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				c.log.Errorw("error fetching message", "error", err)
				continue
			}

			// Deserialize event
			event, err := models.FromJSON(msg.Value)
			if err != nil {
				c.log.Errorw("failed to deserialize event",
					"error", err,
					"partition", msg.Partition,
					"offset", msg.Offset,
				)
				// Commit anyway to skip bad message
				if err := c.reader.CommitMessages(ctx, msg); err != nil {
					c.log.Errorw("failed to commit message", "error", err)
				}
				continue
			}

			// Process event
			if err := handler(ctx, event); err != nil {
				c.log.Errorw("failed to process event",
					"event_id", event.EventID,
					"org_id", event.OrgID,
					"error", err,
				)
				// Don't commit on error - will retry
				continue
			}

			// Commit after successful processing
			if err := c.reader.CommitMessages(ctx, msg); err != nil {
				c.log.Errorw("failed to commit message",
					"event_id", event.EventID,
					"error", err,
				)
			}

			c.log.Debugw("event processed",
				"event_id", event.EventID,
				"partition", msg.Partition,
				"offset", msg.Offset,
			)
		}
	}
}

// ConsumeBatch reads a batch of messages for bulk processing
func (c *Consumer) ConsumeBatch(ctx context.Context, batchSize int, timeout time.Duration) ([]*models.UsageEvent, error) {
	events := make([]*models.UsageEvent, 0, batchSize)
	messages := make([]kafka.Message, 0, batchSize)

	deadline := time.Now().Add(timeout)

	for len(events) < batchSize && time.Now().Before(deadline) {
		// Set read deadline
		readCtx, cancel := context.WithDeadline(ctx, deadline)
		msg, err := c.reader.FetchMessage(readCtx)
		cancel()

		if err != nil {
			if ctx.Err() != nil {
				break
			}
			// Timeout reached, return what we have
			break
		}

		event, err := models.FromJSON(msg.Value)
		if err != nil {
			c.log.Warnw("skipping malformed event", "error", err)
			continue
		}

		events = append(events, event)
		messages = append(messages, msg)
	}

	// Commit all messages in batch
	if len(messages) > 0 {
		if err := c.reader.CommitMessages(ctx, messages...); err != nil {
			c.log.Errorw("failed to commit batch", "error", err)
		}
	}

	return events, nil
}

// Close closes the consumer
func (c *Consumer) Close() error {
	return c.reader.Close()
}

// Stats returns consumer statistics
func (c *Consumer) Stats() kafka.ReaderStats {
	return c.reader.Stats()
}
