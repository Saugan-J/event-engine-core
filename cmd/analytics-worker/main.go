package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"

	"github.com/pente-ai/event-engine/internal/db"
	"github.com/pente-ai/event-engine/internal/kafka"
	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/internal/service"
	"github.com/pente-ai/event-engine/pkg/config"
	"github.com/pente-ai/event-engine/pkg/logger"
)

// Analytics Worker - Cold Path (Layer 4)
// Responsibilities:
// 1. Consume events from Kafka
// 2. Batch events in memory (50k batch size per plan)
// 3. Flush batches to ClickHouse (SummingMergeTree)
// 4. Time-based flush for partial batches

func main() {
	// Load .env file (optional, won't fail if not present)
	_ = godotenv.Load()

	// Load configuration
	cfg := config.Load()

	// Initialize logger
	log := logger.New(cfg.LogLevel).WithService("analytics-worker")
	log.Info("starting analytics worker (cold path)")

	// Initialize ClickHouse
	clickhouse, err := db.NewClickHouseDB(cfg.ClickHouseAddr, cfg.ClickHouseDatabase, log)
	if err != nil {
		log.Fatalw("failed to connect to clickhouse", "error", err)
	}
	defer clickhouse.Close()
	log.Infow("connected to clickhouse", "addr", cfg.ClickHouseAddr, "database", cfg.ClickHouseDatabase)

	// Initialize Kafka consumer (different consumer group than billing worker)
	consumer := kafka.NewConsumer(
		cfg.KafkaBrokers,
		cfg.KafkaTopic,
		cfg.KafkaGroupID+"-analytics",
		log,
	)
	defer consumer.Close()
	log.Infow("kafka consumer initialized",
		"brokers", cfg.KafkaBrokers,
		"topic", cfg.KafkaTopic,
		"group_id", cfg.KafkaGroupID+"-analytics",
	)

	// Initialize analytics service
	analyticsSvc := service.NewAnalyticsService(
		clickhouse,
		cfg.BatchSize,      // 50000 events per batch
		cfg.BatchTimeout,   // 10s flush timeout
		log,
	)

	// Create context for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start background batch flusher
	analyticsSvc.Start(ctx)
	log.Infow("batch flusher started", "batch_size", cfg.BatchSize, "timeout", cfg.BatchTimeout)

	// Start batch consumer
	go func() {
		log.Info("starting batch consumer")
		consumeBatches(ctx, consumer, analyticsSvc, cfg, log)
	}()

	log.Info("analytics worker running - batching events for clickhouse")

	// Wait for shutdown signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigChan
	log.Infow("received shutdown signal", "signal", sig)

	// Cancel context to stop consumer
	cancel()

	// Give time for final flush
	time.Sleep(2 * time.Second)

	log.Info("analytics worker shutdown complete")
}

// consumeBatches reads batches of events from Kafka and adds them to the analytics service
func consumeBatches(ctx context.Context, consumer *kafka.Consumer, svc *service.AnalyticsService, cfg *config.Config, log *logger.Logger) {
	// Read in larger batches from Kafka for faster processing
	kafkaBatchSize := 10000
	readTimeout := 2 * time.Second

	for {
		select {
		case <-ctx.Done():
			return
		default:
			// Read batch from Kafka
			events, err := consumer.ConsumeBatch(ctx, kafkaBatchSize, readTimeout)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Errorw("batch consume error", "error", err)
				continue
			}

			if len(events) == 0 {
				continue
			}

			// Add events to analytics batch
			if err := svc.AddEvents(ctx, events); err != nil {
				log.Errorw("failed to add events to batch", "count", len(events), "error", err)
			} else {
				log.Debugw("events added to batch", "count", len(events))
			}

			// Log batch stats periodically
			currentSize, timeSinceFlush := svc.GetBatchStats()
			if currentSize > 0 && currentSize%10000 == 0 {
				log.Infow("batch progress",
					"current_size", currentSize,
					"target_size", cfg.BatchSize,
					"time_since_flush", timeSinceFlush,
				)
			}
		}
	}
}

// Alternative: Single-event consumption mode
func consumeEvents(ctx context.Context, consumer *kafka.Consumer, svc *service.AnalyticsService, log *logger.Logger) {
	handler := func(ctx context.Context, event *models.UsageEvent) error {
		return svc.AddEvent(ctx, event)
	}

	if err := consumer.Consume(ctx, handler); err != nil {
		if ctx.Err() == nil {
			log.Errorw("consumer error", "error", err)
		}
	}
}
