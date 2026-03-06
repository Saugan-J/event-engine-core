package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/joho/godotenv"

	"github.com/pente-ai/event-engine/internal/cache"
	"github.com/pente-ai/event-engine/internal/db"
	"github.com/pente-ai/event-engine/internal/kafka"
	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/internal/service"
	"github.com/pente-ai/event-engine/pkg/config"
	"github.com/pente-ai/event-engine/pkg/logger"
)

// Billing Worker - Hot Path (Layer 3)
// Responsibilities:
// 1. Consume events from Kafka
// 2. Check idempotency via Redis SETNX
// 3. Update real-time counters via INCRBYFLOAT
// 4. Publish balance updates via Redis Pub/Sub

func main() {
	// Load .env file (optional, won't fail if not present)
	_ = godotenv.Load()

	// Load configuration
	cfg := config.Load()

	// Initialize logger
	log := logger.New(cfg.LogLevel).WithService("billing-worker")
	log.Info("starting billing worker (hot path)")

	// Initialize Redis cache
	redisCache, err := cache.NewRedisCache(
		cfg.RedisAddr,
		cfg.RedisPassword,
		cfg.RedisDB,
		cfg.IdempotencyTTL,
		log,
	)
	if err != nil {
		log.Fatalw("failed to connect to redis", "error", err)
	}
	defer redisCache.Close()
	log.Info("connected to redis")

	// Initialize PostgreSQL (for billing snapshots)
	postgres, err := db.NewPostgresDB(cfg.PostgresDSN, log)
	if err != nil {
		log.Fatalw("failed to connect to postgres", "error", err)
	}
	defer postgres.Close()
	log.Info("connected to postgres")

	// Initialize Kafka consumer
	consumer := kafka.NewConsumer(
		cfg.KafkaBrokers,
		cfg.KafkaTopic,
		cfg.KafkaGroupID+"-billing",
		log,
	)
	defer consumer.Close()
	log.Infow("kafka consumer initialized",
		"brokers", cfg.KafkaBrokers,
		"topic", cfg.KafkaTopic,
		"group_id", cfg.KafkaGroupID+"-billing",
	)

	// Initialize billing service
	billingSvc := service.NewBillingService(redisCache, postgres, log)

	// Create context for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Event handler for Kafka messages
	handler := func(ctx context.Context, event *models.UsageEvent) error {
		return billingSvc.ProcessEvent(ctx, event)
	}

	// Start consuming in goroutine
	go func() {
		log.Info("starting kafka consumer")
		if err := consumer.Consume(ctx, handler); err != nil {
			if ctx.Err() == nil {
				log.Errorw("consumer error", "error", err)
			}
		}
	}()

	log.Info("billing worker running - processing events through hot path")

	// Wait for shutdown signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigChan
	log.Infow("received shutdown signal", "signal", sig)

	// Cancel context to stop consumer
	cancel()

	log.Info("billing worker shutdown complete")
}
