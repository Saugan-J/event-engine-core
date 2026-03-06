package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"syscall"
	"time"

	"github.com/gorilla/mux"
	"github.com/joho/godotenv"

	"github.com/pente-ai/event-engine/internal/api"
	"github.com/pente-ai/event-engine/internal/cache"
	"github.com/pente-ai/event-engine/internal/db"
	"github.com/pente-ai/event-engine/internal/kafka"
	"github.com/pente-ai/event-engine/pkg/config"
	"github.com/pente-ai/event-engine/pkg/logger"
)

func main() {
	// Load .env file (optional, won't fail if not present)
	_ = godotenv.Load()

	// Apply GOMAXPROCS from environment if set; otherwise use all available cores.
	// In Docker, set GOMAXPROCS to match the container CPU limit.
	if mp := os.Getenv("GOMAXPROCS"); mp != "" {
		if n, err := strconv.Atoi(mp); err == nil && n > 0 {
			runtime.GOMAXPROCS(n)
		}
	}

	// Load configuration
	cfg := config.Load()

	// Initialize logger
	log := logger.New(cfg.LogLevel).WithService("ingest-api")
	log.Info("starting ingest api service")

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

	// Initialize Kafka producer
	producer := kafka.NewProducer(cfg.KafkaBrokers, cfg.KafkaTopic, log)
	defer producer.Close()
	log.Infow("kafka producer initialized", "brokers", cfg.KafkaBrokers, "topic", cfg.KafkaTopic)

	// Initialize ClickHouse database
	clickhouseDB, err := db.NewClickHouseDB(cfg.ClickHouseAddr, cfg.ClickHouseDatabase, log)
	if err != nil {
		log.Fatalw("failed to connect to clickhouse", "error", err)
	}
	defer clickhouseDB.Close()
	log.Info("connected to clickhouse")

	// Initialize PostgreSQL database
	postgresDB, err := db.NewPostgresDB(cfg.PostgresDSN, log)
	if err != nil {
		log.Fatalw("failed to connect to postgres", "error", err)
	}
	defer postgresDB.DB().Close()
	log.Info("connected to postgres")

	// Initialize API handler
	handler := api.NewHandler(producer, redisCache, clickhouseDB, postgresDB, log)

	// Setup router with middleware
	router := mux.NewRouter()

	// Apply middleware (order matters: outer -> inner)
	router.Use(api.RecoveryMiddleware(log))
	router.Use(api.LoggingMiddleware(log))
	router.Use(api.CORSMiddleware)

	// Rate limiter disabled on hot path — was a global mutex serialize point.
	// Re-enable with per-key sharded limiter if abuse protection is needed.
	// rateLimiter := api.NewRateLimiter(1_000_000, time.Minute)
	// router.Use(api.RateLimitMiddleware(rateLimiter, log))

	// Auth middleware (skip for now in dev mode)
	// router.Use(api.AuthMiddleware(redisCache, log))

	// Register routes
	handler.RegisterRoutes(router)

	// Redirect /v1/events/docs to /v1/events/docs/ so index.html is served
	router.HandleFunc("/v1/events/docs", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/v1/events/docs/", http.StatusMovedPermanently)
	})

	// Serve docs (Swagger UI + OpenAPI spec) from ./docs/ with CORS
	docsHandler := http.StripPrefix("/v1/events/docs/", http.FileServer(http.Dir("docs/")))
	router.PathPrefix("/v1/events/docs/").Handler(api.CORSMiddleware(docsHandler))

	// Create HTTP server
	server := &http.Server{
		Addr:           ":" + cfg.IngestPort,
		Handler:        router,
		ReadTimeout:    30 * time.Second, // large batches need time to arrive under backpressure
		WriteTimeout:   30 * time.Second,
		IdleTimeout:    120 * time.Second, // keep connections alive longer; reduces TCP handshakes
		MaxHeaderBytes: 1 << 16,           // 64KB header limit
	}

	// Start server in goroutine
	go func() {
		log.Infow("ingest api listening", "port", cfg.IngestPort)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalw("server error", "error", err)
		}
	}()

	// Wait for shutdown signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigChan
	log.Infow("received shutdown signal", "signal", sig)

	// Graceful shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Errorw("server shutdown error", "error", err)
	}

	log.Info("ingest api shutdown complete")
}
