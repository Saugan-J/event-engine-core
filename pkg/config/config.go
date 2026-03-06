package config

import (
	"os"
	"strconv"
	"time"
)

// Config holds all configuration for the event engine
type Config struct {
	// Kafka settings
	KafkaBrokers    []string
	KafkaTopic      string
	KafkaPartitions int
	KafkaGroupID    string

	// Redis settings
	RedisAddr     string
	RedisPassword string
	RedisDB       int

	// PostgreSQL settings
	PostgresDSN string

	// ClickHouse settings
	ClickHouseAddr     string
	ClickHouseDatabase string

	// Server settings
	IngestPort string
	WSPort     string

	// Batching settings (Cold Path)
	BatchSize    int
	BatchTimeout time.Duration

	// Idempotency TTL
	IdempotencyTTL time.Duration

	// Log level
	LogLevel string
}

// Load loads configuration from environment variables
func Load() *Config {
	return &Config{
		// Kafka
		KafkaBrokers:    getEnvSlice("KAFKA_BROKERS", []string{"localhost:9092"}),
		KafkaTopic:      getEnv("KAFKA_TOPIC", "usage-events"),
		KafkaPartitions: getEnvInt("KAFKA_PARTITIONS", 32),
		KafkaGroupID:    getEnv("KAFKA_GROUP_ID", "event-engine"),

		// Redis
		RedisAddr:     getEnv("REDIS_ADDR", "localhost:6379"),
		RedisPassword: getEnv("REDIS_PASSWORD", ""),
		RedisDB:       getEnvInt("REDIS_DB", 0),

		// PostgreSQL
		PostgresDSN: getEnv("POSTGRES_DSN", "postgres://event_user:event_password@localhost:5432/event_engine?sslmode=disable&binary_parameters=no"),

		// ClickHouse
		ClickHouseAddr:     getEnv("CLICKHOUSE_ADDR", "localhost:9000"),
		ClickHouseDatabase: getEnv("CLICKHOUSE_DATABASE", "events"),

		// Server
		IngestPort: getEnv("INGEST_PORT", "8080"),
		WSPort:     getEnv("WS_PORT", "8081"),

		// Batching (50k events as per plan)
		BatchSize:    getEnvInt("BATCH_SIZE", 50000),
		BatchTimeout: getEnvDuration("BATCH_TIMEOUT", 10*time.Second),

		// Idempotency (24 hour TTL)
		IdempotencyTTL: getEnvDuration("IDEMPOTENCY_TTL", 24*time.Hour),

		// Logging
		LogLevel: getEnv("LOG_LEVEL", "info"),
	}
}

func getEnv(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}

func getEnvInt(key string, defaultVal int) int {
	if val := os.Getenv(key); val != "" {
		if i, err := strconv.Atoi(val); err == nil {
			return i
		}
	}
	return defaultVal
}

func getEnvDuration(key string, defaultVal time.Duration) time.Duration {
	if val := os.Getenv(key); val != "" {
		if d, err := time.ParseDuration(val); err == nil {
			return d
		}
	}
	return defaultVal
}

func getEnvSlice(key string, defaultVal []string) []string {
	if val := os.Getenv(key); val != "" {
		// Simple comma-separated parsing
		var result []string
		start := 0
		for i := 0; i <= len(val); i++ {
			if i == len(val) || val[i] == ',' {
				if i > start {
					result = append(result, val[start:i])
				}
				start = i + 1
			}
		}
		if len(result) > 0 {
			return result
		}
	}
	return defaultVal
}
