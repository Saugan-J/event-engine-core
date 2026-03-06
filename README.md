# Event Engine Core

The core application layer of the Event Engine platform, containing all Go-based microservices.

## Services

### 1. Ingest API
- **Port**: 8080
- **Purpose**: HTTP REST API for event ingestion
- **Endpoints**: `/events`, `/events/batch`, `/health`

### 2. Analytics Worker
- **Purpose**: Consumes raw events from Kafka and processes analytics
- **Topics**: Consumes from `raw-events`, produces to `analytics-events`

### 3. Billing Worker
- **Purpose**: Processes usage events for billing calculations
- **Topics**: Consumes from `usage-events`, produces to `billing-events`

### 4. WebSocket Server
- **Port**: 8081
- **Purpose**: Real-time event streaming to clients

## Architecture

```
┌─────────────┐     ┌──────────────┐     ┌─────────────┐
│ Ingest API  │────▶│    Kafka     │────▶│  Analytics  │
│   :8080     │     │              │     │   Worker    │
└─────────────┘     └──────────────┘     └─────────────┘
                            │
                            ▼
                    ┌──────────────┐
                    │   Billing    │
                    │   Worker     │
                    └──────────────┘
```

## Quick Start

### Prerequisites
- Go 1.22+
- Docker & Docker Compose
- Access to Kafka cluster (see event-engine-kafka repo)
- Access to ClickHouse (see event-engine-clickhouse repo)

### Local Development

1. **Install dependencies**:
```bash
go mod download
```

2. **Run services locally**:
```bash
# Ingest API
go run cmd/ingest-api/main.go

# Analytics Worker
go run cmd/analytics-worker/main.go

# Billing Worker
go run cmd/billing-worker/main.go

# WebSocket Server
go run cmd/websocket-server/main.go
```

3. **Build Docker images**:
```bash
docker build -f deployments/Dockerfile.ingest-api -t event-engine-ingest-api:latest .
docker build -f deployments/Dockerfile.analytics-worker -t event-engine-analytics-worker:latest .
docker build -f deployments/Dockerfile.billing-worker -t event-engine-billing-worker:latest .
docker build -f deployments/Dockerfile.websocket-server -t event-engine-websocket:latest .
```

4. **Run with Docker Compose**:
```bash
cd deployments
docker-compose up -d
```

## Environment Variables

Create a `.env` file based on `.env.example`:

```bash
# Kafka
KAFKA_BROKERS=localhost:9092

# PostgreSQL
POSTGRES_URL=postgres://event_user:event_pass@localhost:5432/event_engine?sslmode=disable

# ClickHouse
CLICKHOUSE_URL=tcp://localhost:9000?database=event_engine

# Redis
REDIS_URL=localhost:6379
```

## Testing

```bash
# Run unit tests
go test ./...

# Run with coverage
go test -cover ./...

# Run integration tests
cd test
./run_integration_tests.ps1
```

## Project Structure

```
event-engine-core/
├── cmd/                    # Entry points for each service
│   ├── ingest-api/
│   ├── analytics-worker/
│   ├── billing-worker/
│   └── websocket-server/
├── internal/               # Private application code
│   ├── api/               # HTTP handlers
│   ├── service/           # Business logic
│   ├── db/                # Database clients
│   ├── kafka/             # Kafka clients
│   └── models/            # Data models
├── pkg/                   # Public libraries
│   ├── config/            # Configuration
│   ├── logger/            # Logging
│   └── metrics/           # Metrics
├── proto/                 # Protocol buffers
├── deployments/           # Docker & K8s configs
├── test/                  # Tests
└── docs/                  # Documentation
```

## Dependencies

This repo depends on:
- **event-engine-kafka**: Message broker infrastructure
- **event-engine-clickhouse**: Analytics database
- **event-engine-flink**: Stream processing

## API Documentation

See [docs/openapi.yaml](docs/openapi.yaml) for full API specification.

## Contributing

1. Create a feature branch
2. Make your changes
3. Run tests: `go test ./...`
4. Submit a pull request

## License

Proprietary - Pente AI
