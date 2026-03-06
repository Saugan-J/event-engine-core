# Event Engine Test Suite

This directory contains comprehensive tests for the Event Engine codebase.

## Test Structure

```
test/
├── unit/                   # Unit tests for individual components
│   ├── models_test.go      # Tests for data models and serialization
│   ├── service_analytics_test.go  # Tests for analytics service (cold path)
│   ├── service_billing_test.go    # Tests for billing service (hot path)
│   ├── kafka_test.go       # Tests for Kafka producer/consumer
│   └── api_handler_test.go # Tests for HTTP handlers
├── integration/            # Integration tests for complete flows
│   └── end_to_end_test.go  # End-to-end system tests
└── mocks/                  # Mock implementations for testing
    ├── clickhouse.go       # Mock ClickHouse database
    ├── redis.go            # Mock Redis cache
    ├── kafka.go            # Mock Kafka producer/consumer
    └── postgres.go         # Mock Postgres database
```

## Running Tests

### Run All Tests
```powershell
cd event-engine
go test ./test/... -v
```

### Run Unit Tests Only
```powershell
go test ./test/unit/... -v
```

### Run Integration Tests Only
```powershell
go test ./test/integration/... -v
```

### Run Specific Test File
```powershell
go test ./test/unit/models_test.go -v
```

### Run with Coverage
```powershell
go test ./test/... -cover -coverprofile=coverage.out
go tool cover -html=coverage.out
```

### Run with Race Detector
```powershell
go test ./test/... -race -v
```

### Run Benchmarks
```powershell
go test ./test/... -bench=. -benchmem
```

## Test Categories

### Unit Tests

#### Models Tests (`models_test.go`)
- Event creation and validation
- JSON serialization/deserialization
- Field validation
- Round-trip conversion

#### Service Tests
- **Analytics Service** (`service_analytics_test.go`)
  - Event batching behavior
  - Time-based flush
  - Size-based flush
  - Concurrent event processing
  
- **Billing Service** (`service_billing_test.go`)
  - Idempotency checks
  - Usage counter updates
  - Balance calculations
  - User-level tracking
  - Balance update notifications

#### Kafka Tests (`kafka_test.go`)
- Event publishing
- Batch publishing
- Partition key handling
- Message headers
- Consumer processing
- Error handling

#### API Handler Tests (`api_handler_test.go`)
- Health check endpoints
- Event ingestion (single & batch)
- Request validation
- Error responses
- Latency requirements (<15ms target)

### Integration Tests

#### End-to-End Tests (`end_to_end_test.go`)
- **Complete Event Flow**: Tests entire pipeline from ingestion to storage
- **High Throughput**: Validates system under 1000+ events/sec load
- **Idempotency**: Ensures duplicate events are properly handled
- **Multi-Tenant Isolation**: Verifies org-level data separation
- **Batching Behavior**: Tests analytics batching logic
- **Concurrent Processing**: Validates thread safety with multiple goroutines

## Mock Implementations

All mocks are fully thread-safe and support:
- Configurable failure simulation
- Call count tracking
- State inspection for assertions
- Reset functionality for test isolation

### MockClickHouseDB
- Simulates batch insert operations
- Tracks all inserted events
- Provides query results

### MockRedisCache
- Simulates idempotency checks (SETNX)
- Tracks usage counters (INCRBYFLOAT)
- Captures published balance updates
- Supports user-level counters

### MockKafkaProducer/Consumer
- Simulates message publishing
- Tracks published events
- Supports batch operations
- Message header tracking

### MockPostgresDB
- Simulates metadata queries
- Tracks query execution
- Supports custom data responses

## Writing New Tests

### Unit Test Template
```go
func TestFeatureName(t *testing.T) {
    // Setup
    mockDep := mocks.NewMockDependency()
    svc := service.NewService(mockDep)
    
    // Execute
    result, err := svc.Operation(ctx, input)
    
    // Assert
    if err != nil {
        t.Errorf("Operation() failed: %v", err)
    }
    if result != expected {
        t.Errorf("Result = %v, want %v", result, expected)
    }
}
```

### Integration Test Template
```go
func TestIntegrationScenario(t *testing.T) {
    // Setup all components
    mockProducer := mocks.NewMockKafkaProducer()
    mockCache := mocks.NewMockRedisCache()
    mockDB := mocks.NewMockClickHouseDB()
    
    billingSvc := service.NewBillingService(mockCache, mockDB, log)
    analyticsSvc := service.NewAnalyticsService(mockDB, 100, 1*time.Second, log)
    
    // Execute multi-component flow
    event := createTestEvent()
    mockProducer.Publish(ctx, event)
    billingSvc.ProcessEvent(ctx, event)
    analyticsSvc.AddEvent(ctx, event)
    
    // Verify end-to-end behavior
    verifyHotPathUpdates(t, mockCache)
    verifyColdPathStorage(t, mockDB)
}
```

## Test Data Helpers

Common test event creation:
```go
event := models.NewUsageEvent(
    "org-test-123",
    "user-test-456",
    "llm_completion",
    "gpt-4",
    "api",
    100,  // input tokens
    200,  // output tokens
)
event.CustomerID = "cust-test-789"
```

## Performance Targets

Tests verify the following performance requirements:
- **Ingestion Latency**: < 15ms (p99)
- **Batch Size**: 50,000 events
- **Throughput**: > 100,000 events/sec
- **Idempotency Check**: < 1ms (Redis SETNX)
- **Counter Update**: < 1ms (Redis INCRBYFLOAT)

## CI/CD Integration

### GitHub Actions Example
```yaml
- name: Run Tests
  run: |
    cd event-engine
    go test ./test/... -v -race -coverprofile=coverage.out
    go tool cover -func=coverage.out
```

### Coverage Thresholds
- Aim for > 80% code coverage
- Critical paths (billing, idempotency) should have > 95% coverage

## Troubleshooting

### Common Issues

1. **Import Errors**: Ensure you're in the event-engine directory
   ```powershell
   cd event-engine
   go mod tidy
   ```

2. **Mock Interface Mismatch**: Update mocks if interfaces change
   ```powershell
   # Review interface definitions and update mocks accordingly
   ```

3. **Race Conditions**: Run with race detector
   ```powershell
   go test ./test/... -race
   ```

4. **Test Timeouts**: Increase timeout for integration tests
   ```go
   ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
   ```

## Best Practices

1. **Test Isolation**: Each test should be independent
   - Use mock.Reset() between tests if needed
   - Don't rely on test execution order

2. **Table-Driven Tests**: Use for multiple test cases
   ```go
   tests := []struct {
       name    string
       input   Input
       wantErr bool
   }{
       // test cases
   }
   for _, tt := range tests {
       t.Run(tt.name, func(t *testing.T) {
           // test logic
       })
   }
   ```

3. **Clear Assertions**: Make failures easy to debug
   ```go
   if got != want {
       t.Errorf("Function() = %v, want %v", got, want)
   }
   ```

4. **Context Usage**: Always pass context and respect cancellation
   ```go
   ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
   defer cancel()
   ```

## Contributing

When adding new features:
1. Write unit tests for individual components
2. Add integration tests for multi-component flows
3. Update mocks if interfaces change
4. Run full test suite before committing
5. Maintain > 80% code coverage

## Performance Testing

For load testing beyond unit/integration tests, see:
- `../scripts/load-test.sh` - Kafka/HTTP load testing
- `../test_full_pipeline.py` - End-to-end performance validation
- `../ingest_100k_optimized.py` - High-throughput ingestion testing
