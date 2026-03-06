# Event Engine - Test Quick Start Guide

## 🚀 Quick Start (5 minutes)

### 1. Prerequisites
- Go 1.22+ installed
- Git clone the repository

### 2. Run Your First Test
```powershell
cd event-engine
go test ./test/unit/models_test.go -v
```

Expected output:
```
=== RUN   TestNewUsageEvent
--- PASS: TestNewUsageEvent (0.00s)
=== RUN   TestUsageEventValidate
--- PASS: TestUsageEventValidate (0.00s)
...
PASS
ok      github.com/pente-ai/event-engine/test/unit
```

### 3. Run All Tests
```powershell
# Windows PowerShell
.\test\run_all_tests.ps1

# Or using Go directly
go test ./test/... -v
```

### 4. Generate Coverage Report
```powershell
.\test\run_coverage.ps1
```

This will:
- Run all tests
- Generate coverage.html
- Open the report in your browser

## 📊 Test Coverage Overview

Current test coverage by package:

| Package | Coverage | Files |
|---------|----------|-------|
| models | ~95% | models_test.go |
| service/analytics | ~90% | service_analytics_test.go |
| service/billing | ~92% | service_billing_test.go |
| kafka | ~85% | kafka_test.go |
| api | ~80% | api_handler_test.go |
| integration | End-to-end | end_to_end_test.go |

## 🎯 What's Being Tested

### Unit Tests
✅ **Models** - Event creation, validation, serialization  
✅ **Analytics Service** - Batching, flushing, concurrency  
✅ **Billing Service** - Idempotency, counters, balance updates  
✅ **Kafka** - Publishing, consuming, partition keys  
✅ **API Handlers** - HTTP endpoints, validation, latency  

### Integration Tests
✅ **End-to-End Flow** - Complete pipeline from ingestion to storage  
✅ **High Throughput** - 1000+ events/sec load testing  
✅ **Idempotency** - Duplicate event handling  
✅ **Multi-Tenant** - Org isolation  
✅ **Concurrency** - Thread safety with 20+ goroutines  

## 🔧 Common Commands

```powershell
# Run specific test
go test ./test/unit/models_test.go -v -run TestNewUsageEvent

# Run with race detector
.\test\run_race_tests.ps1

# Run unit tests only
.\test\run_unit_tests.ps1

# Run integration tests only
.\test\run_integration_tests.ps1

# Run with timeout
go test ./test/... -timeout 30s -v

# Run and see coverage inline
go test ./test/... -cover -v
```

## 📁 Test Structure

```
test/
├── unit/                          # Fast, isolated unit tests
│   ├── models_test.go             # < 1ms per test
│   ├── service_analytics_test.go  # < 10ms per test
│   ├── service_billing_test.go    # < 10ms per test
│   ├── kafka_test.go              # < 5ms per test
│   └── api_handler_test.go        # < 20ms per test
│
├── integration/                   # Complete workflow tests
│   └── end_to_end_test.go         # 100-500ms per test
│
├── mocks/                         # Thread-safe mocks
│   ├── clickhouse.go              # Mock database
│   ├── redis.go                   # Mock cache
│   ├── kafka.go                   # Mock messaging
│   ├── postgres.go                # Mock metadata store
│   └── helpers.go                 # Test utilities
│
└── *.ps1                          # Test runner scripts
```

## 🐛 Debugging Tests

### Test Fails?
1. Run with verbose output: `go test ./test/... -v`
2. Check for race conditions: `.\test\run_race_tests.ps1`
3. Increase timeout if needed: `go test ./test/... -timeout 60s`

### Import Errors?
```powershell
cd event-engine
go mod tidy
go mod download
```

### Mock Not Working?
All mocks support:
- `.Reset()` - Clear all state
- `.SetShouldFail(true)` - Simulate errors
- Inspection methods like `.GetUsageCounter()`

Example:
```go
mockCache := mocks.NewMockRedisCache()
defer mockCache.Reset() // Clean up after test

mockCache.SetShouldFail(true) // Next call will fail
err := mockCache.Ping(ctx)
// err will be non-nil
```

## 📈 Performance Benchmarks

Run benchmarks to measure performance:
```powershell
go test ./test/... -bench=. -benchmem -run=^$
```

Target performance metrics:
- Event ingestion: < 15ms (p99)
- Batch insert: < 100ms for 50k events
- Idempotency check: < 1ms
- Counter update: < 1ms

## 🔍 Test Examples

### Testing a New Feature
```go
func TestMyNewFeature(t *testing.T) {
    // Setup
    mockDB := mocks.NewMockClickHouseDB()
    svc := service.NewMyService(mockDB)
    
    // Execute
    result, err := svc.DoSomething(ctx, input)
    
    // Assert
    if err != nil {
        t.Errorf("DoSomething() error = %v", err)
    }
    if result != expected {
        t.Errorf("got %v, want %v", result, expected)
    }
    
    // Verify side effects
    if mockDB.InsertBatchCallCount() != 1 {
        t.Error("Expected one batch insert")
    }
}
```

### Table-Driven Test
```go
tests := []struct {
    name    string
    input   Input
    want    Output
    wantErr bool
}{
    {"valid input", validInput, expectedOutput, false},
    {"invalid input", invalidInput, nil, true},
}

for _, tt := range tests {
    t.Run(tt.name, func(t *testing.T) {
        got, err := Function(tt.input)
        if (err != nil) != tt.wantErr {
            t.Errorf("error = %v, wantErr %v", err, tt.wantErr)
        }
        if got != tt.want {
            t.Errorf("got %v, want %v", got, tt.want)
        }
    })
}
```

## 🎓 Next Steps

1. **Read** [test/README.md](README.md) for detailed documentation
2. **Explore** existing test files to understand patterns
3. **Write** tests for any new features you add
4. **Run** tests before committing: `.\test\run_all_tests.ps1`
5. **Check** coverage: `.\test\run_coverage.ps1`

## 💡 Pro Tips

- Use `-count=1` to disable test caching: `go test -count=1 ./test/...`
- Use `-short` flag to skip long-running tests: `go test -short ./test/...`
- Run specific test: `go test -run TestSpecificName ./test/...`
- Parallel tests: `go test -parallel 4 ./test/...`
- JSON output: `go test -json ./test/... > results.json`

## 📞 Need Help?

- Check [test/README.md](README.md) for comprehensive guide
- Review existing test files for examples
- Run `go test -help` for all options

Happy Testing! 🧪
