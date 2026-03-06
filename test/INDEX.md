# Event Engine Test Suite - Complete Index

## 📋 Quick Navigation

- **Getting Started**: [QUICKSTART.md](QUICKSTART.md)
- **Full Documentation**: [README.md](README.md)
- **Implementation Summary**: [TEST_SUITE_SUMMARY.md](TEST_SUITE_SUMMARY.md)
- **Verification**: Run `.\verify_setup.ps1`

## 📁 File Structure

### Unit Tests (test/unit/)
| File | Purpose | Test Count | Coverage |
|------|---------|------------|----------|
| [models_test.go](unit/models_test.go) | UsageEvent model testing | 6 | ~95% |
| [service_analytics_test.go](unit/service_analytics_test.go) | Analytics service (cold path) | 6 | ~90% |
| [service_billing_test.go](unit/service_billing_test.go) | Billing service (hot path) | 6 | ~92% |
| [kafka_test.go](unit/kafka_test.go) | Kafka producer/consumer | 7 | ~85% |
| [api_handler_test.go](unit/api_handler_test.go) | HTTP API handlers | 8 | ~80% |

### Integration Tests (test/integration/)
| File | Purpose | Test Count |
|------|---------|------------|
| [end_to_end_test.go](integration/end_to_end_test.go) | Complete workflow tests | 6 |

### Mock Implementations (test/mocks/)
| File | Purpose | Lines |
|------|---------|-------|
| [clickhouse.go](mocks/clickhouse.go) | Mock ClickHouse database | ~200 |
| [redis.go](mocks/redis.go) | Mock Redis cache | ~250 |
| [kafka.go](mocks/kafka.go) | Mock Kafka components | ~270 |
| [postgres.go](mocks/postgres.go) | Mock Postgres database | ~130 |
| [helpers.go](mocks/helpers.go) | Test utilities | ~80 |

### Test Scripts
| Script | Purpose |
|--------|---------|
| [run_all_tests.ps1](run_all_tests.ps1) | Run all tests with summary |
| [run_unit_tests.ps1](run_unit_tests.ps1) | Run unit tests only |
| [run_integration_tests.ps1](run_integration_tests.ps1) | Run integration tests only |
| [run_coverage.ps1](run_coverage.ps1) | Generate HTML coverage report |
| [run_race_tests.ps1](run_race_tests.ps1) | Run with race detector |
| [verify_setup.ps1](verify_setup.ps1) | Verify test suite setup |

### Documentation
| File | Purpose |
|------|---------|
| [README.md](README.md) | Comprehensive test documentation |
| [QUICKSTART.md](QUICKSTART.md) | 5-minute quick start guide |
| [TEST_SUITE_SUMMARY.md](TEST_SUITE_SUMMARY.md) | Complete implementation summary |
| [INDEX.md](INDEX.md) | This file - navigation index |

## 🚀 Quick Commands

### First Time Setup
```powershell
# Verify everything is set up correctly
.\test\verify_setup.ps1

# Run a quick test
cd event-engine
go test ./test/unit/models_test.go -v
```

### Daily Development
```powershell
# Run all tests before committing
.\test\run_all_tests.ps1

# Run specific test file
go test ./test/unit/service_billing_test.go -v

# Check coverage
.\test\run_coverage.ps1
```

### Debugging
```powershell
# Run with race detector
.\test\run_race_tests.ps1

# Run specific test with verbose output
go test ./test/unit/... -v -run TestBillingServiceIdempotency

# Run with increased timeout
go test ./test/integration/... -v -timeout 60s
```

## 📊 Test Statistics

- **Total Test Files**: 11
- **Total Test Cases**: 40+
- **Total Lines of Test Code**: ~2,500+
- **Mock Files**: 5
- **Test Scripts**: 6
- **Documentation Files**: 4
- **Estimated Coverage**: 80-90%

## 🎯 What's Tested

### ✅ Core Functionality
- Event creation and validation
- JSON serialization/deserialization
- Kafka message publishing and consuming
- Redis idempotency checks
- Redis usage counter updates
- ClickHouse batch inserts
- HTTP API endpoints

### ✅ Data Flow
- Complete ingestion pipeline
- Hot path (billing + real-time counters)
- Cold path (analytics + batch storage)
- Balance update notifications
- Multi-tenant isolation

### ✅ Performance
- Ingestion latency (<15ms target)
- Batch processing (50k events)
- High throughput (1000+ events/sec)
- Concurrent processing (thread safety)

### ✅ Reliability
- Idempotency (duplicate detection)
- Error handling
- Race condition detection
- Failure scenarios

## 📖 Learning Path

### Beginner
1. Read [QUICKSTART.md](QUICKSTART.md)
2. Run `.\test\verify_setup.ps1`
3. Run `.\test\run_unit_tests.ps1`
4. Examine `test/unit/models_test.go`

### Intermediate
1. Read [README.md](README.md)
2. Study mock implementations in `test/mocks/`
3. Run `.\test\run_coverage.ps1`
4. Add a new test case to existing file

### Advanced
1. Read [TEST_SUITE_SUMMARY.md](TEST_SUITE_SUMMARY.md)
2. Study integration tests in `test/integration/`
3. Run `.\test\run_race_tests.ps1`
4. Write integration test for new feature

## 🔧 Common Tasks

### Add New Test
1. Choose appropriate directory (unit/ or integration/)
2. Create or open test file
3. Follow table-driven test pattern
4. Use existing mocks or create new ones
5. Run test: `go test ./test/... -v -run YourTestName`

### Update Mock
1. Locate mock in `test/mocks/`
2. Add new method matching interface
3. Update `Reset()` if needed
4. Add test helper methods
5. Run all tests to verify

### Debug Test Failure
1. Run with verbose: `go test ./test/... -v`
2. Check for race conditions: `.\test\run_race_tests.ps1`
3. Use mock inspection methods
4. Add more assertions
5. Check context cancellation

## 🎓 Test Patterns Used

### Table-Driven Tests
Used in: `models_test.go`, `api_handler_test.go`
```go
tests := []struct {
    name    string
    input   Input
    want    Output
    wantErr bool
}{
    // test cases
}
```

### Mock-Based Testing
Used in: All unit tests
```go
mockDB := mocks.NewMockClickHouseDB()
svc := service.NewService(mockDB)
// test svc
// inspect mockDB
```

### Integration Testing
Used in: `end_to_end_test.go`
```go
// Setup all components
// Execute complete flow
// Verify end-to-end behavior
```

### Concurrent Testing
Used in: `service_analytics_test.go`, `end_to_end_test.go`
```go
for i := 0; i < numGoroutines; i++ {
    go func() {
        // concurrent operations
    }()
}
```

## 📞 Support

### Test Not Working?
1. Run `.\test\verify_setup.ps1`
2. Check [README.md](README.md) troubleshooting section
3. Ensure Go 1.22+ is installed
4. Run `go mod tidy`

### Need to Add Feature?
1. Write test first (TDD)
2. Run test to see it fail
3. Implement feature
4. Run test to see it pass
5. Run `.\test\run_coverage.ps1`

### Performance Issues?
1. Run with benchmarks: `go test -bench=. -benchmem`
2. Check for n+1 queries
3. Verify batch sizes
4. Profile with pprof if needed

## 🎉 Success Criteria

Your test suite is working correctly when:
- ✅ `.\test\verify_setup.ps1` passes
- ✅ `.\test\run_all_tests.ps1` passes
- ✅ `.\test\run_race_tests.ps1` shows no races
- ✅ Coverage > 80% (`.\test\run_coverage.ps1`)
- ✅ All tests run in < 1 second (unit) or < 5 seconds (all)

## 🔄 Continuous Integration

### Recommended CI Commands
```yaml
- go mod tidy
- go test ./test/... -v -race -coverprofile=coverage.out
- go tool cover -func=coverage.out
- go tool cover -html=coverage.out -o coverage.html
```

### Coverage Gates
- Overall: > 80%
- Critical paths (billing, idempotency): > 95%
- New code: > 90%

---

**Last Updated**: 2026-01-22  
**Test Suite Version**: 1.0.0  
**Total Files**: 22  
**Maintained By**: Event Engine Team
