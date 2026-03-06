package service

import (
	"context"
	"testing"
	"time"

	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/pkg/logger"
	"github.com/pente-ai/event-engine/test/mocks"
)

func TestAnalyticsServiceAddEvent(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	log := logger.New("info")

	svc := NewAnalyticsService(mockDB, 10, 5*time.Second, log)
	ctx := context.Background()

	event := models.NewUsageEvent("org-123", "user-456", "llm_completion", "gpt-4", "api", 100, 200)
	event.CustomerID = "cust-789"

	err := svc.AddEvent(ctx, event)
	if err != nil {
		t.Fatalf("AddEvent() failed: %v", err)
	}
}

func TestAnalyticsServiceBatchFlush(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	log := logger.New("info")

	batchSize := 5
	svc := NewAnalyticsService(mockDB, batchSize, 10*time.Second, log)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start the background flusher
	svc.Start(ctx)

	for i := 0; i < batchSize; i++ {
		event := models.NewUsageEvent("org-123", "user-456", "llm_completion", "gpt-4", "api", 100, 200)
		event.CustomerID = "cust-789"
		svc.AddEvent(ctx, event)
	}

	time.Sleep(500 * time.Millisecond)

	if mockDB.InsertBatchCallCount() != 1 {
		t.Errorf("Expected 1 batch flush, got %d", mockDB.InsertBatchCallCount())
	}
}

func TestAnalyticsServiceManualFlush(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	log := logger.New("info")

	svc := NewAnalyticsService(mockDB, 100, 10*time.Second, log)
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		event := models.NewUsageEvent("org-123", "user-456", "llm_completion", "gpt-4", "api", 100, 200)
		event.CustomerID = "cust-789"
		svc.AddEvent(ctx, event)
	}

	err := svc.Flush(ctx)
	if err != nil {
		t.Fatalf("Flush() failed: %v", err)
	}

	if mockDB.InsertBatchCallCount() != 1 {
		t.Errorf("Expected 1 batch flush, got %d", mockDB.InsertBatchCallCount())
	}
}

func TestAnalyticsServiceGetBatchStats(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	log := logger.New("info")

	svc := NewAnalyticsService(mockDB, 100, 10*time.Second, log)
	ctx := context.Background()

	// Add some events
	for i := 0; i < 3; i++ {
		event := models.NewUsageEvent("org-123", "user-456", "llm_completion", "gpt-4", "api", 100, 200)
		event.CustomerID = "cust-789"
		svc.AddEvent(ctx, event)
	}

	currentSize, timeSinceFlush := svc.GetBatchStats()
	if currentSize != 3 {
		t.Errorf("Expected batch size 3, got %d", currentSize)
	}
	if timeSinceFlush < 0 {
		t.Error("Expected positive time since flush")
	}
}

func TestAnalyticsServiceGetDailyUsage(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	log := logger.New("info")

	svc := NewAnalyticsService(mockDB, 100, 10*time.Second, log)
	ctx := context.Background()

	aggregates, err := svc.GetDailyUsage(ctx, "org-123", 7)
	if err != nil {
		t.Fatalf("GetDailyUsage() failed: %v", err)
	}

	if aggregates == nil {
		t.Error("Expected non-nil aggregates")
	}
}

func TestAnalyticsServiceGetTotalUsage(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	log := logger.New("info")

	svc := NewAnalyticsService(mockDB, 100, 10*time.Second, log)
	ctx := context.Background()

	totalAmount, eventCount, err := svc.GetTotalUsage(ctx, "org-123")
	if err != nil {
		t.Fatalf("GetTotalUsage() failed: %v", err)
	}

	if totalAmount != 100.0 {
		t.Errorf("Expected total amount 100.0, got %f", totalAmount)
	}
	if eventCount != 10 {
		t.Errorf("Expected event count 10, got %d", eventCount)
	}
}

func TestAnalyticsServiceGetTotalTokensByUser(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	log := logger.New("info")

	svc := NewAnalyticsService(mockDB, 100, 10*time.Second, log)
	ctx := context.Background()

	tokens, err := svc.GetTotalTokensByUser(ctx, "org-123", "cust-456", "user-789")
	if err != nil {
		t.Fatalf("GetTotalTokensByUser() failed: %v", err)
	}

	if tokens != 1000 {
		t.Errorf("Expected 1000 tokens, got %d", tokens)
	}
}

func TestAnalyticsServiceGetTotalTokensByCustomer(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	log := logger.New("info")

	svc := NewAnalyticsService(mockDB, 100, 10*time.Second, log)
	ctx := context.Background()

	tokens, err := svc.GetTotalTokensByCustomer(ctx, "org-123", "cust-456")
	if err != nil {
		t.Fatalf("GetTotalTokensByCustomer() failed: %v", err)
	}

	if len(tokens) != 2 {
		t.Errorf("Expected 2 users, got %d", len(tokens))
	}
}

func TestAnalyticsServiceGetUserEventCount(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	log := logger.New("info")

	svc := NewAnalyticsService(mockDB, 100, 10*time.Second, log)
	ctx := context.Background()

	count, err := svc.GetUserEventCount(ctx, "org-123", "cust-456", "user-789")
	if err != nil {
		t.Fatalf("GetUserEventCount() failed: %v", err)
	}

	if count != 50 {
		t.Errorf("Expected 50 events, got %d", count)
	}
}

func TestAnalyticsServiceGetUserTotalCost(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	log := logger.New("info")

	svc := NewAnalyticsService(mockDB, 100, 10*time.Second, log)
	ctx := context.Background()

	cost, err := svc.GetUserTotalCost(ctx, "org-123", "cust-456", "user-789")
	if err != nil {
		t.Fatalf("GetUserTotalCost() failed: %v", err)
	}

	if cost != 25.50 {
		t.Errorf("Expected cost 25.50, got %f", cost)
	}
}

func TestAnalyticsServiceGetUserErrorRate(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	log := logger.New("info")

	svc := NewAnalyticsService(mockDB, 100, 10*time.Second, log)
	ctx := context.Background()

	errorRate, err := svc.GetUserErrorRate(ctx, "org-123", "cust-456", "user-789")
	if err != nil {
		t.Fatalf("GetUserErrorRate() failed: %v", err)
	}

	if errorRate != 2.5 {
		t.Errorf("Expected error rate 2.5, got %f", errorRate)
	}
}
