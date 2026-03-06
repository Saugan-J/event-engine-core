package service

import (
	"context"
	"testing"

	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/pkg/logger"
	"github.com/pente-ai/event-engine/test/mocks"
)

func TestBillingServiceProcessEvent(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	mockPostgres := mocks.NewMockPostgresDB()
	log := logger.New("info")

	svc := NewBillingService(mockCache, mockPostgres, log)
	ctx := context.Background()

	event := models.NewUsageEvent("org-123", "user-456", "llm_completion", "gpt-4", "api", 100, 200)
	event.CustomerID = "cust-789"

	err := svc.ProcessEvent(ctx, event)
	if err != nil {
		t.Fatalf("ProcessEvent() failed: %v", err)
	}

	balance, err := svc.GetCurrentBalance(ctx, "org-123")
	if err != nil {
		t.Fatalf("GetCurrentBalance() failed: %v", err)
	}

	expectedBalance := float64(300)
	if balance != expectedBalance {
		t.Errorf("Balance = %f, want %f", balance, expectedBalance)
	}
}

func TestBillingServiceIdempotency(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	mockPostgres := mocks.NewMockPostgresDB()
	log := logger.New("info")

	svc := NewBillingService(mockCache, mockPostgres, log)
	ctx := context.Background()

	event := models.NewUsageEvent("org-123", "user-456", "llm_completion", "gpt-4", "api", 100, 200)
	event.CustomerID = "cust-789"

	// First processing
	err := svc.ProcessEvent(ctx, event)
	if err != nil {
		t.Fatalf("First ProcessEvent() failed: %v", err)
	}

	balance1, _ := svc.GetCurrentBalance(ctx, "org-123")

	// Second processing (duplicate)
	err = svc.ProcessEvent(ctx, event)
	if err != models.ErrDuplicateEvent {
		t.Errorf("Expected ErrDuplicateEvent, got %v", err)
	}

	balance2, _ := svc.GetCurrentBalance(ctx, "org-123")

	if balance1 != balance2 {
		t.Errorf("Balance changed on duplicate: before=%f, after=%f", balance1, balance2)
	}
}

func TestBillingServiceGetCurrentBalance(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	mockPostgres := mocks.NewMockPostgresDB()
	log := logger.New("info")

	svc := NewBillingService(mockCache, mockPostgres, log)
	ctx := context.Background()

	// Process an event first
	event := models.NewUsageEvent("org-balance-test", "user-456", "llm_completion", "gpt-4", "api", 100, 200)
	event.CustomerID = "cust-789"
	svc.ProcessEvent(ctx, event)

	// Get balance
	balance, err := svc.GetCurrentBalance(ctx, "org-balance-test")
	if err != nil {
		t.Fatalf("GetCurrentBalance() failed: %v", err)
	}

	if balance != 300.0 { // 100 input + 200 output = 300 total tokens
		t.Errorf("Expected balance 300.0, got %f", balance)
	}
}

func TestBillingServiceReconcileBalance(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	mockPostgres := mocks.NewMockPostgresDB()
	log := logger.New("info")

	svc := NewBillingService(mockCache, mockPostgres, log)
	ctx := context.Background()

	// Set a balance in cache
	mockCache.IncrementUsage(ctx, "org-reconcile", 1000.0)

	// Reconcile with ClickHouse total
	err := svc.ReconcileBalance(ctx, "org-reconcile", 1000.0)
	if err != nil {
		t.Fatalf("ReconcileBalance() failed: %v", err)
	}

	// Reconcile with different total (should log warning but not error)
	err = svc.ReconcileBalance(ctx, "org-reconcile", 900.0)
	if err != nil {
		t.Fatalf("ReconcileBalance() with discrepancy failed: %v", err)
	}
}

func TestBillingServiceMultipleEvents(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	mockPostgres := mocks.NewMockPostgresDB()
	log := logger.New("info")

	svc := NewBillingService(mockCache, mockPostgres, log)
	ctx := context.Background()

	// Process multiple events
	for i := 0; i < 5; i++ {
		event := models.NewUsageEvent("org-multi", "user-456", "llm_completion", "gpt-4", "api", 50, 50)
		event.CustomerID = "cust-789"
		err := svc.ProcessEvent(ctx, event)
		if err != nil {
			t.Fatalf("ProcessEvent() failed on iteration %d: %v", i, err)
		}
	}

	// Balance should be 5 * 100 = 500
	balance, err := svc.GetCurrentBalance(ctx, "org-multi")
	if err != nil {
		t.Fatalf("GetCurrentBalance() failed: %v", err)
	}

	if balance != 500.0 {
		t.Errorf("Expected balance 500.0, got %f", balance)
	}
}

