package cache

import (
	"context"
	"testing"
	"time"

	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/test/mocks"
)

func TestIdempotencyKey(t *testing.T) {
	key := idempotencyKey("event-123")
	expected := "idem:event-123"
	if key != expected {
		t.Errorf("Expected %s, got %s", expected, key)
	}
}

func TestUsageKey(t *testing.T) {
	key := usageKey("org-456")
	expected := "usage:org-456"
	if key != expected {
		t.Errorf("Expected %s, got %s", expected, key)
	}
}

func TestUserUsageKey(t *testing.T) {
	key := userUsageKey("org-456", "user-789")
	expected := "usage:org-456:user-789"
	if key != expected {
		t.Errorf("Expected %s, got %s", expected, key)
	}
}

func TestUpdateChannel(t *testing.T) {
	channel := updateChannel("org-456")
	expected := "updates:org-456"
	if channel != expected {
		t.Errorf("Expected %s, got %s", expected, channel)
	}
}

func TestCheckAndSetIdempotency(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	ctx := context.Background()

	// First call should return true (new event)
	isNew, err := mockCache.CheckAndSetIdempotency(ctx, "event-123")
	if err != nil {
		t.Fatalf("CheckAndSetIdempotency() failed: %v", err)
	}
	if !isNew {
		t.Error("Expected first call to return true for new event")
	}

	// Second call should return false (duplicate)
	isNew, err = mockCache.CheckAndSetIdempotency(ctx, "event-123")
	if err != nil {
		t.Fatalf("CheckAndSetIdempotency() failed: %v", err)
	}
	if isNew {
		t.Error("Expected second call to return false for duplicate event")
	}
}

func TestIncrementUsage(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	ctx := context.Background()

	// Increment usage
	newBalance, err := mockCache.IncrementUsage(ctx, "org-123", 100.5)
	if err != nil {
		t.Fatalf("IncrementUsage() failed: %v", err)
	}
	if newBalance != 100.5 {
		t.Errorf("Expected balance 100.5, got %f", newBalance)
	}

	// Increment again
	newBalance, err = mockCache.IncrementUsage(ctx, "org-123", 50.0)
	if err != nil {
		t.Fatalf("IncrementUsage() failed: %v", err)
	}
	if newBalance != 150.5 {
		t.Errorf("Expected balance 150.5, got %f", newBalance)
	}
}

func TestIncrementUserUsage(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	ctx := context.Background()

	newBalance, err := mockCache.IncrementUserUsage(ctx, "org-123", "user-456", 75.0)
	if err != nil {
		t.Fatalf("IncrementUserUsage() failed: %v", err)
	}
	if newBalance != 75.0 {
		t.Errorf("Expected balance 75.0, got %f", newBalance)
	}
}

func TestGetUsage(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	ctx := context.Background()

	// Initially should be 0
	usage, err := mockCache.GetUsage(ctx, "org-999")
	if err != nil {
		t.Fatalf("GetUsage() failed: %v", err)
	}
	if usage != 0 {
		t.Errorf("Expected usage 0, got %f", usage)
	}

	// After increment
	mockCache.IncrementUsage(ctx, "org-999", 200.0)
	usage, err = mockCache.GetUsage(ctx, "org-999")
	if err != nil {
		t.Fatalf("GetUsage() failed: %v", err)
	}
	if usage != 200.0 {
		t.Errorf("Expected usage 200.0, got %f", usage)
	}
}

func TestPublishBalanceUpdate(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	ctx := context.Background()

	update := &models.BalanceUpdate{
		OrgID:       "org-123",
		UserID:      "user-456",
		Delta:       100.0,
		NewBalance:  500.0,
		TimestampMs: time.Now().UnixMilli(),
	}

	err := mockCache.PublishBalanceUpdate(ctx, update)
	if err != nil {
		t.Fatalf("PublishBalanceUpdate() failed: %v", err)
	}
}

func TestSetAndGet(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	ctx := context.Background()

	// Set a value
	err := mockCache.Set(ctx, "test-key", "test-value", 5*time.Minute)
	if err != nil {
		t.Fatalf("Set() failed: %v", err)
	}

	// Get the value
	value, err := mockCache.Get(ctx, "test-key")
	if err != nil {
		t.Fatalf("Get() failed: %v", err)
	}
	if value != "test-value" {
		t.Errorf("Expected 'test-value', got '%s'", value)
	}
}

func TestConcurrentOperations(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	ctx := context.Background()

	// Simulate concurrent increments
	done := make(chan bool, 10)
	for i := 0; i < 10; i++ {
		go func() {
			mockCache.IncrementUsage(ctx, "org-concurrent", 10.0)
			done <- true
		}()
	}

	// Wait for all goroutines
	for i := 0; i < 10; i++ {
		<-done
	}

	// Final balance should be 100.0
	balance, err := mockCache.GetUsage(ctx, "org-concurrent")
	if err != nil {
		t.Fatalf("GetUsage() failed: %v", err)
	}
	if balance != 100.0 {
		t.Errorf("Expected balance 100.0, got %f", balance)
	}
}
