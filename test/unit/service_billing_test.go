package unit

import (
	"context"
	"testing"

	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/test/mocks"
)

// TestMockRedisIdempotency tests idempotency checking
func TestMockRedisIdempotency(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	ctx := context.Background()

	// First check should return new=true
	isNew, err := mockCache.CheckAndSetIdempotency(ctx, "event-123")
	if err != nil {
		t.Fatalf("CheckAndSetIdempotency failed: %v", err)
	}
	if !isNew {
		t.Error("First check should return new=true")
	}

	// Second check should return new=false (duplicate)
	isNew, err = mockCache.CheckAndSetIdempotency(ctx, "event-123")
	if err != nil {
		t.Fatalf("CheckAndSetIdempotency failed: %v", err)
	}
	if isNew {
		t.Error("Second check should return new=false")
	}
}

// TestMockRedisIncrementUsage tests usage counter
func TestMockRedisIncrementUsage(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	ctx := context.Background()

	// Increment by 100
	newBalance, err := mockCache.IncrementUsage(ctx, "org-123", 100)
	if err != nil {
		t.Fatalf("IncrementUsage failed: %v", err)
	}
	if newBalance != 100 {
		t.Errorf("Expected balance 100, got %f", newBalance)
	}

	// Increment by 50 more
	newBalance, err = mockCache.IncrementUsage(ctx, "org-123", 50)
	if err != nil {
		t.Fatalf("IncrementUsage failed: %v", err)
	}
	if newBalance != 150 {
		t.Errorf("Expected balance 150, got %f", newBalance)
	}
}

// TestMockRedisGetUsage tests getting usage
func TestMockRedisGetUsage(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	ctx := context.Background()

	// Initial balance should be 0
	balance, err := mockCache.GetUsage(ctx, "org-new")
	if err != nil {
		t.Fatalf("GetUsage failed: %v", err)
	}
	if balance != 0 {
		t.Errorf("Initial balance should be 0, got %f", balance)
	}

	// After increment
	mockCache.IncrementUsage(ctx, "org-new", 200)
	balance, err = mockCache.GetUsage(ctx, "org-new")
	if err != nil {
		t.Fatalf("GetUsage failed: %v", err)
	}
	if balance != 200 {
		t.Errorf("Balance should be 200, got %f", balance)
	}
}

// TestMockRedisPublishBalanceUpdate tests balance update publishing
func TestMockRedisPublishBalanceUpdate(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	ctx := context.Background()

	update := &models.BalanceUpdate{
		OrgID:      "org-456",
		NewBalance: 500,
	}
	err := mockCache.PublishBalanceUpdate(ctx, update)
	if err != nil {
		t.Fatalf("PublishBalanceUpdate failed: %v", err)
	}

	updates := mockCache.GetPublishedBalanceUpdates()
	if len(updates) != 1 {
		t.Errorf("Expected 1 published update, got %d", len(updates))
	}

	if updates[0].OrgID != "org-456" {
		t.Errorf("OrgID = %s, want org-456", updates[0].OrgID)
	}

	if updates[0].NewBalance != 500 {
		t.Errorf("NewBalance = %f, want 500", updates[0].NewBalance)
	}
}

// TestMockRedisMultiOrg tests multiple organizations
func TestMockRedisMultiOrg(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	ctx := context.Background()

	// Org 1
	mockCache.IncrementUsage(ctx, "org-1", 100)

	// Org 2
	mockCache.IncrementUsage(ctx, "org-2", 200)

	// Verify isolation
	balance1, _ := mockCache.GetUsage(ctx, "org-1")
	balance2, _ := mockCache.GetUsage(ctx, "org-2")

	if balance1 != 100 {
		t.Errorf("Org 1 balance = %f, want 100", balance1)
	}

	if balance2 != 200 {
		t.Errorf("Org 2 balance = %f, want 200", balance2)
	}
}

// TestMockRedisConcurrency tests thread safety
func TestMockRedisConcurrency(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	ctx := context.Background()

	done := make(chan bool, 100)

	for i := 0; i < 100; i++ {
		go func() {
			mockCache.IncrementUsage(ctx, "org-concurrent", 1)
			done <- true
		}()
	}

	for i := 0; i < 100; i++ {
		<-done
	}

	balance, _ := mockCache.GetUsage(ctx, "org-concurrent")
	if balance != 100 {
		t.Errorf("Expected balance 100, got %f", balance)
	}
}

// TestMockRedisErrorSimulation tests error simulation
func TestMockRedisErrorSimulation(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	ctx := context.Background()

	// Test IncrementUsage failure
	mockCache.SetShouldFail(true)
	_, err := mockCache.IncrementUsage(ctx, "org-fail", 100)
	if err == nil {
		t.Error("Expected error when failure is simulated for IncrementUsage")
	}

	// Test GetUsage failure
	mockCache.SetShouldFail(true)
	_, err = mockCache.GetUsage(ctx, "org-fail")
	if err == nil {
		t.Error("Expected error when failure is simulated for GetUsage")
	}
}
