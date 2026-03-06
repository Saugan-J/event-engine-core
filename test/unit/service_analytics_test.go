package unit

import (
	"context"
	"testing"

	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/test/mocks"
)

// TestMockClickHouseInsertBatch tests batch insertion
func TestMockClickHouseInsertBatch(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	ctx := context.Background()

	events := []*models.UsageEvent{
		models.NewUsageEvent("org-1", "user-1", "llm_completion", "gpt-4", "api", 100, 200),
		models.NewUsageEvent("org-2", "user-2", "llm_completion", "gpt-4", "api", 50, 100),
	}
	for _, e := range events {
		e.CustomerID = "cust-test"
	}

	err := mockDB.InsertBatch(ctx, events)
	if err != nil {
		t.Fatalf("InsertBatch failed: %v", err)
	}

	if mockDB.InsertBatchCallCount() != 1 {
		t.Errorf("Expected 1 insert batch call, got %d", mockDB.InsertBatchCallCount())
	}

	batch := mockDB.LastInsertedBatch()
	if len(batch) != 2 {
		t.Errorf("Expected 2 events in batch, got %d", len(batch))
	}
}

// TestMockClickHouseQuery tests query functionality
func TestMockClickHouseQuery(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	ctx := context.Background()

	// Query should work without errors
	_, err := mockDB.Query(ctx, "SELECT * FROM events")
	if err != nil {
		t.Errorf("Query failed: %v", err)
	}
}

// TestMockClickHouseErrorSimulation tests error simulation
func TestMockClickHouseErrorSimulation(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	mockDB.SetShouldFail(true)
	ctx := context.Background()

	events := []*models.UsageEvent{
		models.NewUsageEvent("org-1", "user-1", "llm_completion", "gpt-4", "api", 100, 200),
	}
	events[0].CustomerID = "cust-test"

	err := mockDB.InsertBatch(ctx, events)
	if err == nil {
		t.Error("Expected error when failure is simulated")
	}
}

// TestMockClickHouseConcurrency tests thread safety
func TestMockClickHouseConcurrency(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	ctx := context.Background()

	done := make(chan bool, 10)

	for i := 0; i < 10; i++ {
		go func() {
			events := []*models.UsageEvent{
				models.NewUsageEvent("org-concurrent", "user-concurrent", "llm_completion", "gpt-4", "api", 100, 200),
			}
			events[0].CustomerID = "cust-concurrent"
			mockDB.InsertBatch(ctx, events)
			done <- true
		}()
	}

	for i := 0; i < 10; i++ {
		<-done
	}

	if mockDB.InsertBatchCallCount() != 10 {
		t.Errorf("Expected 10 batch inserts, got %d", mockDB.InsertBatchCallCount())
	}
}

// TestMockClickHouseBatchTracking tests batch tracking
func TestMockClickHouseBatchTracking(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	ctx := context.Background()

	// Insert first batch
	events1 := []*models.UsageEvent{
		models.NewUsageEvent("org-1", "user-1", "llm_completion", "gpt-4", "api", 100, 200),
	}
	events1[0].CustomerID = "cust-1"
	mockDB.InsertBatch(ctx, events1)

	// Insert second batch
	events2 := []*models.UsageEvent{
		models.NewUsageEvent("org-2", "user-2", "llm_completion", "gpt-4", "api", 50, 100),
		models.NewUsageEvent("org-3", "user-3", "llm_completion", "gpt-4", "api", 75, 150),
	}
	for _, e := range events2 {
		e.CustomerID = "cust-2"
	}
	mockDB.InsertBatch(ctx, events2)

	// Last batch should have 2 events
	batch := mockDB.LastInsertedBatch()
	if len(batch) != 2 {
		t.Errorf("Last batch should have 2 events, got %d", len(batch))
	}

	if batch[0].OrgID != "org-2" {
		t.Errorf("First event in last batch should be org-2, got %s", batch[0].OrgID)
	}
}

// TestMockClickHouseReset tests reset functionality
func TestMockClickHouseReset(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	ctx := context.Background()

	// Insert some data
	events := []*models.UsageEvent{
		models.NewUsageEvent("org-1", "user-1", "llm_completion", "gpt-4", "api", 100, 200),
	}
	events[0].CustomerID = "cust-test"
	mockDB.InsertBatch(ctx, events)

	if mockDB.InsertBatchCallCount() != 1 {
		t.Error("Should have 1 insert before reset")
	}

	// Reset
	mockDB.Reset()

	if mockDB.InsertBatchCallCount() != 0 {
		t.Error("Should have 0 inserts after reset")
	}

	batch := mockDB.LastInsertedBatch()
	if batch != nil {
		t.Error("Last batch should be nil after reset")
	}
}
