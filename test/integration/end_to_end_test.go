package integration

import (
	"context"
	"testing"
	"time"

	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/test/mocks"
)

// TestEventCreationAndValidation tests basic event creation
func TestEventCreationAndValidation(t *testing.T) {
	event := models.NewUsageEvent(
		"org-integration-test",
		"user-integration-test",
		"llm_completion",
		"gpt-4",
		"api",
		100,
		200,
	)
	event.CustomerID = "cust-integration-test"

	if err := event.Validate(); err != nil {
		t.Errorf("Valid event failed validation: %v", err)
	}

	if event.EventID == "" {
		t.Error("EventID should be auto-generated")
	}

	if event.TimestampMs == 0 {
		t.Error("TimestampMs should be auto-generated")
	}
}

// TestMockKafkaProducer tests Kafka producer mock
func TestMockKafkaProducer(t *testing.T) {
	mockProducer := mocks.NewMockKafkaProducer()
	ctx := context.Background()

	event := models.NewUsageEvent("org-test", "user-test", "llm_completion", "gpt-4", "api", 100, 200)
	event.CustomerID = "cust-test"

	err := mockProducer.Publish(ctx, event)
	if err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	if mockProducer.PublishedCount() != 1 {
		t.Errorf("Expected 1 published event, got %d", mockProducer.PublishedCount())
	}

	published := mockProducer.LastPublishedEvent()
	if published.EventID != event.EventID {
		t.Errorf("EventID mismatch: got %s, want %s", published.EventID, event.EventID)
	}
}

// TestMockRedisCache tests Redis cache mock
func TestMockRedisCache(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	ctx := context.Background()

	// Test idempotency
	isNew, err := mockCache.CheckAndSetIdempotency(ctx, "event-123")
	if err != nil || !isNew {
		t.Errorf("First check should return new=true, got new=%v, err=%v", isNew, err)
	}

	isNew, err = mockCache.CheckAndSetIdempotency(ctx, "event-123")
	if err != nil || isNew {
		t.Errorf("Second check should return new=false, got new=%v, err=%v", isNew, err)
	}

	// Test usage counters
	newBalance, err := mockCache.IncrementUsage(ctx, "org-123", 100)
	if err != nil || newBalance != 100 {
		t.Errorf("IncrementUsage failed: got %f, want 100, err=%v", newBalance, err)
	}

	balance, err := mockCache.GetUsage(ctx, "org-123")
	if err != nil || balance != 100 {
		t.Errorf("GetUsage failed: got %f, want 100, err=%v", balance, err)
	}
}

// TestMockClickHouse tests ClickHouse mock
func TestMockClickHouse(t *testing.T) {
	mockDB := mocks.NewMockClickHouseDB()
	ctx := context.Background()

	events := []*models.UsageEvent{
		models.NewUsageEvent("org-1", "user-1", "llm_completion", "gpt-4", "api", 100, 200),
		models.NewUsageEvent("org-1", "user-2", "llm_completion", "gpt-4", "api", 50, 100),
	}
	for _, e := range events {
		e.CustomerID = "cust-1"
	}

	err := mockDB.InsertBatch(ctx, events)
	if err != nil {
		t.Fatalf("InsertBatch failed: %v", err)
	}

	if mockDB.InsertBatchCallCount() != 1 {
		t.Errorf("Expected 1 batch insert, got %d", mockDB.InsertBatchCallCount())
	}

	batch := mockDB.LastInsertedBatch()
	if len(batch) != 2 {
		t.Errorf("Expected 2 events in batch, got %d", len(batch))
	}
}

// TestConcurrentOperations tests thread safety of mocks
func TestConcurrentOperations(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	mockProducer := mocks.NewMockKafkaProducer()
	ctx := context.Background()

	numGoroutines := 10
	eventsPerGoroutine := 10

	done := make(chan bool, numGoroutines)

	for i := 0; i < numGoroutines; i++ {
		go func(id int) {
			for j := 0; j < eventsPerGoroutine; j++ {
				event := models.NewUsageEvent("org-concurrent", "user-concurrent", "llm_completion", "gpt-4", "api", 100, 200)
				event.CustomerID = "cust-concurrent"

				mockProducer.Publish(ctx, event)
				mockCache.IncrementUsage(ctx, "org-concurrent", 300)
			}
			done <- true
		}(i)
	}

	// Wait for all goroutines
	for i := 0; i < numGoroutines; i++ {
		<-done
	}

	expectedCount := numGoroutines * eventsPerGoroutine
	if mockProducer.PublishedCount() != expectedCount {
		t.Errorf("Expected %d published events, got %d", expectedCount, mockProducer.PublishedCount())
	}

	expectedUsage := float64(expectedCount * 300)
	usage, _ := mockCache.GetUsage(ctx, "org-concurrent")
	if usage != expectedUsage {
		t.Errorf("Expected usage %f, got %f", expectedUsage, usage)
	}
}

// TestBatchProcessing tests batch event processing
func TestBatchProcessing(t *testing.T) {
	mockProducer := mocks.NewMockKafkaProducer()
	ctx := context.Background()

	events := make([]*models.UsageEvent, 100)
	for i := 0; i < 100; i++ {
		events[i] = models.NewUsageEvent("org-batch", "user-batch", "llm_completion", "gpt-4", "api", 100, 200)
		events[i].CustomerID = "cust-batch"
	}

	err := mockProducer.PublishBatch(ctx, events)
	if err != nil {
		t.Fatalf("PublishBatch failed: %v", err)
	}

	if mockProducer.PublishedCount() != 100 {
		t.Errorf("Expected 100 published events, got %d", mockProducer.PublishedCount())
	}
}

// TestDataSerialization tests event serialization
func TestDataSerialization(t *testing.T) {
	event := models.NewUsageEvent("org-serial", "user-serial", "llm_completion", "gpt-4", "api", 100, 200)
	event.CustomerID = "cust-serial"

	// Serialize
	data, err := event.ToJSON()
	if err != nil {
		t.Fatalf("ToJSON failed: %v", err)
	}

	// Deserialize
	restored, err := models.FromJSON(data)
	if err != nil {
		t.Fatalf("FromJSON failed: %v", err)
	}

	// Verify
	if restored.EventID != event.EventID {
		t.Errorf("EventID mismatch: got %s, want %s", restored.EventID, event.EventID)
	}
	if restored.OrgID != event.OrgID {
		t.Errorf("OrgID mismatch: got %s, want %s", restored.OrgID, event.OrgID)
	}
	if restored.InputTokens != event.InputTokens {
		t.Errorf("InputTokens mismatch: got %d, want %d", restored.InputTokens, event.InputTokens)
	}
}

// TestTimeBasedBehavior tests time-sensitive operations
func TestTimeBasedBehavior(t *testing.T) {
	mockCache := mocks.NewMockRedisCache()
	ctx := context.Background()

	// Set usage at time T1
	start := time.Now()
	mockCache.IncrementUsage(ctx, "org-time", 100)

	// Verify timing
	elapsed := time.Since(start)
	if elapsed > 10*time.Millisecond {
		t.Logf("Operation took %v (expected < 10ms)", elapsed)
	}

	// Multiple rapid operations
	for i := 0; i < 100; i++ {
		mockCache.IncrementUsage(ctx, "org-time", 1)
	}

	balance, _ := mockCache.GetUsage(ctx, "org-time")
	if balance != 200 {
		t.Errorf("Expected balance 200, got %f", balance)
	}
}
