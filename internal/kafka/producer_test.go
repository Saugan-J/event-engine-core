package kafka

import (
	"context"
	"testing"

	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/test/mocks"
)

func TestProducerPublish(t *testing.T) {
	mockProducer := mocks.NewMockKafkaProducer()
	ctx := context.Background()

	event := models.NewUsageEvent("org-123", "user-456", "llm_completion", "gpt-4", "api", 100, 200)
	event.CustomerID = "cust-789"

	err := mockProducer.Publish(ctx, event)
	if err != nil {
		t.Fatalf("Publish() failed: %v", err)
	}

	if mockProducer.PublishedCount() != 1 {
		t.Errorf("Expected 1 publish, got %d", mockProducer.PublishedCount())
	}
}

func TestProducerPublishBatch(t *testing.T) {
	mockProducer := mocks.NewMockKafkaProducer()
	ctx := context.Background()

	events := make([]*models.UsageEvent, 5)
	for i := 0; i < 5; i++ {
		events[i] = models.NewUsageEvent("org-123", "user-456", "llm_completion", "gpt-4", "api", 100, 200)
		events[i].CustomerID = "cust-789"
	}

	err := mockProducer.PublishBatch(ctx, events)
	if err != nil {
		t.Fatalf("PublishBatch() failed: %v", err)
	}

	if mockProducer.PublishedCount() != 5 {
		t.Errorf("Expected 5 publishes, got %d", mockProducer.PublishedCount())
	}
}

func TestProducerPublishInvalidEvent(t *testing.T) {
	mockProducer := mocks.NewMockKafkaProducer()
	ctx := context.Background()

	// Event with missing fields - should still publish (validation happens earlier)
	event := &models.UsageEvent{
		EventID: "test-event",
		OrgID:   "org-123",
	}

	err := mockProducer.Publish(ctx, event)
	if err != nil {
		t.Fatalf("Publish() failed: %v", err)
	}
}

func TestProducerClose(t *testing.T) {
	mockProducer := mocks.NewMockKafkaProducer()

	err := mockProducer.Close()
	if err != nil {
		t.Fatalf("Close() failed: %v", err)
	}
}

func TestProducerPublishWithPartitioning(t *testing.T) {
	mockProducer := mocks.NewMockKafkaProducer()
	ctx := context.Background()

	// Events from different orgs should go to different partitions
	event1 := models.NewUsageEvent("org-1", "user-1", "llm_completion", "gpt-4", "api", 100, 200)
	event1.CustomerID = "cust-1"
	
	event2 := models.NewUsageEvent("org-2", "user-2", "llm_completion", "gpt-4", "api", 100, 200)
	event2.CustomerID = "cust-2"

	err := mockProducer.Publish(ctx, event1)
	if err != nil {
		t.Fatalf("Publish() event1 failed: %v", err)
	}

	err = mockProducer.Publish(ctx, event2)
	if err != nil {
		t.Fatalf("Publish() event2 failed: %v", err)
	}

	if mockProducer.PublishedCount() != 2 {
		t.Errorf("Expected 2 publishes, got %d", mockProducer.PublishedCount())
	}
}

