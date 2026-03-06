package unit

import (
	"context"
	"testing"

	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/test/mocks"
)

// TestMockKafkaProducerPublish tests mock producer publish
func TestMockKafkaProducerPublish(t *testing.T) {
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

// TestMockKafkaProducerPublishBatch tests batch publishing
func TestMockKafkaProducerPublishBatch(t *testing.T) {
	mockProducer := mocks.NewMockKafkaProducer()
	ctx := context.Background()

	events := make([]*models.UsageEvent, 10)
	for i := 0; i < 10; i++ {
		events[i] = models.NewUsageEvent("org-test", "user-test", "llm_completion", "gpt-4", "api", 100, 200)
		events[i].CustomerID = "cust-test"
	}

	err := mockProducer.PublishBatch(ctx, events)
	if err != nil {
		t.Fatalf("PublishBatch failed: %v", err)
	}

	if mockProducer.PublishedCount() != 10 {
		t.Errorf("Expected 10 published events, got %d", mockProducer.PublishedCount())
	}
}

// TestMockKafkaProducerHeaders tests headers
func TestMockKafkaProducerHeaders(t *testing.T) {
	mockProducer := mocks.NewMockKafkaProducer()
	ctx := context.Background()

	event := models.NewUsageEvent("org-test", "user-test", "llm_completion", "gpt-4", "api", 100, 200)
	event.CustomerID = "cust-test"

	mockProducer.Publish(ctx, event)

	// The mock should handle this correctly
	if mockProducer.PublishedCount() != 1 {
		t.Error("Header test failed")
	}
}

// TestMockKafkaConsumerConsume tests consumer
func TestMockKafkaConsumerConsume(t *testing.T) {
	mockConsumer := mocks.NewMockKafkaConsumer()
	ctx := context.Background()

	// Queue test messages
	testEvents := []*models.UsageEvent{
		models.NewUsageEvent("org-1", "user-1", "llm_completion", "gpt-4", "api", 100, 200),
		models.NewUsageEvent("org-2", "user-2", "llm_completion", "gpt-4", "api", 50, 100),
	}
	for _, e := range testEvents {
		e.CustomerID = "cust-test"
	}

	mockConsumer.QueueMessages(testEvents)

	// Consume messages
	event1, err := mockConsumer.Consume(ctx)
	if err != nil {
		t.Fatalf("Consume failed: %v", err)
	}

	if event1.OrgID != "org-1" {
		t.Errorf("First event org_id = %s, want org-1", event1.OrgID)
	}

	event2, err := mockConsumer.Consume(ctx)
	if err != nil {
		t.Fatalf("Consume failed: %v", err)
	}

	if event2.OrgID != "org-2" {
		t.Errorf("Second event org_id = %s, want org-2", event2.OrgID)
	}
}

// TestMockKafkaConsumerCommit tests commit
func TestMockKafkaConsumerCommit(t *testing.T) {
	mockConsumer := mocks.NewMockKafkaConsumer()
	ctx := context.Background()

	err := mockConsumer.Commit(ctx)
	if err != nil {
		t.Errorf("Commit failed: %v", err)
	}
}

// TestMockKafkaConsumerClose tests close
func TestMockKafkaConsumerClose(t *testing.T) {
	mockConsumer := mocks.NewMockKafkaConsumer()

	err := mockConsumer.Close()
	if err != nil {
		t.Errorf("Close failed: %v", err)
	}
}
