package mocks

import (
	"context"
	"time"

	"github.com/pente-ai/event-engine/internal/models"
)

// TestHelper provides common test utilities
type TestHelper struct{}

// NewTestHelper creates a new test helper
func NewTestHelper() *TestHelper {
	return &TestHelper{}
}

// CreateTestEvent creates a test usage event with default values
func (h *TestHelper) CreateTestEvent(orgID, userID string) *models.UsageEvent {
	event := models.NewUsageEvent(
		orgID,
		userID,
		"llm_completion",
		"gpt-4",
		"api",
		100,
		200,
	)
	event.CustomerID = "test-customer"
	return event
}

// CreateTestBatch creates a batch of test events
func (h *TestHelper) CreateTestBatch(orgID, userID string, count int) []*models.UsageEvent {
	events := make([]*models.UsageEvent, count)
	for i := 0; i < count; i++ {
		events[i] = h.CreateTestEvent(orgID, userID)
	}
	return events
}

// WaitForCondition waits for a condition to be true with timeout
func (h *TestHelper) WaitForCondition(timeout time.Duration, condition func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

// SetupTestContext creates a context with timeout for testing
func (h *TestHelper) SetupTestContext(timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), timeout)
}

// ExpectedUsage calculates expected token usage
func (h *TestHelper) ExpectedUsage(events []*models.UsageEvent) float64 {
	total := 0.0
	for _, event := range events {
		total += float64(event.InputTokens + event.OutputTokens)
	}
	return total
}

// AssertEventEqual checks if two events are equal
func (h *TestHelper) AssertEventEqual(e1, e2 *models.UsageEvent) bool {
	return e1.EventID == e2.EventID &&
		e1.OrgID == e2.OrgID &&
		e1.CustomerID == e2.CustomerID &&
		e1.UserID == e2.UserID &&
		e1.EventType == e2.EventType &&
		e1.Model == e2.Model &&
		e1.InputTokens == e2.InputTokens &&
		e1.OutputTokens == e2.OutputTokens
}
