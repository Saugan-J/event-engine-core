package unit

import (
	"testing"

	"github.com/pente-ai/event-engine/internal/models"
)

// TestIngestRequestValidation tests model validation without HTTP layer
func TestIngestRequestValidation(t *testing.T) {
	tests := []struct {
		name         string
		orgID        string
		customerID   string
		userID       string
		eventType    string
		model        string
		inputTokens  int32
		outputTokens int32
		wantError    bool
	}{
		{
			name:         "valid request",
			orgID:        "org-123",
			customerID:   "cust-456",
			userID:       "user-789",
			eventType:    "llm_completion",
			model:        "gpt-4",
			inputTokens:  100,
			outputTokens: 200,
			wantError:    false,
		},
		{
			name:         "missing org_id",
			orgID:        "",
			customerID:   "cust-456",
			userID:       "user-789",
			eventType:    "llm_completion",
			model:        "gpt-4",
			inputTokens:  100,
			outputTokens: 200,
			wantError:    true,
		},
		{
			name:         "missing customer_id",
			orgID:        "org-123",
			customerID:   "",
			userID:       "user-789",
			eventType:    "llm_completion",
			model:        "gpt-4",
			inputTokens:  100,
			outputTokens: 200,
			wantError:    true,
		},
		{
			name:         "negative input tokens",
			orgID:        "org-123",
			customerID:   "cust-456",
			userID:       "user-789",
			eventType:    "llm_completion",
			model:        "gpt-4",
			inputTokens:  -100,
			outputTokens: 200,
			wantError:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := models.NewUsageEvent(
				tt.orgID,
				tt.userID,
				tt.eventType,
				tt.model,
				"api",
				tt.inputTokens,
				tt.outputTokens,
			)
			event.CustomerID = tt.customerID

			err := event.Validate()
			if (err != nil) != tt.wantError {
				t.Errorf("Validate() error = %v, wantError %v", err, tt.wantError)
			}
		})
	}
}

// TestIngestRequestJSON tests JSON serialization
func TestIngestRequestJSON(t *testing.T) {
	event := models.NewUsageEvent(
		"org-123",
		"user-789",
		"llm_completion",
		"gpt-4",
		"api",
		100,
		200,
	)
	event.CustomerID = "cust-456"

	// Serialize
	data, err := event.ToJSON()
	if err != nil {
		t.Fatalf("ToJSON failed: %v", err)
	}

	// Deserialize
	decoded, err := models.FromJSON(data)
	if err != nil {
		t.Fatalf("FromJSON failed: %v", err)
	}

	// Verify
	if decoded.OrgID != event.OrgID {
		t.Errorf("OrgID mismatch: got %s, want %s", decoded.OrgID, event.OrgID)
	}
	if decoded.CustomerID != event.CustomerID {
		t.Errorf("CustomerID mismatch: got %s, want %s", decoded.CustomerID, event.CustomerID)
	}
	if decoded.InputTokens != event.InputTokens {
		t.Errorf("InputTokens mismatch: got %d, want %d", decoded.InputTokens, event.InputTokens)
	}
}
