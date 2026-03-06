package unit

import (
	"encoding/json"
	"testing"

	"github.com/pente-ai/event-engine/internal/models"
)

func TestNewUsageEvent(t *testing.T) {
	event := models.NewUsageEvent(
		"org-123",
		"user-456",
		"llm_completion",
		"gpt-4",
		"api",
		100,
		200,
	)

	if event.EventID == "" {
		t.Error("EventID should be auto-generated")
	}
	if event.OrgID != "org-123" {
		t.Errorf("OrgID = %s; want org-123", event.OrgID)
	}
	if event.UserID != "user-456" {
		t.Errorf("UserID = %s; want user-456", event.UserID)
	}
	if event.EventType != "llm_completion" {
		t.Errorf("EventType = %s; want llm_completion", event.EventType)
	}
	if event.Model != "gpt-4" {
		t.Errorf("Model = %s; want gpt-4", event.Model)
	}
	if event.Service != "api" {
		t.Errorf("Service = %s; want api", event.Service)
	}
	if event.InputTokens != 100 {
		t.Errorf("InputTokens = %d; want 100", event.InputTokens)
	}
	if event.OutputTokens != 200 {
		t.Errorf("OutputTokens = %d; want 200", event.OutputTokens)
	}
	if event.Status != "success" {
		t.Errorf("Status = %s; want success", event.Status)
	}
	if event.TimestampMs == 0 {
		t.Error("TimestampMs should be auto-generated")
	}
	if event.Metadata == nil {
		t.Error("Metadata should be initialized")
	}
}

func TestUsageEventValidate(t *testing.T) {
	tests := []struct {
		name    string
		event   *models.UsageEvent
		wantErr error
	}{
		{
			name: "valid event",
			event: &models.UsageEvent{
				EventID:      "evt-123",
				OrgID:        "org-123",
				CustomerID:   "cust-123",
				UserID:       "user-123",
				EventType:    "llm_completion",
				Model:        "gpt-4",
				InputTokens:  100,
				OutputTokens: 200,
			},
			wantErr: nil,
		},
		{
			name: "missing event ID",
			event: &models.UsageEvent{
				OrgID:        "org-123",
				CustomerID:   "cust-123",
				UserID:       "user-123",
				EventType:    "llm_completion",
				Model:        "gpt-4",
				InputTokens:  100,
				OutputTokens: 200,
			},
			wantErr: models.ErrMissingEventID,
		},
		{
			name: "missing org ID",
			event: &models.UsageEvent{
				EventID:      "evt-123",
				CustomerID:   "cust-123",
				UserID:       "user-123",
				EventType:    "llm_completion",
				Model:        "gpt-4",
				InputTokens:  100,
				OutputTokens: 200,
			},
			wantErr: models.ErrMissingOrgID,
		},
		{
			name: "missing customer ID",
			event: &models.UsageEvent{
				EventID:      "evt-123",
				OrgID:        "org-123",
				UserID:       "user-123",
				EventType:    "llm_completion",
				Model:        "gpt-4",
				InputTokens:  100,
				OutputTokens: 200,
			},
			wantErr: models.ErrMissingCustomerID,
		},
		{
			name: "missing user ID",
			event: &models.UsageEvent{
				EventID:      "evt-123",
				OrgID:        "org-123",
				CustomerID:   "cust-123",
				EventType:    "llm_completion",
				Model:        "gpt-4",
				InputTokens:  100,
				OutputTokens: 200,
			},
			wantErr: models.ErrMissingUserID,
		},
		{
			name: "missing event type",
			event: &models.UsageEvent{
				EventID:      "evt-123",
				OrgID:        "org-123",
				CustomerID:   "cust-123",
				UserID:       "user-123",
				Model:        "gpt-4",
				InputTokens:  100,
				OutputTokens: 200,
			},
			wantErr: models.ErrMissingEventType,
		},
		{
			name: "missing model",
			event: &models.UsageEvent{
				EventID:      "evt-123",
				OrgID:        "org-123",
				CustomerID:   "cust-123",
				UserID:       "user-123",
				EventType:    "llm_completion",
				InputTokens:  100,
				OutputTokens: 200,
			},
			wantErr: models.ErrMissingModel,
		},
		{
			name: "negative input tokens",
			event: &models.UsageEvent{
				EventID:      "evt-123",
				OrgID:        "org-123",
				CustomerID:   "cust-123",
				UserID:       "user-123",
				EventType:    "llm_completion",
				Model:        "gpt-4",
				InputTokens:  -100,
				OutputTokens: 200,
			},
			wantErr: models.ErrInvalidTokens,
		},
		{
			name: "negative output tokens",
			event: &models.UsageEvent{
				EventID:      "evt-123",
				OrgID:        "org-123",
				CustomerID:   "cust-123",
				UserID:       "user-123",
				EventType:    "llm_completion",
				Model:        "gpt-4",
				InputTokens:  100,
				OutputTokens: -200,
			},
			wantErr: models.ErrInvalidTokens,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.event.Validate()
			if err != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestUsageEventToJSON(t *testing.T) {
	event := &models.UsageEvent{
		EventID:      "evt-123",
		OrgID:        "org-123",
		CustomerID:   "cust-123",
		UserID:       "user-123",
		EventType:    "llm_completion",
		Model:        "gpt-4",
		InputTokens:  100,
		OutputTokens: 200,
		Latency:      "150ms",
		Cost:         "0.05",
		Status:       "success",
		Service:      "api",
		TimestampMs:  1641024000000,
	}

	data, err := event.ToJSON()
	if err != nil {
		t.Fatalf("ToJSON() failed: %v", err)
	}

	// Verify JSON is valid
	var decoded map[string]interface{}
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("JSON unmarshal failed: %v", err)
	}

	// Verify key fields
	if decoded["event_id"] != "evt-123" {
		t.Errorf("event_id = %v; want evt-123", decoded["event_id"])
	}
	if decoded["org_id"] != "org-123" {
		t.Errorf("org_id = %v; want org-123", decoded["org_id"])
	}
}

func TestFromJSON(t *testing.T) {
	jsonData := []byte(`{
		"event_id": "evt-123",
		"org_id": "org-123",
		"customer_id": "cust-123",
		"user_id": "user-123",
		"event_type": "llm_completion",
		"model": "gpt-4",
		"input_tokens": 100,
		"output_tokens": 200,
		"latency": "150ms",
		"cost": "0.05",
		"status": "success",
		"service": "api",
		"timestamp_ms": 1641024000000
	}`)

	event, err := models.FromJSON(jsonData)
	if err != nil {
		t.Fatalf("FromJSON() failed: %v", err)
	}

	if event.EventID != "evt-123" {
		t.Errorf("EventID = %s; want evt-123", event.EventID)
	}
	if event.OrgID != "org-123" {
		t.Errorf("OrgID = %s; want org-123", event.OrgID)
	}
	if event.InputTokens != 100 {
		t.Errorf("InputTokens = %d; want 100", event.InputTokens)
	}
	if event.OutputTokens != 200 {
		t.Errorf("OutputTokens = %d; want 200", event.OutputTokens)
	}
}

func TestFromJSONInvalidData(t *testing.T) {
	invalidJSON := []byte(`{"invalid json}`)

	_, err := models.FromJSON(invalidJSON)
	if err == nil {
		t.Error("FromJSON() should fail with invalid JSON")
	}
}

func TestUsageEventRoundTrip(t *testing.T) {
	original := models.NewUsageEvent(
		"org-123",
		"user-456",
		"llm_completion",
		"gpt-4",
		"api",
		100,
		200,
	)
	original.CustomerID = "cust-789"

	// Serialize
	data, err := original.ToJSON()
	if err != nil {
		t.Fatalf("ToJSON() failed: %v", err)
	}

	// Deserialize
	restored, err := models.FromJSON(data)
	if err != nil {
		t.Fatalf("FromJSON() failed: %v", err)
	}

	// Compare
	if restored.EventID != original.EventID {
		t.Errorf("EventID mismatch: got %s, want %s", restored.EventID, original.EventID)
	}
	if restored.OrgID != original.OrgID {
		t.Errorf("OrgID mismatch: got %s, want %s", restored.OrgID, original.OrgID)
	}
	if restored.CustomerID != original.CustomerID {
		t.Errorf("CustomerID mismatch: got %s, want %s", restored.CustomerID, original.CustomerID)
	}
	if restored.UserID != original.UserID {
		t.Errorf("UserID mismatch: got %s, want %s", restored.UserID, original.UserID)
	}
	if restored.InputTokens != original.InputTokens {
		t.Errorf("InputTokens mismatch: got %d, want %d", restored.InputTokens, original.InputTokens)
	}
	if restored.OutputTokens != original.OutputTokens {
		t.Errorf("OutputTokens mismatch: got %d, want %d", restored.OutputTokens, original.OutputTokens)
	}
}
