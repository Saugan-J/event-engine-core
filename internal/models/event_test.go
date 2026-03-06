package models

import (
	"encoding/json"
	"testing"
)

func TestNewUsageEvent(t *testing.T) {
	event := NewUsageEvent("org-123", "user-456", "llm_completion", "gpt-4", "api", 100, 200)

	if event.EventID == "" {
		t.Error("EventID should be auto-generated")
	}
	if event.OrgID != "org-123" {
		t.Errorf("OrgID = %s, want org-123", event.OrgID)
	}
	if event.UserID != "user-456" {
		t.Errorf("UserID = %s, want user-456", event.UserID)
	}
	if event.InputTokens != 100 {
		t.Errorf("InputTokens = %d, want 100", event.InputTokens)
	}
	if event.OutputTokens != 200 {
		t.Errorf("OutputTokens = %d, want 200", event.OutputTokens)
	}
	if event.TimestampMs == 0 {
		t.Error("TimestampMs should be auto-generated")
	}
	if event.Status != "success" {
		t.Errorf("Status = %s, want success", event.Status)
	}
}

func TestUsageEventValidate(t *testing.T) {
	tests := []struct {
		name    string
		event   *UsageEvent
		wantErr error
	}{
		{
			name: "valid event",
			event: &UsageEvent{
				EventID:      "evt-123",
				OrgID:        "org-123",
				CustomerID:   "cust-456",
				UserID:       "user-789",
				EventType:    "llm_completion",
				Model:        "gpt-4",
				InputTokens:  100,
				OutputTokens: 200,
			},
			wantErr: nil,
		},
		{
			name: "missing event_id",
			event: &UsageEvent{
				OrgID:      "org-123",
				CustomerID: "cust-456",
				UserID:     "user-789",
				EventType:  "llm_completion",
				Model:      "gpt-4",
			},
			wantErr: ErrMissingEventID,
		},
		{
			name: "missing org_id",
			event: &UsageEvent{
				EventID:    "evt-123",
				CustomerID: "cust-456",
				UserID:     "user-789",
				EventType:  "llm_completion",
				Model:      "gpt-4",
			},
			wantErr: ErrMissingOrgID,
		},
		{
			name: "missing customer_id",
			event: &UsageEvent{
				EventID:   "evt-123",
				OrgID:     "org-123",
				UserID:    "user-789",
				EventType: "llm_completion",
				Model:     "gpt-4",
			},
			wantErr: ErrMissingCustomerID,
		},
		{
			name: "missing user_id",
			event: &UsageEvent{
				EventID:    "evt-123",
				OrgID:      "org-123",
				CustomerID: "cust-456",
				EventType:  "llm_completion",
				Model:      "gpt-4",
			},
			wantErr: ErrMissingUserID,
		},
		{
			name: "missing event_type",
			event: &UsageEvent{
				EventID:    "evt-123",
				OrgID:      "org-123",
				CustomerID: "cust-456",
				UserID:     "user-789",
				Model:      "gpt-4",
			},
			wantErr: ErrMissingEventType,
		},
		{
			name: "missing model",
			event: &UsageEvent{
				EventID:    "evt-123",
				OrgID:      "org-123",
				CustomerID: "cust-456",
				UserID:     "user-789",
				EventType:  "llm_completion",
			},
			wantErr: ErrMissingModel,
		},
		{
			name: "negative input tokens",
			event: &UsageEvent{
				EventID:      "evt-123",
				OrgID:        "org-123",
				CustomerID:   "cust-456",
				UserID:       "user-789",
				EventType:    "llm_completion",
				Model:        "gpt-4",
				InputTokens:  -100,
				OutputTokens: 200,
			},
			wantErr: ErrInvalidTokens,
		},
		{
			name: "negative output tokens",
			event: &UsageEvent{
				EventID:      "evt-123",
				OrgID:        "org-123",
				CustomerID:   "cust-456",
				UserID:       "user-789",
				EventType:    "llm_completion",
				Model:        "gpt-4",
				InputTokens:  100,
				OutputTokens: -200,
			},
			wantErr: ErrInvalidTokens,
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
	event := &UsageEvent{
		EventID:      "evt-123",
		OrgID:        "org-123",
		CustomerID:   "cust-456",
		UserID:       "user-789",
		EventType:    "llm_completion",
		Model:        "gpt-4",
		InputTokens:  100,
		OutputTokens: 200,
		TimestampMs:  1234567890,
	}

	data, err := event.ToJSON()
	if err != nil {
		t.Fatalf("ToJSON() failed: %v", err)
	}

	var decoded map[string]interface{}
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("JSON unmarshal failed: %v", err)
	}

	if decoded["event_id"] != "evt-123" {
		t.Errorf("event_id = %v, want evt-123", decoded["event_id"])
	}
	if decoded["org_id"] != "org-123" {
		t.Errorf("org_id = %v, want org-123", decoded["org_id"])
	}
}

func TestFromJSON(t *testing.T) {
	jsonData := `{
		"event_id": "evt-123",
		"org_id": "org-123",
		"customer_id": "cust-456",
		"user_id": "user-789",
		"event_type": "llm_completion",
		"model": "gpt-4",
		"input_tokens": 100,
		"output_tokens": 200,
		"timestamp_ms": 1234567890
	}`

	event, err := FromJSON([]byte(jsonData))
	if err != nil {
		t.Fatalf("FromJSON() failed: %v", err)
	}

	if event.EventID != "evt-123" {
		t.Errorf("EventID = %s, want evt-123", event.EventID)
	}
	if event.OrgID != "org-123" {
		t.Errorf("OrgID = %s, want org-123", event.OrgID)
	}
	if event.InputTokens != 100 {
		t.Errorf("InputTokens = %d, want 100", event.InputTokens)
	}
}

func TestFromJSONInvalid(t *testing.T) {
	invalidJSON := `{"invalid": json}`

	_, err := FromJSON([]byte(invalidJSON))
	if err == nil {
		t.Error("FromJSON() should return error for invalid JSON")
	}
}

func TestUsageEventRoundTrip(t *testing.T) {
	original := NewUsageEvent("org-123", "user-456", "llm_completion", "gpt-4", "api", 100, 200)
	original.CustomerID = "cust-789"

	data, err := original.ToJSON()
	if err != nil {
		t.Fatalf("ToJSON() failed: %v", err)
	}

	restored, err := FromJSON(data)
	if err != nil {
		t.Fatalf("FromJSON() failed: %v", err)
	}

	if restored.EventID != original.EventID {
		t.Errorf("EventID = %s, want %s", restored.EventID, original.EventID)
	}
	if restored.OrgID != original.OrgID {
		t.Errorf("OrgID = %s, want %s", restored.OrgID, original.OrgID)
	}
	if restored.InputTokens != original.InputTokens {
		t.Errorf("InputTokens = %d, want %d", restored.InputTokens, original.InputTokens)
	}
}

func TestUsageEventMetadata(t *testing.T) {
	event := NewUsageEvent("org-123", "user-456", "llm_completion", "gpt-4", "api", 100, 200)

	if event.Metadata == nil {
		t.Error("Metadata should be initialized")
	}

	event.Metadata["key1"] = "value1"
	event.Metadata["key2"] = "value2"

	if len(event.Metadata) != 2 {
		t.Errorf("Metadata length = %d, want 2", len(event.Metadata))
	}

	data, _ := event.ToJSON()
	restored, _ := FromJSON(data)

	if restored.Metadata["key1"] != "value1" {
		t.Errorf("Metadata key1 = %s, want value1", restored.Metadata["key1"])
	}
}

func TestBalanceUpdate(t *testing.T) {
	update := &BalanceUpdate{
		OrgID:       "org-123",
		UserID:      "user-456",
		Delta:       100.5,
		NewBalance:  500.75,
		TimestampMs: 1234567890,
	}

	if update.OrgID != "org-123" {
		t.Errorf("OrgID = %s, want org-123", update.OrgID)
	}
	if update.Delta != 100.5 {
		t.Errorf("Delta = %f, want 100.5", update.Delta)
	}
	if update.NewBalance != 500.75 {
		t.Errorf("NewBalance = %f, want 500.75", update.NewBalance)
	}
}

func TestIngestRequestToUsageEvent(t *testing.T) {
	req := &IngestRequest{
		OrgID:        "org-123",
		CustomerID:   "cust-456",
		UserID:       "user-789",
		EventType:    "llm_completion",
		Model:        "gpt-4",
		InputTokens:  100,
		OutputTokens: 200,
		Service:      "api",
	}

	event := req.ToUsageEvent()

	if event.OrgID != req.OrgID {
		t.Errorf("OrgID = %s, want %s", event.OrgID, req.OrgID)
	}
	if event.EventID == "" {
		t.Error("Expected non-empty EventID")
	}
	if event.Status != "success" {
		t.Errorf("Status = %s, want success", event.Status)
	}
	if event.TimestampMs == 0 {
		t.Error("Expected non-zero timestamp")
	}
}

func TestIngestRequestWithEventID(t *testing.T) {
	req := &IngestRequest{
		EventID:      "custom-event-id",
		OrgID:        "org-123",
		CustomerID:   "cust-456",
		UserID:       "user-789",
		EventType:    "llm_completion",
		Model:        "gpt-4",
		InputTokens:  100,
		OutputTokens: 200,
	}

	event := req.ToUsageEvent()

	if event.EventID != "custom-event-id" {
		t.Errorf("EventID = %s, want custom-event-id", event.EventID)
	}
}

