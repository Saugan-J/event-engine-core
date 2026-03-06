package models

import (
	"time"

	json "github.com/goccy/go-json"
	"github.com/google/uuid"
)

// UsageEvent represents a billable event in the system
type UsageEvent struct {
	EventID      string            `json:"event_id"`
	OrgID        string            `json:"org_id"`
	CustomerID   string            `json:"customer_id"`
	UserID       string            `json:"user_id"`
	EventType    string            `json:"event_type"`
	Model        string            `json:"model"`
	InputTokens  int32             `json:"input_tokens"`
	OutputTokens int32             `json:"output_tokens"`
	Amount       float64           `json:"amount"`
	Unit         string            `json:"unit"`
	Latency      string            `json:"latency"`
	Cost         string            `json:"cost"`
	Status       string            `json:"status"`
	Service      string            `json:"service"`
	TimestampMs  int64             `json:"timestamp_ms"`
	Metadata     map[string]string `json:"metadata,omitempty"`
}

// NewUsageEvent creates a new usage event with generated ID and timestamp
func NewUsageEvent(orgID, userID, eventType, model, service string, inputTokens, outputTokens int32) *UsageEvent {
	return &UsageEvent{
		EventID:      uuid.New().String(),
		OrgID:        orgID,
		UserID:       userID,
		EventType:    eventType,
		Model:        model,
		InputTokens:  inputTokens,
		OutputTokens: outputTokens,
		Service:      service,
		Status:       "success",
		TimestampMs:  time.Now().UnixMilli(),
		Metadata:     make(map[string]string),
	}
}

// Validate validates the event fields
func (e *UsageEvent) Validate() error {
	if e.EventID == "" {
		return ErrMissingEventID
	}
	if e.OrgID == "" {
		return ErrMissingOrgID
	}
	if e.CustomerID == "" {
		return ErrMissingCustomerID
	}
	if e.UserID == "" {
		return ErrMissingUserID
	}
	if e.EventType == "" {
		return ErrMissingEventType
	}
	if e.Model == "" {
		return ErrMissingModel
	}
	if e.InputTokens < 0 {
		return ErrInvalidTokens
	}
	if e.OutputTokens < 0 {
		return ErrInvalidTokens
	}
	return nil
}

// ToJSON serializes the event to JSON bytes
func (e *UsageEvent) ToJSON() ([]byte, error) {
	return json.Marshal(e)
}

// FromJSON deserializes JSON bytes to an event
func FromJSON(data []byte) (*UsageEvent, error) {
	var event UsageEvent
	if err := json.Unmarshal(data, &event); err != nil {
		return nil, err
	}
	return &event, nil
}

// BalanceUpdate represents a real-time balance notification
type BalanceUpdate struct {
	OrgID       string  `json:"org_id"`
	UserID      string  `json:"user_id"`
	Delta       float64 `json:"delta"`
	NewBalance  float64 `json:"new_balance"`
	TimestampMs int64   `json:"timestamp_ms"`
}

// IngestRequest represents an incoming event request
type IngestRequest struct {
	EventID      string            `json:"event_id,omitempty"`
	OrgID        string            `json:"org_id"`
	CustomerID   string            `json:"customer_id"`
	UserID       string            `json:"user_id"`
	EventType    string            `json:"event_type"`
	Model        string            `json:"model"`
	InputTokens  int32             `json:"input_tokens"`
	OutputTokens int32             `json:"output_tokens"`
	Amount       *float64          `json:"amount,omitempty"`
	Unit         string            `json:"unit,omitempty"`
	Latency      string            `json:"latency,omitempty"`
	Cost         string            `json:"cost,omitempty"`
	Status       string            `json:"status,omitempty"`
	Service      string            `json:"service,omitempty"`
	TimestampMs  *int64            `json:"timestamp_ms,omitempty"` // Optional client timestamp
	Metadata     map[string]string `json:"metadata,omitempty"`
}

// ToUsageEvent converts an ingest request to a usage event
func (r *IngestRequest) ToUsageEvent() *UsageEvent {
	eventID := r.EventID
	if eventID == "" {
		eventID = uuid.New().String()
	}

	// Use client timestamp if provided, otherwise use current time
	timestampMs := time.Now().UnixMilli()
	if r.TimestampMs != nil {
		// Basic validation: not too far in future/past (within 24 hours)
		now := time.Now().UnixMilli()
		if *r.TimestampMs > now-86400000 && *r.TimestampMs < now+3600000 {
			timestampMs = *r.TimestampMs
		}
	}

	// Set defaults for optional fields
	status := r.Status
	if status == "" {
		status = "success"
	}

	// Derive amount: use explicit amount if provided, otherwise sum of tokens
	amount := float64(r.InputTokens + r.OutputTokens)
	if r.Amount != nil {
		amount = *r.Amount
	}

	// Derive unit: use explicit unit if provided, default to "tokens"
	unit := r.Unit
	if unit == "" {
		unit = "tokens"
	}

	return &UsageEvent{
		EventID:      eventID,
		OrgID:        r.OrgID,
		CustomerID:   r.CustomerID,
		UserID:       r.UserID,
		EventType:    r.EventType,
		Model:        r.Model,
		InputTokens:  r.InputTokens,
		OutputTokens: r.OutputTokens,
		Amount:       amount,
		Unit:         unit,
		Latency:      r.Latency,
		Cost:         r.Cost,
		Status:       status,
		Service:      r.Service,
		TimestampMs:  timestampMs,
		Metadata:     r.Metadata,
	}
}

// IngestResponse returned by the API
type IngestResponse struct {
	Accepted bool   `json:"accepted"`
	EventID  string `json:"event_id"`
	Message  string `json:"message,omitempty"`
}

// BatchIngestRequest for bulk event ingestion
type BatchIngestRequest struct {
	Events []IngestRequest `json:"events"`
}

// BatchIngestResponse for bulk event responses
type BatchIngestResponse struct {
	Accepted int      `json:"accepted"`
	Failed   int      `json:"failed"`
	EventIDs []string `json:"event_ids"`
}
