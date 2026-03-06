package models

import "errors"

// Validation errors
var (
	ErrMissingEventID   = errors.New("event_id is required")
	ErrMissingOrgID      = errors.New("org_id is required")
	ErrMissingCustomerID = errors.New("customer_id is required")
	ErrMissingUserID     = errors.New("user_id is required")
	ErrMissingEventType = errors.New("event_type is required")
	ErrMissingModel     = errors.New("model is required")
	ErrInvalidTokens    = errors.New("tokens must be non-negative")
)

// Processing errors
var (
	ErrDuplicateEvent    = errors.New("duplicate event detected")
	ErrKafkaPublish      = errors.New("failed to publish to kafka")
	ErrInvalidAPIKey     = errors.New("invalid api key")
	ErrRateLimitExceeded = errors.New("rate limit exceeded")
	ErrKafkaError        = errors.New("kafka error")
	ErrDatabaseError     = errors.New("database error")
	ErrUnknownOrg        = errors.New("organization not found — not registered")
	ErrUnknownUser       = errors.New("user not found in organization — not registered")
)
