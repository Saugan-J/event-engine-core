package service

import (
	"context"
	"time"

	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/pkg/logger"
)

// BillingService handles real-time billing processing (Hot Path - Layer 3)
// Responsibilities:
// - Idempotency checks via Redis SETNX
// - Real-time counter updates via INCRBYFLOAT
// - Publishing balance updates via Redis Pub/Sub
type BillingService struct {
	cache    CacheInterface
	postgres PostgresInterface
	log      *logger.Logger
}

// NewBillingService creates a new billing service
func NewBillingService(cache CacheInterface, postgres PostgresInterface, log *logger.Logger) *BillingService {
	return &BillingService{
		cache:    cache,
		postgres: postgres,
		log:      log.WithService("billing-service"),
	}
}

// ProcessEvent processes a single event through the Hot Path
// 1. Check idempotency (prevent double-counting)
// 2. Update real-time counter in Redis
// 3. Publish balance update for WebSocket delivery
func (s *BillingService) ProcessEvent(ctx context.Context, event *models.UsageEvent) error {
	// Step 1: Idempotency check using Redis SETNX
	isNew, err := s.cache.CheckAndSetIdempotency(ctx, event.EventID)
	if err != nil {
		s.log.Errorw("idempotency check failed", "event_id", event.EventID, "error", err)
		return err
	}

	if !isNew {
		// Duplicate event - skip processing
		s.log.Debugw("skipping duplicate event", "event_id", event.EventID)
		return models.ErrDuplicateEvent
	}

	// Step 2: Update real-time counter using INCRBYFLOAT
	// Calculate total tokens for billing
	totalTokens := float64(event.InputTokens + event.OutputTokens)
	newBalance, err := s.cache.IncrementUsage(ctx, event.OrgID, totalTokens)
	if err != nil {
		s.log.Errorw("failed to update usage counter", "event_id", event.EventID, "error", err)
		return err
	}

	// Also update user-level counter
	_, err = s.cache.IncrementUserUsage(ctx, event.OrgID, event.UserID, totalTokens)
	if err != nil {
		s.log.Warnw("failed to update user usage counter", "event_id", event.EventID, "error", err)
		// Non-fatal - continue processing
	}

	// Step 3: Publish balance update for WebSocket delivery
	update := &models.BalanceUpdate{
		OrgID:       event.OrgID,
		UserID:      event.UserID,
		Delta:       totalTokens,
		NewBalance:  newBalance,
		TimestampMs: time.Now().UnixMilli(),
	}

	if err := s.cache.PublishBalanceUpdate(ctx, update); err != nil {
		s.log.Warnw("failed to publish balance update", "event_id", event.EventID, "error", err)
		// Non-fatal - event was processed, just notification failed
	}

	s.log.Debugw("event processed",
		"event_id", event.EventID,
		"org_id", event.OrgID,
		"input_tokens", event.InputTokens,
		"output_tokens", event.OutputTokens,
		"total_tokens", totalTokens,
		"new_balance", newBalance,
	)

	return nil
}

// GetCurrentBalance retrieves the current balance for an organization
func (s *BillingService) GetCurrentBalance(ctx context.Context, orgID string) (float64, error) {
	return s.cache.GetUsage(ctx, orgID)
}

// ReconcileBalance reconciles Redis balance with ClickHouse data
// Should be run periodically to ensure consistency
func (s *BillingService) ReconcileBalance(ctx context.Context, orgID string, clickhouseTotal float64) error {
	// Get current Redis balance
	redisBalance, err := s.cache.GetUsage(ctx, orgID)
	if err != nil {
		return err
	}

	// Log any discrepancy
	if redisBalance != clickhouseTotal {
		s.log.Warnw("balance discrepancy detected",
			"org_id", orgID,
			"redis_balance", redisBalance,
			"clickhouse_balance", clickhouseTotal,
			"difference", redisBalance-clickhouseTotal,
		)
	}

	return nil
}
