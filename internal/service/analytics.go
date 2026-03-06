package service

import (
	"context"
	"sync"
	"time"

	"github.com/pente-ai/event-engine/internal/db"
	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/pkg/logger"
)

// AnalyticsService handles event batching and storage (Cold Path - Layer 4)
// Responsibilities:
// - Accumulate events in memory (50k batch size)
// - Flush batches to ClickHouse
// - Time-based flush for partial batches
type AnalyticsService struct {
	clickhouse   ClickHouseInterface
	log          *logger.Logger
	batchSize    int
	batchTimeout time.Duration

	// Batch management
	mu           sync.Mutex
	currentBatch []*models.UsageEvent
	lastFlush    time.Time
	flushChan    chan struct{}
}

// NewAnalyticsService creates a new analytics service
func NewAnalyticsService(clickhouse ClickHouseInterface, batchSize int, batchTimeout time.Duration, log *logger.Logger) *AnalyticsService {
	svc := &AnalyticsService{
		clickhouse:   clickhouse,
		log:          log.WithService("analytics-service"),
		batchSize:    batchSize,
		batchTimeout: batchTimeout,
		currentBatch: make([]*models.UsageEvent, 0, batchSize),
		lastFlush:    time.Now(),
		flushChan:    make(chan struct{}, 1),
	}

	return svc
}

// Start begins the background batch flusher
func (s *AnalyticsService) Start(ctx context.Context) {
	go s.batchFlusher(ctx)
}

// batchFlusher runs in the background and flushes batches periodically
func (s *AnalyticsService) batchFlusher(ctx context.Context) {
	ticker := time.NewTicker(s.batchTimeout)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			// Final flush on shutdown
			s.Flush(context.Background())
			return
		case <-ticker.C:
			s.flushIfNeeded(ctx)
		case <-s.flushChan:
			s.Flush(ctx)
		}
	}
}

// flushIfNeeded checks if a flush is needed based on time
func (s *AnalyticsService) flushIfNeeded(ctx context.Context) {
	s.mu.Lock()
	shouldFlush := len(s.currentBatch) > 0 && time.Since(s.lastFlush) >= s.batchTimeout
	s.mu.Unlock()

	if shouldFlush {
		s.Flush(ctx)
	}
}

// AddEvent adds an event to the current batch
// Triggers a flush if batch size is reached
func (s *AnalyticsService) AddEvent(ctx context.Context, event *models.UsageEvent) error {
	s.mu.Lock()
	s.currentBatch = append(s.currentBatch, event)
	batchLen := len(s.currentBatch)
	s.mu.Unlock()

	// Trigger flush if batch size reached
	if batchLen >= s.batchSize {
		select {
		case s.flushChan <- struct{}{}:
		default:
			// Flush already pending
		}
	}

	return nil
}

// AddEvents adds multiple events to the current batch
func (s *AnalyticsService) AddEvents(ctx context.Context, events []*models.UsageEvent) error {
	s.mu.Lock()
	s.currentBatch = append(s.currentBatch, events...)
	batchLen := len(s.currentBatch)
	s.mu.Unlock()

	// Trigger flush if batch size reached
	if batchLen >= s.batchSize {
		select {
		case s.flushChan <- struct{}{}:
		default:
		}
	}

	return nil
}

// Flush writes the current batch to ClickHouse
func (s *AnalyticsService) Flush(ctx context.Context) error {
	s.mu.Lock()
	if len(s.currentBatch) == 0 {
		s.mu.Unlock()
		return nil
	}

	// Swap batch
	batch := s.currentBatch
	s.currentBatch = make([]*models.UsageEvent, 0, s.batchSize)
	s.lastFlush = time.Now()
	s.mu.Unlock()

	// Insert batch into ClickHouse
	startTime := time.Now()
	if err := s.clickhouse.InsertEventBatch(ctx, batch); err != nil {
		s.log.Errorw("failed to flush batch to clickhouse",
			"batch_size", len(batch),
			"error", err,
		)
		// Put events back in batch for retry
		s.mu.Lock()
		s.currentBatch = append(batch, s.currentBatch...)
		s.mu.Unlock()
		return err
	}

	s.log.Infow("batch flushed to clickhouse",
		"batch_size", len(batch),
		"duration_ms", time.Since(startTime).Milliseconds(),
	)

	return nil
}

// GetBatchStats returns current batch statistics
func (s *AnalyticsService) GetBatchStats() (currentSize int, timeSinceFlush time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.currentBatch), time.Since(s.lastFlush)
}

// GetDailyUsage retrieves daily usage aggregates from ClickHouse
func (s *AnalyticsService) GetDailyUsage(ctx context.Context, orgID string, days int) ([]*db.UsageAggregate, error) {
	endDate := time.Now()
	startDate := endDate.AddDate(0, 0, -days)
	return s.clickhouse.GetDailyUsageByOrg(ctx, orgID, startDate, endDate)
}

// GetTotalUsage retrieves total usage for an organization
func (s *AnalyticsService) GetTotalUsage(ctx context.Context, orgID string) (float64, int64, error) {
	return s.clickhouse.GetTotalUsageByOrg(ctx, orgID)
}

// GetTotalTokensByUser retrieves total tokens for a user scoped to org and customer
func (s *AnalyticsService) GetTotalTokensByUser(ctx context.Context, orgID, customerID, userID string) (int64, error) {
	return s.clickhouse.GetTotalTokensByUser(ctx, orgID, customerID, userID)
}

// GetTotalTokensByCustomer retrieves total tokens for all users under a customer scoped to org
func (s *AnalyticsService) GetTotalTokensByCustomer(ctx context.Context, orgID, customerID string) (map[string]int64, error) {
	return s.clickhouse.GetTotalTokensByCustomer(ctx, orgID, customerID)
}

// GetUserEventCount retrieves total event count for a user scoped to org and customer
func (s *AnalyticsService) GetUserEventCount(ctx context.Context, orgID, customerID, userID string) (int64, error) {
	return s.clickhouse.GetUserEventCount(ctx, orgID, customerID, userID)
}

// GetUserTotalCost retrieves total cost sum for a user scoped to org and customer
func (s *AnalyticsService) GetUserTotalCost(ctx context.Context, orgID, customerID, userID string) (float64, error) {
	return s.clickhouse.GetUserTotalCost(ctx, orgID, customerID, userID)
}

// GetUserErrorRate retrieves error rate percentage for a user scoped to org and customer
func (s *AnalyticsService) GetUserErrorRate(ctx context.Context, orgID, customerID, userID string) (float64, error) {
	return s.clickhouse.GetUserErrorRate(ctx, orgID, customerID, userID)
}
