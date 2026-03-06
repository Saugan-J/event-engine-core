package service

import (
	"context"
	"time"

	"github.com/pente-ai/event-engine/internal/db"
	"github.com/pente-ai/event-engine/internal/models"
)

// CacheInterface defines the interface for cache operations
type CacheInterface interface {
	CheckAndSetIdempotency(ctx context.Context, eventID string) (bool, error)
	IncrementUsage(ctx context.Context, orgID string, delta float64) (float64, error)
	IncrementUserUsage(ctx context.Context, orgID, userID string, delta float64) (float64, error)
	GetUsage(ctx context.Context, orgID string) (float64, error)
	PublishBalanceUpdate(ctx context.Context, update *models.BalanceUpdate) error
	Set(ctx context.Context, key string, value interface{}, expiration time.Duration) error
	Get(ctx context.Context, key string) (string, error)
}

// ClickHouseInterface defines the interface for ClickHouse operations
type ClickHouseInterface interface {
	InsertEventBatch(ctx context.Context, events []*models.UsageEvent) error
	GetDailyUsageByOrg(ctx context.Context, orgID string, startDate, endDate time.Time) ([]*db.UsageAggregate, error)
	GetTotalUsageByOrg(ctx context.Context, orgID string) (float64, int64, error)
	GetTotalTokensByUser(ctx context.Context, orgID, customerID, userID string) (int64, error)
	GetTotalTokensByCustomer(ctx context.Context, orgID, customerID string) (map[string]int64, error)
	GetUserEventCount(ctx context.Context, orgID, customerID, userID string) (int64, error)
	GetUserTotalCost(ctx context.Context, orgID, customerID, userID string) (float64, error)
	GetUserErrorRate(ctx context.Context, orgID, customerID, userID string) (float64, error)
	Query(ctx context.Context, query string, args ...interface{}) (interface{}, error)
}

// PostgresInterface defines the interface for Postgres operations
type PostgresInterface interface {
	Query(ctx context.Context, query string, args ...interface{}) (interface{}, error)
	Exec(ctx context.Context, query string, args ...interface{}) error
}
