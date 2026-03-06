package db

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/pkg/logger"
)

// ClickHouseDB handles ClickHouse operations for:
// - Raw event storage
// - Analytical queries
// - Audit trail
type ClickHouseDB struct {
	conn driver.Conn
	log  *logger.Logger
}

// NewClickHouseDB creates a new ClickHouse connection
func NewClickHouseDB(addr, database string, log *logger.Logger) (*ClickHouseDB, error) {
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{addr},
		Auth: clickhouse.Auth{
			Database: database,
		},
		Settings: clickhouse.Settings{
			"max_execution_time": 60,
		},
		Compression: &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		},
		DialTimeout:     5 * time.Second,
		MaxOpenConns:    100, // Increased from 50 for parallel workers
		MaxIdleConns:    50,  // Increased from 25 to match workers
		ConnMaxLifetime: time.Hour,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to connect to clickhouse: %w", err)
	}

	// Test connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := conn.Ping(ctx); err != nil {
		return nil, fmt.Errorf("clickhouse ping failed: %w", err)
	}

	return &ClickHouseDB{
		conn: conn,
		log:  log.WithService("clickhouse"),
	}, nil
}

// Conn returns the underlying ClickHouse connection
func (c *ClickHouseDB) Conn() driver.Conn {
	return c.conn
}

// CustomerUsageMetrics represents aggregated usage metrics for a customer
type CustomerUsageMetrics struct {
	InputTokens  int64
	OutputTokens int64
	APICalls     uint64
	CachedTokens int64
}

// ModelUsage represents token usage for a specific model
type ModelUsage struct {
	Model  string
	Tokens int64
}

// GetCustomerUsageMetrics aggregates total usage for a customer from ClickHouse scoped to org
func (c *ClickHouseDB) GetCustomerUsageMetrics(ctx context.Context, orgID, customerID string) (*CustomerUsageMetrics, error) {
	query := `
		SELECT
			CAST(sum(input_tokens) AS Int64) AS total_input_tokens,
			CAST(sum(output_tokens) AS Int64) AS total_output_tokens,
			count(*) AS total_api_calls,
			CAST(0 AS Int64) AS total_cached_tokens
		FROM usage_events_dedup_v
		WHERE org_id = ? AND customer_id = ?
	`

	var inputTokens, outputTokens, cachedTokens sql.NullInt64
	var apiCalls uint64

	err := c.conn.QueryRow(ctx, query, orgID, customerID).Scan(
		&inputTokens,
		&outputTokens,
		&apiCalls,
		&cachedTokens,
	)

	if err != nil {
		c.log.Errorw("failed to query customer usage metrics", "org_id", orgID, "customer_id", customerID, "error", err)
		return nil, fmt.Errorf("failed to get customer usage metrics: %w", err)
	}

	metrics := &CustomerUsageMetrics{
		InputTokens:  inputTokens.Int64,
		OutputTokens: outputTokens.Int64,
		APICalls:     apiCalls,
		CachedTokens: cachedTokens.Int64,
	}

	return metrics, nil
}

// InsertEvent inserts a single event into ClickHouse
func (c *ClickHouseDB) InsertEvent(ctx context.Context, event *models.UsageEvent) error {
	query := `
		INSERT INTO usage_events (
			event_id, org_id, customer_id, user_id, event_type, 
			model, input_tokens, output_tokens, latency, cost, status,
			service, timestamp_ms, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`

	err := c.conn.Exec(ctx, query,
		event.EventID, event.OrgID, event.CustomerID, event.UserID, event.EventType,
		event.Model, event.InputTokens, event.OutputTokens, event.Latency, event.Cost, event.Status,
		event.Service, event.TimestampMs, time.Now(),
	)
	if err != nil {
		c.log.Errorw("failed to insert event", "event_id", event.EventID, "error", err)
		return err
	}

	return nil
}

// InsertEventBatch inserts a batch of events into ClickHouse
// This is the primary method for the Cold Path (Layer 4)
// Optimized for bulk inserts of 50k+ events
func (c *ClickHouseDB) InsertEventBatch(ctx context.Context, events []*models.UsageEvent) error {
	if len(events) == 0 {
		return nil
	}

	batch, err := c.conn.PrepareBatch(ctx, `
		INSERT INTO usage_events (
			event_id, org_id, customer_id, user_id, event_type,
			model, input_tokens, output_tokens, latency, cost, status,
			service, timestamp_ms, created_at
		)
	`)
	if err != nil {
		c.log.Errorw("failed to prepare batch", "error", err)
		return err
	}

	now := time.Now()
	for _, event := range events {
		if err := batch.Append(
			event.EventID, event.OrgID, event.CustomerID, event.UserID, event.EventType,
			event.Model, event.InputTokens, event.OutputTokens, event.Latency, event.Cost, event.Status,
			event.Service, event.TimestampMs, now,
		); err != nil {
			c.log.Warnw("failed to append event to batch", "event_id", event.EventID, "error", err)
			continue
		}
	}

	if err := batch.Send(); err != nil {
		c.log.Errorw("failed to send batch", "count", len(events), "error", err)
		return err
	}

	c.log.Infow("batch inserted", "count", len(events))
	return nil
}

// UsageAggregate represents aggregated usage data
type UsageAggregate struct {
	OrgID       string    `json:"org_id"`
	EventType   string    `json:"event_type"`
	TotalAmount float64   `json:"total_amount"`
	EventCount  int64     `json:"event_count"`
	Date        time.Time `json:"date"`
}

// GetDailyUsageByOrg retrieves daily aggregated usage for an organization
func (c *ClickHouseDB) GetDailyUsageByOrg(ctx context.Context, orgID string, startDate, endDate time.Time) ([]*UsageAggregate, error) {
	query := `
		SELECT 
			org_id,
			event_type,
			sum(amount) as total_amount,
			count() as event_count,
			toDate(fromUnixTimestamp64Milli(timestamp_ms)) as date
		FROM usage_events_dedup_v
		WHERE org_id = ? 
			AND toDate(fromUnixTimestamp64Milli(timestamp_ms)) >= ?
			AND toDate(fromUnixTimestamp64Milli(timestamp_ms)) <= ?
		GROUP BY org_id, event_type, date
		ORDER BY date DESC
	`

	rows, err := c.conn.Query(ctx, query, orgID, startDate, endDate)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var aggregates []*UsageAggregate
	for rows.Next() {
		var agg UsageAggregate
		if err := rows.Scan(&agg.OrgID, &agg.EventType, &agg.TotalAmount, &agg.EventCount, &agg.Date); err != nil {
			return nil, err
		}
		aggregates = append(aggregates, &agg)
	}

	return aggregates, rows.Err()
}

// GetTotalUsageByOrg retrieves total usage for an organization
func (c *ClickHouseDB) GetTotalUsageByOrg(ctx context.Context, orgID string) (float64, int64, error) {
	query := `
		SELECT 
			sum(amount) as total_amount,
			count() as event_count
		FROM usage_events_dedup_v
		WHERE org_id = ?
	`

	var totalAmount float64
	var eventCount int64

	err := c.conn.QueryRow(ctx, query, orgID).Scan(&totalAmount, &eventCount)
	if err != nil {
		return 0, 0, err
	}

	return totalAmount, eventCount, nil
}

// GetRecentEvents retrieves recent events for an organization
func (c *ClickHouseDB) GetRecentEvents(ctx context.Context, orgID string, limit int) ([]*models.UsageEvent, error) {
	query := `
		SELECT event_id, org_id, customer_id, user_id, event_type, model, input_tokens, output_tokens,
		       latency, cost, status, service, timestamp_ms
		FROM usage_events_dedup_v
		WHERE org_id = ?
		ORDER BY timestamp_ms DESC
		LIMIT ?
	`

	rows, err := c.conn.Query(ctx, query, orgID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []*models.UsageEvent
	for rows.Next() {
		var event models.UsageEvent
		if err := rows.Scan(
			&event.EventID, &event.OrgID, &event.CustomerID, &event.UserID, &event.EventType,
			&event.Model, &event.InputTokens, &event.OutputTokens,
			&event.Latency, &event.Cost, &event.Status, &event.Service, &event.TimestampMs,
		); err != nil {
			return nil, err
		}
		events = append(events, &event)
	}

	return events, rows.Err()
}

// GetTotalTokensByUser retrieves the total input and output tokens for a specific user scoped to org and customer
func (c *ClickHouseDB) GetTotalTokensByUser(ctx context.Context, orgID, customerID, userID string) (int64, error) {
	query := `
		SELECT 
			sum(input_tokens + output_tokens) as total_tokens
		FROM usage_events_dedup_v
		WHERE org_id = ? AND customer_id = ? AND user_id = ?
	`

	var totalTokens int64

	err := c.conn.QueryRow(ctx, query, orgID, customerID, userID).Scan(&totalTokens)
	if err != nil {
		return 0, err
	}

	return totalTokens, nil
}

// GetTotalTokensByCustomer retrieves the total tokens for all users under a customer scoped to org
func (c *ClickHouseDB) GetTotalTokensByCustomer(ctx context.Context, orgID, customerID string) (map[string]int64, error) {
	query := `
		SELECT 
			user_id,
			sum(input_tokens + output_tokens) as total_tokens
		FROM usage_events_dedup_v
		WHERE org_id = ? AND customer_id = ?
		GROUP BY user_id
		ORDER BY total_tokens DESC
	`

	rows, err := c.conn.Query(ctx, query, orgID, customerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	userTokens := make(map[string]int64)
	for rows.Next() {
		var userID string
		var totalTokens int64
		if err := rows.Scan(&userID, &totalTokens); err != nil {
			return nil, err
		}
		userTokens[userID] = totalTokens
	}

	return userTokens, rows.Err()
}

// GetUserEventCount retrieves the total number of events for a specific user scoped to org and customer
func (c *ClickHouseDB) GetUserEventCount(ctx context.Context, orgID, customerID, userID string) (int64, error) {
	query := `
		SELECT count(*) as event_count
		FROM usage_events_dedup_v
		WHERE org_id = ? AND customer_id = ? AND user_id = ?
	`

	var eventCount uint64

	err := c.conn.QueryRow(ctx, query, orgID, customerID, userID).Scan(&eventCount)
	if err != nil {
		return 0, err
	}

	return int64(eventCount), nil
}

// GetUserTotalCost retrieves the sum of all costs for a specific user scoped to org and customer
func (c *ClickHouseDB) GetUserTotalCost(ctx context.Context, orgID, customerID, userID string) (float64, error) {
	query := `
		SELECT sum(toFloat64OrZero(cost)) as total_cost
		FROM usage_events_dedup_v
		WHERE org_id = ? AND customer_id = ? AND user_id = ?
	`

	var totalCost float64

	err := c.conn.QueryRow(ctx, query, orgID, customerID, userID).Scan(&totalCost)
	if err != nil {
		return 0, err
	}

	return totalCost, nil
}

// GetUserErrorRate calculates error rate as (failed events / total events) * 100 scoped to org and customer
func (c *ClickHouseDB) GetUserErrorRate(ctx context.Context, orgID, customerID, userID string) (float64, error) {
	query := `
		SELECT 
			count(*) as total_events,
			countIf(status != 'success' AND status != '') as error_events
		FROM usage_events_dedup_v 
		WHERE org_id = ? AND customer_id = ? AND user_id = ?
	`

	var totalEvents, errorEvents uint64
	err := c.conn.QueryRow(ctx, query, orgID, customerID, userID).Scan(&totalEvents, &errorEvents)
	if err != nil {
		return 0, err
	}

	if totalEvents == 0 {
		return 0, nil
	}

	return (float64(errorEvents) / float64(totalEvents)) * 100, nil
}

// GetUserTokensByModel retrieves token usage grouped by model for a specific user scoped to org and customer
func (c *ClickHouseDB) GetUserTokensByModel(ctx context.Context, orgID, customerID, userID string) ([]ModelUsage, error) {
	query := `
		SELECT 
			model,
			sum(input_tokens + output_tokens) as total_tokens
		FROM usage_events_dedup_v
		WHERE org_id = ? AND customer_id = ? AND user_id = ?
		GROUP BY model
		ORDER BY total_tokens DESC
	`

	rows, err := c.conn.Query(ctx, query, orgID, customerID, userID)
	if err != nil {
		c.log.Errorw("failed to query user tokens by model", "org_id", orgID, "customer_id", customerID, "user_id", userID, "error", err)
		return nil, fmt.Errorf("failed to get user tokens by model: %w", err)
	}
	defer rows.Close()

	var usages []ModelUsage
	for rows.Next() {
		var usage ModelUsage
		if err := rows.Scan(&usage.Model, &usage.Tokens); err != nil {
			c.log.Warnw("failed to scan model usage row", "error", err)
			continue
		}
		usages = append(usages, usage)
	}

	if err := rows.Err(); err != nil {
		c.log.Errorw("error iterating model usage rows", "error", err)
		return nil, fmt.Errorf("error reading model usage rows: %w", err)
	}

	return usages, nil
}

// Close closes the ClickHouse connection
func (c *ClickHouseDB) Close() error {
	return c.conn.Close()
}

// Ping checks ClickHouse connectivity
func (c *ClickHouseDB) Ping(ctx context.Context) error {
	return c.conn.Ping(ctx)
}

// Query executes a generic query and returns the result
// This method satisfies the ClickHouseInterface requirement
func (c *ClickHouseDB) Query(ctx context.Context, query string, args ...interface{}) (interface{}, error) {
	rows, err := c.conn.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var results []map[string]interface{}
	for rows.Next() {
		// For generic queries, return raw results
		// Specific implementations should use typed methods
		result := make(map[string]interface{})
		results = append(results, result)
	}
	return results, nil
}

// GetEventsByOrganization retrieves events for a specific organization with pagination and optional time range and model filtering
func (c *ClickHouseDB) GetEventsByOrganization(ctx context.Context, orgID string, limit, offset int, startTime, endTime *time.Time, model string) ([]*models.UsageEvent, error) {
	query := `
		    SELECT event_id, org_id, customer_id, user_id, event_type, model, input_tokens, output_tokens,
			    latency, cost, status, service, timestamp_ms
		FROM usage_events_dedup_v
		WHERE org_id = ?
	`
	args := []interface{}{orgID}

	// Add time range filters if provided
	if startTime != nil {
		query += ` AND timestamp_ms >= ?`
		args = append(args, startTime.UnixMilli())
	}
	if endTime != nil {
		query += ` AND timestamp_ms <= ?`
		args = append(args, endTime.UnixMilli())
	}

	// Add model filter if provided
	if model != "" {
		query += ` AND model = ?`
		args = append(args, model)
	}

	query += `
		ORDER BY timestamp_ms DESC
		LIMIT ? OFFSET ?
	`
	args = append(args, limit, offset)

	rows, err := c.conn.Query(ctx, query, args...)
	if err != nil {
		c.log.Errorw("failed to query organization events", "org_id", orgID, "error", err)
		return nil, err
	}
	defer rows.Close()

	var events []*models.UsageEvent
	for rows.Next() {
		var event models.UsageEvent
		if err := rows.Scan(
			&event.EventID, &event.OrgID, &event.CustomerID, &event.UserID, &event.EventType,
			&event.Model, &event.InputTokens, &event.OutputTokens,
			&event.Latency, &event.Cost, &event.Status, &event.Service, &event.TimestampMs,
		); err != nil {
			c.log.Warnw("failed to scan event row", "error", err)
			continue
		}
		events = append(events, &event)
	}

	return events, rows.Err()
}

// GetEventsByUser retrieves events for a specific user in an organization with pagination and optional filters
func (c *ClickHouseDB) GetEventsByUser(ctx context.Context, orgID, userID, customerID string, limit, offset int, startTime, endTime *time.Time, model string) ([]*models.UsageEvent, error) {
	query := `
		SELECT event_id, org_id, customer_id, user_id, event_type, model, input_tokens, output_tokens,
		       latency, cost, status, service, timestamp_ms
		FROM usage_events_dedup_v
		WHERE org_id = ? AND user_id = ?
	`
	args := []interface{}{orgID, userID}

	// Add customer filter when provided to disambiguate shared user IDs
	if customerID != "" {
		query += ` AND customer_id = ?`
		args = append(args, customerID)
	}

	// Add time range filters if provided
	if startTime != nil {
		query += ` AND timestamp_ms >= ?`
		args = append(args, startTime.UnixMilli())
	}
	if endTime != nil {
		query += ` AND timestamp_ms <= ?`
		args = append(args, endTime.UnixMilli())
	}

	// Add model filter if provided
	if model != "" {
		query += ` AND model = ?`
		args = append(args, model)
	}

	query += `
		ORDER BY timestamp_ms DESC
		LIMIT ? OFFSET ?
	`
	args = append(args, limit, offset)

	rows, err := c.conn.Query(ctx, query, args...)
	if err != nil {
		c.log.Errorw("failed to query user events", "org_id", orgID, "user_id", userID, "error", err)
		return nil, err
	}
	defer rows.Close()

	var events []*models.UsageEvent
	for rows.Next() {
		var event models.UsageEvent
		if err := rows.Scan(
			&event.EventID, &event.OrgID, &event.CustomerID, &event.UserID, &event.EventType,
			&event.Model, &event.InputTokens, &event.OutputTokens,
			&event.Latency, &event.Cost, &event.Status, &event.Service, &event.TimestampMs,
		); err != nil {
			c.log.Warnw("failed to scan event row", "error", err)
			continue
		}
		events = append(events, &event)
	}

	return events, rows.Err()
}
