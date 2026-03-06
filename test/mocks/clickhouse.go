package mocks

import (
	"context"
	"sync"
	"time"

	"github.com/pente-ai/event-engine/internal/db"
	"github.com/pente-ai/event-engine/internal/models"
)

// MockClickHouseDB is a mock implementation of ClickHouseDB for testing
type MockClickHouseDB struct {
	mu             sync.Mutex
	events         []*models.UsageEvent
	batches        [][]*models.UsageEvent
	insertCount    int
	queryResults   []interface{}
	shouldFailNext bool
}

// NewMockClickHouseDB creates a new mock ClickHouse database
func NewMockClickHouseDB() *MockClickHouseDB {
	return &MockClickHouseDB{
		events:  make([]*models.UsageEvent, 0),
		batches: make([][]*models.UsageEvent, 0),
	}
}

// InsertEvent inserts a single event (mock)
func (m *MockClickHouseDB) InsertEvent(ctx context.Context, event *models.UsageEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return models.ErrDatabaseError
	}
	
	m.events = append(m.events, event)
	m.insertCount++
	return nil
}

// InsertBatch inserts multiple events (mock)
func (m *MockClickHouseDB) InsertBatch(ctx context.Context, events []*models.UsageEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return models.ErrDatabaseError
	}
	
	if len(events) == 0 {
		return nil
	}
	
	batch := make([]*models.UsageEvent, len(events))
	copy(batch, events)
	
	m.batches = append(m.batches, batch)
	m.events = append(m.events, events...)
	m.insertCount++
	return nil
}

// InsertEventBatch is an alias for InsertBatch to match the ClickHouse interface
func (m *MockClickHouseDB) InsertEventBatch(ctx context.Context, events []*models.UsageEvent) error {
	return m.InsertBatch(ctx, events)
}

// GetDailyUsageByOrg returns daily usage (mock)
func (m *MockClickHouseDB) GetDailyUsageByOrg(ctx context.Context, orgID string, startDate, endDate time.Time) ([]*db.UsageAggregate, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return nil, models.ErrDatabaseError
	}
	
	// Return empty slice or mock data
	return []*db.UsageAggregate{}, nil
}

// GetTotalUsageByOrg returns total usage for an org (mock)
func (m *MockClickHouseDB) GetTotalUsageByOrg(ctx context.Context, orgID string) (float64, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return 0, 0, models.ErrDatabaseError
	}
	
	return 100.0, 10, nil
}

// GetTotalTokensByUser returns total tokens for a user (mock)
func (m *MockClickHouseDB) GetTotalTokensByUser(ctx context.Context, orgID, customerID, userID string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return 0, models.ErrDatabaseError
	}
	
	return 1000, nil
}

// GetTotalTokensByCustomer returns tokens by user for a customer (mock)
func (m *MockClickHouseDB) GetTotalTokensByCustomer(ctx context.Context, orgID, customerID string) (map[string]int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return nil, models.ErrDatabaseError
	}
	
	return map[string]int64{"user1": 500, "user2": 500}, nil
}

// GetUserEventCount returns event count for a user (mock)
func (m *MockClickHouseDB) GetUserEventCount(ctx context.Context, orgID, customerID, userID string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return 0, models.ErrDatabaseError
	}
	
	return 50, nil
}

// GetUserTotalCost returns total cost for a user (mock)
func (m *MockClickHouseDB) GetUserTotalCost(ctx context.Context, orgID, customerID, userID string) (float64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return 0, models.ErrDatabaseError
	}
	
	return 25.50, nil
}

// GetUserErrorRate returns error rate for a user (mock)
func (m *MockClickHouseDB) GetUserErrorRate(ctx context.Context, orgID, customerID, userID string) (float64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return 0, models.ErrDatabaseError
	}
	
	return 2.5, nil
}

// Query executes a query (mock)
func (m *MockClickHouseDB) Query(ctx context.Context, query string, args ...interface{}) (interface{}, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return nil, models.ErrDatabaseError
	}
	
	return m.queryResults, nil
}

// GetEvents returns all stored events
func (m *MockClickHouseDB) GetEvents(ctx context.Context, orgID string, limit int) ([]*models.UsageEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	result := make([]*models.UsageEvent, 0)
	for _, event := range m.events {
		if event.OrgID == orgID {
			result = append(result, event)
			if len(result) >= limit {
				break
			}
		}
	}
	return result, nil
}

// Close closes the connection (mock)
func (m *MockClickHouseDB) Close() error {
	return nil
}

// Helper methods for testing

func (m *MockClickHouseDB) InsertBatchCallCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.batches)
}

func (m *MockClickHouseDB) LastInsertedBatch() []*models.UsageEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.batches) == 0 {
		return nil
	}
	return m.batches[len(m.batches)-1]
}

func (m *MockClickHouseDB) AllEvents() []*models.UsageEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make([]*models.UsageEvent, len(m.events))
	copy(result, m.events)
	return result
}

func (m *MockClickHouseDB) AddEvents(events []*models.UsageEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, events...)
}

func (m *MockClickHouseDB) SetQueryResults(results []interface{}) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queryResults = results
}

func (m *MockClickHouseDB) SetShouldFail(fail bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.shouldFailNext = fail
}

func (m *MockClickHouseDB) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = make([]*models.UsageEvent, 0)
	m.batches = make([][]*models.UsageEvent, 0)
	m.insertCount = 0
	m.queryResults = nil
	m.shouldFailNext = false
}
