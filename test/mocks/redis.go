package mocks

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/pente-ai/event-engine/internal/models"
)

// MockRedisCache is a mock implementation of RedisCache for testing
type MockRedisCache struct {
	mu              sync.Mutex
	idempotencyKeys map[string]bool
	usageCounters   map[string]float64
	userCounters    map[string]map[string]float64 // org_id -> user_id -> usage
	balanceUpdates  []*models.BalanceUpdate
	data            map[string]string              // generic key-value storage
	shouldFailNext  bool
}

// NewMockRedisCache creates a new mock Redis cache
func NewMockRedisCache() *MockRedisCache {
	return &MockRedisCache{
		idempotencyKeys: make(map[string]bool),
		usageCounters:   make(map[string]float64),
		userCounters:    make(map[string]map[string]float64),
		balanceUpdates:  make([]*models.BalanceUpdate, 0),
		data:            make(map[string]string),
	}
}

// CheckAndSetIdempotency checks if an event has been processed
func (m *MockRedisCache) CheckAndSetIdempotency(ctx context.Context, eventID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return false, fmt.Errorf("redis error")
	}
	
	if m.idempotencyKeys[eventID] {
		return false, nil // Already exists
	}
	
	m.idempotencyKeys[eventID] = true
	return true, nil // New key
}

// IncrementUsage increments the usage counter for an organization
func (m *MockRedisCache) IncrementUsage(ctx context.Context, orgID string, delta float64) (float64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return 0, fmt.Errorf("redis error")
	}
	
	m.usageCounters[orgID] += delta
	return m.usageCounters[orgID], nil
}

// IncrementUserUsage increments the usage counter for a user
func (m *MockRedisCache) IncrementUserUsage(ctx context.Context, orgID, userID string, delta float64) (float64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return 0, fmt.Errorf("redis error")
	}
	
	if m.userCounters[orgID] == nil {
		m.userCounters[orgID] = make(map[string]float64)
	}
	
	m.userCounters[orgID][userID] += delta
	return m.userCounters[orgID][userID], nil
}

// GetUsage retrieves the current usage counter
func (m *MockRedisCache) GetUsage(ctx context.Context, orgID string) (float64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return 0, fmt.Errorf("redis error")
	}
	
	return m.usageCounters[orgID], nil
}

// GetUserUsage retrieves the usage counter for a user
func (m *MockRedisCache) GetUserUsage(ctx context.Context, orgID, userID string) (float64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return 0, fmt.Errorf("redis error")
	}
	
	if m.userCounters[orgID] == nil {
		return 0, nil
	}
	
	return m.userCounters[orgID][userID], nil
}

// PublishBalanceUpdate publishes a balance update
func (m *MockRedisCache) PublishBalanceUpdate(ctx context.Context, update *models.BalanceUpdate) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return fmt.Errorf("redis error")
	}
	
	m.balanceUpdates = append(m.balanceUpdates, update)
	return nil
}

// Ping checks the connection
func (m *MockRedisCache) Ping(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return fmt.Errorf("redis error")
	}
	
	return nil
}

// Close closes the connection (mock)
func (m *MockRedisCache) Close() error {
	return nil
}

// Helper methods for testing

func (m *MockRedisCache) HasIdempotencyKey(eventID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.idempotencyKeys[eventID]
}

func (m *MockRedisCache) GetUsageCounter(orgID string) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.usageCounters[orgID]
}

func (m *MockRedisCache) SetUsageCounter(orgID string, value float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.usageCounters[orgID] = value
}

func (m *MockRedisCache) GetUserUsageCounter(orgID, userID string) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.userCounters[orgID] == nil {
		return 0
	}
	return m.userCounters[orgID][userID]
}

func (m *MockRedisCache) GetPublishedBalanceUpdates() []*models.BalanceUpdate {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make([]*models.BalanceUpdate, len(m.balanceUpdates))
	copy(result, m.balanceUpdates)
	return result
}

func (m *MockRedisCache) SetShouldFail(fail bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.shouldFailNext = fail
}

func (m *MockRedisCache) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.idempotencyKeys = make(map[string]bool)
	m.usageCounters = make(map[string]float64)
	m.userCounters = make(map[string]map[string]float64)
	m.balanceUpdates = make([]*models.BalanceUpdate, 0)
	m.shouldFailNext = false
}

// Set sets a key-value pair with expiration
func (m *MockRedisCache) Set(ctx context.Context, key string, value interface{}, expiration time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return fmt.Errorf("redis error")
	}
	
	// Store the value in the data map
	m.data[key] = fmt.Sprint(value)
	return nil
}

// Get retrieves a value by key
func (m *MockRedisCache) Get(ctx context.Context, key string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return "", fmt.Errorf("redis error")
	}
	
	// Return the stored value
	if val, ok := m.data[key]; ok {
		return val, nil
	}
	return "", nil
}
