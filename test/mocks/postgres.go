package mocks

import (
	"context"
	"sync"
)

// MockPostgresDB is a mock implementation of PostgresDB for testing
type MockPostgresDB struct {
	mu             sync.Mutex
	data           map[string]interface{}
	queryCount     int
	shouldFailNext bool
}

// NewMockPostgresDB creates a new mock Postgres database
func NewMockPostgresDB() *MockPostgresDB {
	return &MockPostgresDB{
		data: make(map[string]interface{}),
	}
}

// Query executes a query (mock)
func (m *MockPostgresDB) Query(ctx context.Context, query string, args ...interface{}) (interface{}, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	m.queryCount++
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return nil, mockError("postgres error")
	}
	
	return make([]map[string]interface{}, 0), nil
}

// Exec executes a command (mock)
func (m *MockPostgresDB) Exec(ctx context.Context, query string, args ...interface{}) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return mockError("postgres error")
	}
	
	return nil
}

// GetOrganization retrieves an organization by ID (mock)
func (m *MockPostgresDB) GetOrganization(ctx context.Context, orgID string) (map[string]interface{}, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return nil, mockError("postgres error")
	}
	
	if org, ok := m.data[orgID]; ok {
		return org.(map[string]interface{}), nil
	}
	
	return map[string]interface{}{
		"id":   orgID,
		"name": "Test Organization",
	}, nil
}

// Close closes the connection (mock)
func (m *MockPostgresDB) Close() error {
	return nil
}

// Ping checks the connection
func (m *MockPostgresDB) Ping(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return mockError("postgres error")
	}
	
	return nil
}

// Helper methods for testing

func (m *MockPostgresDB) SetData(key string, value interface{}) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = value
}

func (m *MockPostgresDB) GetData(key string) (interface{}, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	val, ok := m.data[key]
	return val, ok
}

func (m *MockPostgresDB) QueryCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.queryCount
}

func (m *MockPostgresDB) SetShouldFail(fail bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.shouldFailNext = fail
}

func (m *MockPostgresDB) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data = make(map[string]interface{})
	m.queryCount = 0
	m.shouldFailNext = false
}

// mockError creates a mock error
func mockError(msg string) error {
	return &MockError{message: msg}
}

// MockError is a simple error implementation
type MockError struct {
	message string
}

func (e *MockError) Error() string {
	return e.message
}
