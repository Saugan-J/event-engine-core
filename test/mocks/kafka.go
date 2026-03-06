package mocks

import (
	"context"
	"sync"

	"github.com/segmentio/kafka-go"

	"github.com/pente-ai/event-engine/internal/models"
)

// MockKafkaProducer is a mock implementation of Kafka Producer
type MockKafkaProducer struct {
	mu              sync.Mutex
	events          []*models.UsageEvent
	shouldFailNext  bool
}

// NewMockKafkaProducer creates a new mock Kafka producer
func NewMockKafkaProducer() *MockKafkaProducer {
	return &MockKafkaProducer{
		events: make([]*models.UsageEvent, 0),
	}
}

// Publish publishes a single event (mock)
func (m *MockKafkaProducer) Publish(ctx context.Context, event *models.UsageEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return models.ErrKafkaError
	}
	
	m.events = append(m.events, event)
	return nil
}

// PublishBatch publishes multiple events (mock)
func (m *MockKafkaProducer) PublishBatch(ctx context.Context, events []*models.UsageEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.shouldFailNext {
		m.shouldFailNext = false
		return models.ErrKafkaError
	}
	
	m.events = append(m.events, events...)
	return nil
}

// Close closes the producer (mock)
func (m *MockKafkaProducer) Close() error {
	return nil
}

// Helper methods for testing

func (m *MockKafkaProducer) PublishedCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.events)
}

func (m *MockKafkaProducer) LastPublishedEvent() *models.UsageEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.events) == 0 {
		return nil
	}
	return m.events[len(m.events)-1]
}

func (m *MockKafkaProducer) AllPublishedEvents() []*models.UsageEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make([]*models.UsageEvent, len(m.events))
	copy(result, m.events)
	return result
}

func (m *MockKafkaProducer) SetShouldFail(fail bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.shouldFailNext = fail
}

func (m *MockKafkaProducer) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = make([]*models.UsageEvent, 0)
	m.shouldFailNext = false
}

// MockKafkaWriter is a mock implementation of kafka.Writer
type MockKafkaWriter struct {
	mu       sync.Mutex
	messages []kafka.Message
}

// NewMockKafkaWriter creates a new mock Kafka writer
func NewMockKafkaWriter() *MockKafkaWriter {
	return &MockKafkaWriter{
		messages: make([]kafka.Message, 0),
	}
}

// WriteMessages writes messages (mock)
func (m *MockKafkaWriter) WriteMessages(ctx context.Context, msgs ...kafka.Message) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.messages = append(m.messages, msgs...)
	return nil
}

// Stats returns writer statistics (mock)
func (m *MockKafkaWriter) Stats() kafka.WriterStats {
	return kafka.WriterStats{}
}

// Close closes the writer (mock)
func (m *MockKafkaWriter) Close() error {
	return nil
}

// Helper methods

func (m *MockKafkaWriter) MessageCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.messages)
}

func (m *MockKafkaWriter) LastMessage() kafka.Message {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.messages) == 0 {
		return kafka.Message{}
	}
	return m.messages[len(m.messages)-1]
}

func (m *MockKafkaWriter) AllMessages() []kafka.Message {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make([]kafka.Message, len(m.messages))
	copy(result, m.messages)
	return result
}

// MockKafkaReader is a mock implementation of kafka.Reader
type MockKafkaReader struct {
	mu           sync.Mutex
	messages     []kafka.Message
	currentIndex int
	commitCount  int
}

// NewMockKafkaReader creates a new mock Kafka reader
func NewMockKafkaReader() *MockKafkaReader {
	return &MockKafkaReader{
		messages: make([]kafka.Message, 0),
	}
}

// FetchMessage fetches the next message (mock)
func (m *MockKafkaReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.currentIndex >= len(m.messages) {
		// No more messages - block until context is cancelled
		<-ctx.Done()
		return kafka.Message{}, ctx.Err()
	}
	
	msg := m.messages[m.currentIndex]
	m.currentIndex++
	return msg, nil
}

// CommitMessages commits messages (mock)
func (m *MockKafkaReader) CommitMessages(ctx context.Context, msgs ...kafka.Message) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.commitCount++
	return nil
}

// Stats returns reader statistics (mock)
func (m *MockKafkaReader) Stats() kafka.ReaderStats {
	return kafka.ReaderStats{}
}

// Close closes the reader (mock)
func (m *MockKafkaReader) Close() error {
	return nil
}

// Helper methods

func (m *MockKafkaReader) AddMessage(value []byte, key []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.messages = append(m.messages, kafka.Message{
		Key:   key,
		Value: value,
	})
}

func (m *MockKafkaReader) CommitCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.commitCount
}

func (m *MockKafkaReader) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.messages = make([]kafka.Message, 0)
	m.currentIndex = 0
	m.commitCount = 0
}

// MockKafkaConsumer is a simple mock consumer
type MockKafkaConsumer struct {
	mu       sync.Mutex
	events   []*models.UsageEvent
	index    int
}

// NewMockKafkaConsumer creates a new mock consumer
func NewMockKafkaConsumer() *MockKafkaConsumer {
	return &MockKafkaConsumer{
		events: make([]*models.UsageEvent, 0),
	}
}

// Consume returns the next event
func (m *MockKafkaConsumer) Consume(ctx context.Context) (*models.UsageEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.index >= len(m.events) {
		return nil, models.ErrKafkaError
	}
	
	event := m.events[m.index]
	m.index++
	return event, nil
}

// Commit commits the consumer offset
func (m *MockKafkaConsumer) Commit(ctx context.Context) error {
	return nil
}

// Close closes the consumer
func (m *MockKafkaConsumer) Close() error {
	return nil
}

// QueueMessages adds messages to the consumer queue
func (m *MockKafkaConsumer) QueueMessages(events []*models.UsageEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, events...)
}

