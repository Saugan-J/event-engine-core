package metrics

import (
	"expvar"
	"sync/atomic"
	"time"
)

// Metrics provides application-level metrics
type Metrics struct {
	// Counters
	EventsReceived    *atomic.Int64
	EventsProcessed   *atomic.Int64
	EventsDropped     *atomic.Int64
	DuplicatesSkipped *atomic.Int64

	// Latency tracking
	IngestLatencyMs *atomic.Int64
	ProcessLatencyMs *atomic.Int64

	// Batch metrics
	BatchesFlushed *atomic.Int64
	BatchSize      *atomic.Int64

	// Errors
	KafkaErrors   *atomic.Int64
	RedisErrors   *atomic.Int64
	ClickHouseErrors *atomic.Int64
}

// Global metrics instance
var M = &Metrics{
	EventsReceived:    &atomic.Int64{},
	EventsProcessed:   &atomic.Int64{},
	EventsDropped:     &atomic.Int64{},
	DuplicatesSkipped: &atomic.Int64{},
	IngestLatencyMs:   &atomic.Int64{},
	ProcessLatencyMs:  &atomic.Int64{},
	BatchesFlushed:    &atomic.Int64{},
	BatchSize:         &atomic.Int64{},
	KafkaErrors:       &atomic.Int64{},
	RedisErrors:       &atomic.Int64{},
	ClickHouseErrors:  &atomic.Int64{},
}

func init() {
	// Export metrics via expvar for /debug/vars endpoint
	expvar.Publish("events_received", expvar.Func(func() interface{} {
		return M.EventsReceived.Load()
	}))
	expvar.Publish("events_processed", expvar.Func(func() interface{} {
		return M.EventsProcessed.Load()
	}))
	expvar.Publish("events_dropped", expvar.Func(func() interface{} {
		return M.EventsDropped.Load()
	}))
	expvar.Publish("duplicates_skipped", expvar.Func(func() interface{} {
		return M.DuplicatesSkipped.Load()
	}))
	expvar.Publish("batches_flushed", expvar.Func(func() interface{} {
		return M.BatchesFlushed.Load()
	}))
	expvar.Publish("kafka_errors", expvar.Func(func() interface{} {
		return M.KafkaErrors.Load()
	}))
	expvar.Publish("redis_errors", expvar.Func(func() interface{} {
		return M.RedisErrors.Load()
	}))
	expvar.Publish("clickhouse_errors", expvar.Func(func() interface{} {
		return M.ClickHouseErrors.Load()
	}))
}

// IncrReceived increments received events counter
func (m *Metrics) IncrReceived() {
	m.EventsReceived.Add(1)
}

// IncrProcessed increments processed events counter
func (m *Metrics) IncrProcessed() {
	m.EventsProcessed.Add(1)
}

// IncrDropped increments dropped events counter
func (m *Metrics) IncrDropped() {
	m.EventsDropped.Add(1)
}

// IncrDuplicates increments duplicates counter
func (m *Metrics) IncrDuplicates() {
	m.DuplicatesSkipped.Add(1)
}

// RecordIngestLatency records event ingest latency
func (m *Metrics) RecordIngestLatency(start time.Time) {
	m.IngestLatencyMs.Store(time.Since(start).Milliseconds())
}

// RecordProcessLatency records event processing latency
func (m *Metrics) RecordProcessLatency(start time.Time) {
	m.ProcessLatencyMs.Store(time.Since(start).Milliseconds())
}

// IncrBatchFlushed increments batch flush counter
func (m *Metrics) IncrBatchFlushed(size int) {
	m.BatchesFlushed.Add(1)
	m.BatchSize.Store(int64(size))
}

// IncrKafkaError increments Kafka error counter
func (m *Metrics) IncrKafkaError() {
	m.KafkaErrors.Add(1)
}

// IncrRedisError increments Redis error counter
func (m *Metrics) IncrRedisError() {
	m.RedisErrors.Add(1)
}

// IncrClickHouseError increments ClickHouse error counter
func (m *Metrics) IncrClickHouseError() {
	m.ClickHouseErrors.Add(1)
}

// GetStats returns all metrics as a map
func (m *Metrics) GetStats() map[string]int64 {
	return map[string]int64{
		"events_received":    m.EventsReceived.Load(),
		"events_processed":   m.EventsProcessed.Load(),
		"events_dropped":     m.EventsDropped.Load(),
		"duplicates_skipped": m.DuplicatesSkipped.Load(),
		"ingest_latency_ms":  m.IngestLatencyMs.Load(),
		"process_latency_ms": m.ProcessLatencyMs.Load(),
		"batches_flushed":    m.BatchesFlushed.Load(),
		"batch_size":         m.BatchSize.Load(),
		"kafka_errors":       m.KafkaErrors.Load(),
		"redis_errors":       m.RedisErrors.Load(),
		"clickhouse_errors":  m.ClickHouseErrors.Load(),
	}
}
