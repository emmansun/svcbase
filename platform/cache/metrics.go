package cache

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Bounded cache event labels. Only these fixed values and registered cache
// names are ever used as metric attributes — never keys, identity values or
// request-derived strings, so the series count is independent of key
// diversity (spec: low-cardinality cache measurements).
const (
	EventHit          = "hit"
	EventMiss         = "miss"
	EventEviction     = "eviction"
	EventInvalidation = "invalidation"
	EventLoadError    = "load_error"
)

// Bounded subscription event labels (channel-level, no cache-name label:
// wire messages can carry arbitrary names).
const (
	SubMessage   = "message"
	SubGap       = "gap"
	SubReconnect = "reconnect"
	SubError     = "error"
)

// Metrics records cache events with bounded cardinality. A nil *Metrics is
// a safe no-op so isolated tests need no telemetry wiring; instrument
// creation failures disable metrics, never the cache (telemetry is
// operational, never a business error).
type Metrics struct {
	events       metric.Int64Counter
	subscription metric.Int64Counter
}

// NewMetrics creates the cache.events and cache.subscription.events
// counters on the supplied meter. A nil meter disables metrics.
func NewMetrics(m metric.Meter) *Metrics {
	if m == nil {
		return nil
	}
	metrics := &Metrics{}
	metrics.events, _ = m.Int64Counter("cache.events",
		metric.WithDescription("Cache hit/miss/eviction/invalidation events by registered cache name"))
	metrics.subscription, _ = m.Int64Counter("cache.subscription.events",
		metric.WithDescription("Invalidation subscription delivery/gap/reconnect/error events"))
	return metrics
}

// Event records one cache event. cacheName must be a registered name and
// event one of the Event* constants.
func (m *Metrics) Event(cacheName, event string) {
	if m == nil || m.events == nil {
		return
	}
	m.events.Add(context.Background(), 1, metric.WithAttributes(
		attribute.String("cache.name", cacheName),
		attribute.String("cache.event", event)))
}

// SubscriptionEvent records one channel-level subscription event (one of
// the Sub* constants). No cache-name label: incoming wire names are not a
// bounded label set.
func (m *Metrics) SubscriptionEvent(event string) {
	if m == nil || m.subscription == nil {
		return
	}
	m.subscription.Add(context.Background(), 1, metric.WithAttributes(
		attribute.String("cache.subscription.event", event)))
}
