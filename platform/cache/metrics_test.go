package cache

import (
	"context"
	"fmt"
	"testing"

	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// Spec scenario "Many distinct keys are accessed": high key diversity must
// not grow the metric series count, and no key/identity value may ever
// appear as a label.
func TestMetricsSeriesBoundedByKeyDiversity(t *testing.T) {
	reader := metric.NewManualReader()
	mp := metric.NewMeterProvider(metric.WithReader(reader))
	defer func() { _ = mp.Shutdown(context.Background()) }()

	c := New("CARDINALITY_CACHE", 16, 0, NewMetrics(mp.Meter("cache")))
	ctx := context.Background()
	loader := func(context.Context) (any, error) { return "v", nil }
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("identity-%d", i)
		c.Get(key)                          // miss
		_, _ = c.Fetch(ctx, key, loader, 0) // load + install (evictions)
		c.Get(key)                          // hit (until evicted)
		c.Clear(key)                        // invalidation
	}
	_, _ = c.Fetch(ctx, "err", func(context.Context) (any, error) {
		return nil, fmt.Errorf("boom")
	}, 0)

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	series := 0
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "cache.events" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("cache.events data = %T, want Sum[int64]", m.Data)
			}
			for _, dp := range sum.DataPoints {
				series++
				name, _ := dp.Attributes.Value("cache.name")
				event, _ := dp.Attributes.Value("cache.event")
				if name.AsString() != "CARDINALITY_CACHE" {
					t.Fatalf("cache.name label = %q, want the registered name only", name.AsString())
				}
				switch event.AsString() {
				case EventHit, EventMiss, EventEviction, EventInvalidation, EventLoadError:
				default:
					t.Fatalf("unexpected cache.event label %q", event.AsString())
				}
				if dp.Attributes.Len() != 2 {
					t.Fatalf("attribute count = %d, want exactly cache.name + cache.event", dp.Attributes.Len())
				}
			}
		}
	}
	// One registered name x five fixed event kinds: the series ceiling is
	// independent of the 1000 distinct keys touched above.
	if series == 0 || series > 5 {
		t.Fatalf("series = %d, want 1..5 bounded by fixed event kinds", series)
	}
}

func TestMetricsNilSafe(t *testing.T) {
	var m *Metrics
	m.Event("X", EventHit)
	m.SubscriptionEvent(SubMessage)
	if got := NewMetrics(nil); got != nil {
		t.Fatalf("nil meter must disable metrics, got %v", got)
	}
	c := New("NIL_CACHE", 4, 0, nil)
	c.Set("k", 1, 0)
	c.Get("k")
	c.Clear("k")
}
