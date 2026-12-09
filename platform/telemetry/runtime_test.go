package telemetry

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// collect reads one round of instruments from a meter the way the periodic
// reader does, without a portal, an endpoint or a clock.
func collect(t *testing.T) map[string]metricdata.Gauge[int64] {
	t.Helper()
	reader := metric.NewManualReader()
	provider := metric.NewMeterProvider(metric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })

	if err := RegisterRuntimeMetrics(provider.Meter("runtime")); err != nil {
		t.Fatalf("RegisterRuntimeMetrics: %v", err)
	}

	var collected metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &collected); err != nil {
		t.Fatalf("collect: %v", err)
	}
	gauges := map[string]metricdata.Gauge[int64]{}
	for _, scope := range collected.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			gauge, ok := instrument.Data.(metricdata.Gauge[int64])
			if !ok {
				continue
			}
			gauges[instrument.Name] = gauge
		}
	}
	return gauges
}

// TestRuntimeMetricsReportsTheWholeSet keeps the five gauges the dashboards read
// in one list: a renamed instrument is a silently empty chart, so the names are
// the contract.
func TestRuntimeMetricsReportsTheWholeSet(t *testing.T) {
	gauges := collect(t)
	want := []string{
		"runtime.memory.heap_alloc",
		"runtime.memory.sys",
		"runtime.goroutines",
		"runtime.gc.count",
		"runtime.gc.pause_total",
	}
	for _, name := range want {
		if _, ok := gauges[name]; !ok {
			t.Errorf("instrument %q was not collected", name)
		}
	}
	if len(gauges) != len(want) {
		t.Errorf("%d instruments collected, want exactly the %d reviewed ones", len(gauges), len(want))
	}
}

// TestRuntimeMetricsCarryNoDimensions keeps every gauge bounded: a runtime
// number labelled by anything (user, pod, transaction) would multiply the series
// per collection rather than report one.
func TestRuntimeMetricsCarryNoDimensions(t *testing.T) {
	for name, gauge := range collect(t) {
		if len(gauge.DataPoints) != 1 {
			t.Errorf("%s reported %d points, want one", name, len(gauge.DataPoints))
			continue
		}
		if point := gauge.DataPoints[0]; point.Attributes.Len() != 0 {
			t.Errorf("%s carries attributes %v, want none", name, point.Attributes.ToSlice())
		}
	}
}

// TestRuntimeMetricsReadLiveRuntimeState proves the callback reads the process
// rather than reporting a recorded constant: a live process has at least one
// goroutine and a non-empty heap.
func TestRuntimeMetricsReadLiveRuntimeState(t *testing.T) {
	gauges := collect(t)
	for name, floor := range map[string]int64{
		"runtime.memory.heap_alloc": 1,
		"runtime.memory.sys":        1,
		"runtime.goroutines":        1,
	} {
		points := gauges[name].DataPoints
		if len(points) != 1 {
			t.Fatalf("%s reported %d points, want one", name, len(points))
		}
		if points[0].Value < floor {
			t.Errorf("%s = %d, want at least %d for a live process", name, points[0].Value, floor)
		}
	}
}
