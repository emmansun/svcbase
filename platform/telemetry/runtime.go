package telemetry

import (
	"context"
	"runtime"

	"go.opentelemetry.io/otel/metric"
)

// RegisterRuntimeMetrics registers bounded observable gauges for Go runtime
// heap/system memory, goroutines and GC. These use controlled instrument names
// (no business/user/transaction labels) and read runtime.MemStats once per
// collection callback.
func RegisterRuntimeMetrics(meter metric.Meter) error {
	heapAlloc, err := meter.Int64ObservableGauge("runtime.memory.heap_alloc",
		metric.WithUnit("By"), metric.WithDescription("Bytes of allocated heap objects"))
	if err != nil {
		return err
	}
	sys, err := meter.Int64ObservableGauge("runtime.memory.sys",
		metric.WithUnit("By"), metric.WithDescription("Total bytes of memory obtained from the OS"))
	if err != nil {
		return err
	}
	goroutines, err := meter.Int64ObservableGauge("runtime.goroutines",
		metric.WithUnit("{goroutine}"), metric.WithDescription("Number of live goroutines"))
	if err != nil {
		return err
	}
	gcCount, err := meter.Int64ObservableGauge("runtime.gc.count",
		metric.WithUnit("{gc}"), metric.WithDescription("Number of completed GC cycles"))
	if err != nil {
		return err
	}
	gcPause, err := meter.Int64ObservableGauge("runtime.gc.pause_total",
		metric.WithUnit("ns"), metric.WithDescription("Cumulative nanoseconds in GC stop-the-world pauses"))
	if err != nil {
		return err
	}

	_, err = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		o.ObserveInt64(heapAlloc, int64(m.HeapAlloc))
		o.ObserveInt64(sys, int64(m.Sys))
		o.ObserveInt64(goroutines, int64(runtime.NumGoroutine()))
		o.ObserveInt64(gcCount, int64(m.NumGC))
		o.ObserveInt64(gcPause, int64(m.PauseTotalNs))
		return nil
	}, heapAlloc, sys, goroutines, gcCount, gcPause)
	return err
}
