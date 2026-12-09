package azuremonitor

import (
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// metricsToEnvelopes converts an OTel resource-metrics snapshot to Application
// Insights MetricData envelopes. Each data point becomes one envelope so its
// reviewed, non-sensitive attributes are preserved as bounded properties.
func metricsToEnvelopes(rm *metricdata.ResourceMetrics, cfg Config, id identity) []Envelope {
	if rm == nil {
		return nil
	}
	var envelopes []Envelope
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			envelopes = append(envelopes, metricToEnvelopes(m, cfg, id)...)
		}
	}
	return envelopes
}

func metricToEnvelopes(m metricdata.Metrics, cfg Config, id identity) []Envelope {
	var envelopes []Envelope
	emit := func(dp DataPoint, attrs attribute.Set, t time.Time) {
		dp.Name = m.Name
		dp.NS = m.Unit
		envelopes = append(envelopes, metricEnvelope(dp, attrsToProps(attrs), t, cfg, id))
	}

	switch data := m.Data.(type) {
	case metricdata.Gauge[int64]:
		for _, dp := range data.DataPoints {
			emit(DataPoint{Kind: 0, Value: float64(dp.Value)}, dp.Attributes, dp.Time)
		}
	case metricdata.Gauge[float64]:
		for _, dp := range data.DataPoints {
			emit(DataPoint{Kind: 0, Value: dp.Value}, dp.Attributes, dp.Time)
		}
	case metricdata.Sum[int64]:
		for _, dp := range data.DataPoints {
			emit(DataPoint{Kind: 1, Value: float64(dp.Value), Sum: float64(dp.Value)}, dp.Attributes, dp.Time)
		}
	case metricdata.Sum[float64]:
		for _, dp := range data.DataPoints {
			emit(DataPoint{Kind: 1, Value: dp.Value, Sum: dp.Value}, dp.Attributes, dp.Time)
		}
	case metricdata.Histogram[int64]:
		for _, dp := range data.DataPoints {
			point := DataPoint{Kind: 1, Count: int(dp.Count), Sum: float64(dp.Sum), Value: float64(dp.Sum)}
			if v, ok := dp.Min.Value(); ok {
				point.Min = float64(v)
			}
			if v, ok := dp.Max.Value(); ok {
				point.Max = float64(v)
			}
			emit(point, dp.Attributes, dp.Time)
		}
	case metricdata.Histogram[float64]:
		for _, dp := range data.DataPoints {
			point := DataPoint{Kind: 1, Count: int(dp.Count), Sum: dp.Sum, Value: dp.Sum}
			if v, ok := dp.Min.Value(); ok {
				point.Min = v
			}
			if v, ok := dp.Max.Value(); ok {
				point.Max = v
			}
			emit(point, dp.Attributes, dp.Time)
		}
	}
	return envelopes
}

func metricEnvelope(dp DataPoint, props map[string]string, t time.Time, cfg Config, id identity) Envelope {
	if t.IsZero() {
		t = time.Now()
	}
	tags := id.tags()
	return Envelope{
		Ver:        1,
		Name:       "Microsoft.ApplicationInsights.Metric",
		Time:       t.UTC().Format(time.RFC3339Nano),
		SampleRate: 100,
		IKey:       cfg.InstrumentationKey,
		Flags:      0,
		Tags:       tags,
		Data: EnvelopeData{
			BaseType: "MetricData",
			BaseData: MetricData{Ver: 2, Metrics: []DataPoint{dp}, Properties: withCommonProperties(props, id)},
		},
	}
}

func attrsToProps(set attribute.Set) map[string]string {
	return safeProperties(set.ToSlice())
}
