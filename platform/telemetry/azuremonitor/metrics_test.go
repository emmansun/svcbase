package azuremonitor

import (
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestMetricsToEnvelopesGaugeSumHistogram(t *testing.T) {
	now := time.Now()
	attrs := attribute.NewSet(attribute.String("http.route", "/api/ping"))
	rm := &metricdata.ResourceMetrics{
		ScopeMetrics: []metricdata.ScopeMetrics{
			{
				Metrics: []metricdata.Metrics{
					{
						Name: "runtime.goroutines", Unit: "{goroutine}",
						Data: metricdata.Gauge[int64]{DataPoints: []metricdata.DataPoint[int64]{
							{Attributes: attrs, Time: now, Value: 7},
						}},
					},
					{
						Name: "http.server.requests", Unit: "{request}",
						Data: metricdata.Sum[int64]{DataPoints: []metricdata.DataPoint[int64]{
							{Attributes: attrs, Time: now, Value: 42},
						}},
					},
					{
						Name: "http.server.request.duration", Unit: "s",
						Data: metricdata.Histogram[float64]{DataPoints: []metricdata.HistogramDataPoint[float64]{
							{Attributes: attrs, Time: now, Count: 3, Sum: 1.5,
								Min: metricdata.NewExtrema(0.2), Max: metricdata.NewExtrema(0.8)},
						}},
					},
				},
			},
		},
	}

	envs := metricsToEnvelopes(rm, Config{InstrumentationKey: "k"}, identity{Role: "oabcs-api"})
	if len(envs) != 3 {
		t.Fatalf("expected 3 envelopes, got %d", len(envs))
	}
	byName := map[string]DataPoint{}
	for _, env := range envs {
		if env.Name != "Microsoft.ApplicationInsights.Metric" {
			t.Fatalf("metric envelope name = %q", env.Name)
		}
		md, ok := env.Data.BaseData.(MetricData)
		if !ok {
			t.Fatalf("baseData type = %T", env.Data.BaseData)
		}
		if len(md.Metrics) != 1 {
			t.Fatalf("expected 1 data point, got %d", len(md.Metrics))
		}
		byName[md.Metrics[0].Name] = md.Metrics[0]
		if md.Properties["http.route"] != "/api/ping" {
			t.Fatalf("metric properties = %+v", md.Properties)
		}
	}

	g := byName["runtime.goroutines"]
	if g.Kind != 0 || g.Value != 7 {
		t.Fatalf("gauge = %+v", g)
	}
	s := byName["http.server.requests"]
	if s.Kind != 1 || s.Sum != 42 {
		t.Fatalf("sum = %+v", s)
	}
	h := byName["http.server.request.duration"]
	if h.Kind != 1 || h.Count != 3 || h.Sum != 1.5 || h.Min != 0.2 || h.Max != 0.8 {
		t.Fatalf("histogram = %+v", h)
	}
}

func TestMetricsToEnvelopesNil(t *testing.T) {
	if envs := metricsToEnvelopes(nil, Config{}, identity{}); envs != nil {
		t.Fatalf("expected nil for nil resource metrics, got %d", len(envs))
	}
}

// TestMetricsToEnvelopesDropsSensitiveProperties verifies metric attributes are
// filtered with the same secret-safe rule as spans.
func TestMetricsToEnvelopesDropsSensitiveProperties(t *testing.T) {
	attrs := attribute.NewSet(
		attribute.String("token", "secret"),
		attribute.String("app_key", "dft-app-secret"),
		attribute.String("home_app_key", "dft-home-secret"),
		// A value whose key is innocuous but whose content is a credential.
		attribute.String("note", "Bearer abcdef"),
		attribute.String("http.route", "/api/x"),
	)
	rm := &metricdata.ResourceMetrics{
		ScopeMetrics: []metricdata.ScopeMetrics{{
			Metrics: []metricdata.Metrics{{
				Name: "m", Data: metricdata.Gauge[int64]{DataPoints: []metricdata.DataPoint[int64]{
					{Attributes: attrs, Value: 1},
				}},
			}},
		}},
	}
	envs := metricsToEnvelopes(rm, Config{InstrumentationKey: "k"}, identity{})
	md := envs[0].Data.BaseData.(MetricData)
	for _, key := range []string{"token", "app_key", "home_app_key", "note"} {
		if value, ok := md.Properties[key]; ok {
			t.Fatalf("sensitive metric property %q was exported as %q", key, value)
		}
	}
	if md.Properties["http.route"] != "/api/x" {
		t.Fatalf("safe property missing: %+v", md.Properties)
	}
}

// TestMetricsToEnvelopesKeepsOnlyDimensionShapedProperties pins the second half
// of the union on the metric side, where a property is a flat string: a value
// that only looks like a dimension is dropped, and with it every credential a
// nested blob could carry. A value whose own rendering is broken is kept - it
// carries no key this package recognises, and dropping it would lose the field
// the rule did not object to.
func TestMetricsToEnvelopesKeepsOnlyDimensionShapedProperties(t *testing.T) {
	attrs := attribute.NewSet(
		attribute.String("payload", `{"note":"ok","credentials":{"password":"hunter2"}}`),
		attribute.String("list", `[{"api_key":"abc"}]`),
		attribute.String("oversized", strings.Repeat("x", maxPropertyValueLength+1)),
		attribute.String("broken_json", `{"password":`),
		attribute.String("small", `{"note":"ok"}`),
		attribute.String("http.route", "/api/x"),
	)
	rm := &metricdata.ResourceMetrics{
		ScopeMetrics: []metricdata.ScopeMetrics{{
			Metrics: []metricdata.Metrics{{
				Name: "m", Data: metricdata.Gauge[int64]{DataPoints: []metricdata.DataPoint[int64]{
					{Attributes: attrs, Value: 1},
				}},
			}},
		}},
	}
	envs := metricsToEnvelopes(rm, Config{InstrumentationKey: "k"}, identity{})
	md := envs[0].Data.BaseData.(MetricData)

	for _, key := range []string{"payload", "list", "oversized"} {
		if value, ok := md.Properties[key]; ok {
			t.Errorf("non-dimension property %q was exported as %q", key, value)
		}
	}
	for _, key := range []string{"small", "broken_json", "http.route"} {
		if _, ok := md.Properties[key]; !ok {
			t.Errorf("property %q was dropped although it carries no credential: %+v", key, md.Properties)
		}
	}
	for key, value := range md.Properties {
		for _, secret := range []string{"hunter2", "abc"} {
			if strings.Contains(value, secret) {
				t.Errorf("property %q leaked %q: %s", key, secret, value)
			}
		}
	}
}
