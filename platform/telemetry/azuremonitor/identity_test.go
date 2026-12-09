package azuremonitor

import (
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/trace"
)

// TestIdentityTagsAreStampedOnEverySignal covers the environment dimension:
// role, instance, environment and the SDK marker must reach requests,
// dependencies and metrics. Otherwise every replica and every cluster merges
// under one role and an outage in uat looks like an outage in prd, and the
// portal's "SDK version" column cannot identify the exporter build.
func TestIdentityTagsAreStampedOnEverySignal(t *testing.T) {
	id := identity{
		Role: "oabcs_api", Instance: "oabcs-7d9f-abcde", Environment: "uat",
		SDKVersion: "klm_go1.26:otel1.47.0:ext",
	}
	cfg := Config{InstrumentationKey: "k"}

	t.Run("request", func(t *testing.T) {
		span := recordSpan(t, trace.SpanKindServer, []attribute.KeyValue{
			attribute.String("http.request.method", "GET"),
			attribute.String("http.route", "/ping"),
		}, codes.Unset)
		assertIdentityTags(t, spanToEnvelope(span, cfg, id).Tags)
	})

	t.Run("dependency", func(t *testing.T) {
		span := recordSpan(t, trace.SpanKindClient, []attribute.KeyValue{
			attribute.String("db.system", "mongodb"),
		}, codes.Unset)
		assertIdentityTags(t, spanToEnvelope(span, cfg, id).Tags)
	})

	t.Run("metric", func(t *testing.T) {
		rm := &metricdata.ResourceMetrics{ScopeMetrics: []metricdata.ScopeMetrics{{
			Metrics: []metricdata.Metrics{{
				Name: "runtime.goroutines",
				Data: metricdata.Gauge[int64]{DataPoints: []metricdata.DataPoint[int64]{{Value: 1}}},
			}},
		}}}
		envs := metricsToEnvelopes(rm, cfg, id)
		if len(envs) != 1 {
			t.Fatalf("envelopes = %d, want 1", len(envs))
		}
		assertIdentityTags(t, envs[0].Tags)
	})
}

func assertIdentityTags(t *testing.T, tags map[string]string) {
	t.Helper()
	want := map[string]string{
		"ai.cloud.role":          "oabcs_api",
		"ai.cloud.roleInstance":  "oabcs-7d9f-abcde",
		"deployment.environment": "uat",
		sdkVersionTag:            "klm_go1.26:otel1.47.0:ext",
	}
	for key, value := range want {
		if got := tags[key]; got != value {
			t.Fatalf("tag %q = %q, want %q", key, got, value)
		}
	}
}

// TestIdentityOmitsEmptyFields keeps a partially configured deployment from
// emitting blank tags, which the portal would show as an empty dimension value.
func TestIdentityOmitsEmptyFields(t *testing.T) {
	tags := identity{Role: "role-only"}.tags()
	if got := tags["ai.cloud.role"]; got != "role-only" {
		t.Fatalf("role tag = %q", got)
	}
	for _, key := range []string{"ai.cloud.roleInstance", environmentTag, sdkVersionTag} {
		if _, ok := tags[key]; ok {
			t.Fatalf("empty identity must not emit %q", key)
		}
	}
	if len(tags) != 1 {
		t.Fatalf("tags = %v, want only the role", tags)
	}
}
