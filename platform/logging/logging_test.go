package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

func logRecord(t *testing.T, level string, fn func(*slog.Logger, context.Context)) map[string]any {
	t.Helper()
	var buf bytes.Buffer
	logger := NewWithWriter(&buf, level, "service-a")
	fn(logger, context.Background())
	var record map[string]any
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatalf("invalid log JSON %q: %v", buf.String(), err)
	}
	return record
}

// Sensitive attribute keys are redacted at any nesting depth.
func TestRedactsSensitiveKeys(t *testing.T) {
	record := logRecord(t, "info", func(l *slog.Logger, ctx context.Context) {
		l.InfoContext(ctx, "login",
			slog.String("user", "alice"),
			slog.String("password", "hunter2"),
			slog.String("Authorization", "Bearer abc"),
			slog.String("connectionString", "InstrumentationKey=guid;IngestionEndpoint=https://x/"),
			slog.Group("nested", slog.String("apiToken", "secret-token")),
		)
	})
	if record["user"] != "alice" {
		t.Fatalf("non-sensitive field altered: %v", record["user"])
	}
	for _, key := range []string{"password", "Authorization", "connectionString"} {
		if record[key] != RedactedPlaceholder {
			t.Fatalf("%s = %v, want redacted", key, record[key])
		}
	}
	nested, ok := record["nested"].(map[string]any)
	if !ok || nested["apiToken"] != RedactedPlaceholder {
		t.Fatalf("nested secret not redacted: %v", record["nested"])
	}
}

// Secret-bearing string values are redacted even under an innocuous key.
func TestRedactsSecretValues(t *testing.T) {
	record := logRecord(t, "info", func(l *slog.Logger, ctx context.Context) {
		l.InfoContext(ctx, "diag",
			slog.String("detail", "InstrumentationKey=00000000-0000-0000-0000-000000000000;IngestionEndpoint=https://x/"),
			slog.String("pem", "-----BEGIN PRIVATE KEY-----\nMIIEv...\n-----END PRIVATE KEY-----"),
			slog.String("safe", "ordinary diagnostic"),
		)
	})
	if record["detail"] != RedactedPlaceholder || record["pem"] != RedactedPlaceholder {
		t.Fatalf("secret values not redacted: %v", record)
	}
	if record["safe"] != "ordinary diagnostic" {
		t.Fatalf("safe value altered: %v", record["safe"])
	}
}

// Active span context injects trace/span correlation identifiers.
func TestCorrelationFromContext(t *testing.T) {
	traceID, _ := trace.TraceIDFromHex("0102030405060708090a0b0c0d0e0f10")
	spanID, _ := trace.SpanIDFromHex("0102030405060708")
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)

	var buf bytes.Buffer
	logger := NewWithWriter(&buf, "info", "service-a")
	logger.InfoContext(ctx, "correlated")

	var record map[string]any
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatalf("invalid log JSON: %v", err)
	}
	if record["trace_id"] != traceID.String() || record["span_id"] != spanID.String() {
		t.Fatalf("correlation missing: %v", record)
	}
	if record["service"] != "service-a" {
		t.Fatalf("service field missing: %v", record)
	}
}

// Without an active span no correlation identifiers are fabricated.
func TestNoCorrelationWithoutSpan(t *testing.T) {
	record := logRecord(t, "info", func(l *slog.Logger, ctx context.Context) {
		l.InfoContext(ctx, "plain")
	})
	if _, ok := record["trace_id"]; ok {
		t.Fatalf("unexpected trace_id without span: %v", record)
	}
}

// The configured level filters lower-severity records.
func TestLevelFiltering(t *testing.T) {
	var buf bytes.Buffer
	logger := NewWithWriter(&buf, "warn", "service-a")
	logger.Info("suppressed")
	if buf.Len() != 0 {
		t.Fatalf("info record emitted at warn level: %s", buf.String())
	}
	logger.Warn("emitted")
	if !strings.Contains(buf.String(), "emitted") {
		t.Fatalf("warn record not emitted: %s", buf.String())
	}
}
