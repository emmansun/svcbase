package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"
)

// The request correlation identifier travels through the context and appears on
// every record without being repeated at the call site.
func TestRequestCorrelationID(t *testing.T) {
	ctx := WithCorrelationID(context.Background(), "req-42")
	if got := CorrelationID(ctx); got != "req-42" {
		t.Fatalf("CorrelationID = %q, want req-42", got)
	}

	var buf bytes.Buffer
	logger := NewWithWriter(&buf, "info", "service-a")
	logger.InfoContext(ctx, "handled")

	var record map[string]any
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatalf("invalid log JSON: %v", err)
	}
	if record["correlation_id"] != "req-42" {
		t.Fatalf("correlation_id = %v, want req-42", record["correlation_id"])
	}
}

// An identifier that is unusable in a log record is dropped rather than stored
// or truncated, so a header value cannot forge a JSON line.
func TestUnusableCorrelationIDIsDropped(t *testing.T) {
	for _, id := range []string{
		"",
		"   ",
		"line\nbreak",
		`quote"inside`,
		"space inside",
		"control\x00char",
		"0123456789012345678901234567890123456789012345678901234567890123456789",
	} {
		if safe := SanitizeCorrelationID(id); safe != "" {
			t.Fatalf("SanitizeCorrelationID(%q) = %q, want dropped", id, safe)
		}
		if got := CorrelationID(WithCorrelationID(context.Background(), id)); got != "" {
			t.Fatalf("WithCorrelationID(%q) carried %q", id, got)
		}
	}

	// A leading and trailing space is trimmed, not rejected.
	if safe := SanitizeCorrelationID(" req-42 "); safe != "req-42" {
		t.Fatalf("trimmed identifier = %q, want req-42", safe)
	}
}

// Without a span and without an identifier the record carries neither field,
// and a nil context is not treated as a correlation source.
func TestNoCorrelationWithoutSpanOrID(t *testing.T) {
	record := logRecord(t, "info", func(l *slog.Logger, ctx context.Context) {
		l.InfoContext(ctx, "plain")
	})
	for _, key := range []string{"correlation_id", "trace_id", "span_id"} {
		if _, ok := record[key]; ok {
			t.Fatalf("unexpected %s without correlation: %v", key, record)
		}
	}

	if got := CorrelationID(nil); got != "" {
		t.Fatalf("CorrelationID(nil) = %q, want empty", got)
	}
}
