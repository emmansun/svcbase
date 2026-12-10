package logging

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/trace"
)

// bridgeSink captures exported log records synchronously (SimpleProcessor).
type bridgeSink struct {
	mu      sync.Mutex
	records []sdklog.Record
}

func (s *bridgeSink) Export(_ context.Context, records []sdklog.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range records {
		s.records = append(s.records, r.Clone())
	}
	return nil
}

func (s *bridgeSink) Shutdown(context.Context) error   { return nil }
func (s *bridgeSink) ForceFlush(context.Context) error { return nil }

func (s *bridgeSink) snapshot() []sdklog.Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]sdklog.Record, len(s.records))
	copy(out, s.records)
	return out
}

// installBridge sets a capturing global LoggerProvider and restores the previous
// provider on cleanup so tests stay isolated.
func installBridge(t *testing.T) *bridgeSink {
	t.Helper()
	sink := &bridgeSink{}
	lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(sink)))
	old := otel.GetLoggerProvider()
	otel.SetLoggerProvider(lp)
	t.Cleanup(func() {
		otel.SetLoggerProvider(old)
		_ = lp.Shutdown(context.Background())
	})
	return sink
}

func TestBridgeEmitsMessageDataToOTel(t *testing.T) {
	sink := installBridge(t)
	var buf bytes.Buffer
	logger := NewWithWriter(&buf, "info", "test-service")
	logger.Info("hello bridge", slog.String("key", "value"))

	// stdout still receives the structured JSON record (Cloud Native logging).
	if !strings.Contains(buf.String(), "hello bridge") {
		t.Fatalf("stdout missing message: %s", buf.String())
	}
	recs := sink.snapshot()
	if len(recs) != 1 {
		t.Fatalf("expected 1 bridged record, got %d", len(recs))
	}
	if recs[0].Body().AsString() != "hello bridge" {
		t.Fatalf("body = %q", recs[0].Body().AsString())
	}
	if recs[0].Severity() != log.SeverityInfo {
		t.Fatalf("severity = %d, want Info", recs[0].Severity())
	}
	// Logger-level pre-set attributes (service) must be bridged too.
	var service, key string
	recs[0].WalkAttributes(func(kv attribute.KeyValue) bool {
		switch string(kv.Key) {
		case "service":
			service = kv.Value.AsString()
		case "key":
			key = kv.Value.AsString()
		}
		return true
	})
	if service != "test-service" || key != "value" {
		t.Fatalf("bridged attrs service=%q key=%q", service, key)
	}
}

func TestBridgeRedactsSecrets(t *testing.T) {
	sink := installBridge(t)
	var buf bytes.Buffer
	logger := NewWithWriter(&buf, "info", "svc")
	logger.Info("login", slog.String("password", "hunter2"), slog.String("safe", "ok"))

	recs := sink.snapshot()
	if len(recs) != 1 {
		t.Fatalf("expected 1 record, got %d", len(recs))
	}
	var gotPassword, gotSafe string
	recs[0].WalkAttributes(func(kv attribute.KeyValue) bool {
		switch string(kv.Key) {
		case "password":
			gotPassword = kv.Value.AsString()
		case "safe":
			gotSafe = kv.Value.AsString()
		}
		return true
	})
	if gotPassword != RedactedPlaceholder {
		t.Fatalf("password not redacted in bridge: %q", gotPassword)
	}
	if gotSafe != "ok" {
		t.Fatalf("safe attr = %q", gotSafe)
	}
	if strings.Contains(buf.String(), "hunter2") {
		t.Fatalf("stdout leaked secret: %s", buf.String())
	}
}

func TestNewStdoutOnlyDoesNotBridge(t *testing.T) {
	sink := installBridge(t)
	logger := NewStdoutOnly("info", "svc")
	logger.Info("diagnostic only")
	if recs := sink.snapshot(); len(recs) != 0 {
		t.Fatalf("stdout-only logger must not bridge to OTel, got %d records", len(recs))
	}
}

// TestBridgeFollowsTheSpanSamplingDecision keeps exported logs aligned with the
// exported trace: a record written inside a sampled span is exported, one inside
// a span the sampler dropped is not, and a record outside any span - where the
// log is the only signal - is always exported. stdout is subject to none of it.
func TestBridgeFollowsTheSpanSamplingDecision(t *testing.T) {
	sink := installBridge(t)
	var buf bytes.Buffer
	logger := NewWithWriter(&buf, "info", "svc")

	logger.InfoContext(sampledContext(false), "dropped with its trace")
	if recs := sink.snapshot(); len(recs) != 0 {
		t.Fatalf("an unsampled span exported %d record(s), want 0", len(recs))
	}
	if !strings.Contains(buf.String(), "dropped with its trace") {
		t.Fatalf("stdout lost the record of an unsampled span: %s", buf.String())
	}

	logger.InfoContext(sampledContext(true), "kept with its trace")
	if recs := sink.snapshot(); len(recs) != 1 {
		t.Fatalf("a sampled span exported %d record(s), want 1", len(recs))
	}

	logger.Info("outside any span")
	if recs := sink.snapshot(); len(recs) != 2 {
		t.Fatalf("records exported in total = %d, want 2", len(recs))
	}
}

// sampledContext carries a span context with or without the sampled flag; the
// bridge only reads the flag, so no tracer or SDK is needed here.
func sampledContext(sampled bool) context.Context {
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{0x01},
		SpanID:     trace.SpanID{0x01},
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
	if !sampled {
		sc = sc.WithTraceFlags(0)
	}
	return trace.ContextWithSpanContext(context.Background(), sc)
}

// A logger built without a service name still bridges, under the package's own
// scope, so a record is never filed under a nameless scope.
func TestBridgeWithoutServiceNameUsesDefaultScope(t *testing.T) {
	sink := installBridge(t)
	var buf bytes.Buffer
	logger := NewWithWriter(&buf, "info", "")
	logger.Info("nameless service")

	recs := sink.snapshot()
	if len(recs) != 1 {
		t.Fatalf("expected 1 bridged record, got %d", len(recs))
	}
	if got := recs[0].InstrumentationScope().Name; got != defaultScope {
		t.Fatalf("scope = %q, want %q", got, defaultScope)
	}
}

func TestSlogSeverityToOTel(t *testing.T) {
	cases := []struct {
		level slog.Level
		want  log.Severity
	}{
		{slog.LevelDebug, log.SeverityDebug},
		{slog.LevelInfo, log.SeverityInfo},
		{slog.LevelWarn, log.SeverityWarn},
		{slog.LevelError, log.SeverityError},
	}
	for _, c := range cases {
		if got := slogSeverityToOTel(c.level); got != c.want {
			t.Errorf("slogSeverityToOTel(%v) = %d, want %d", c.level, got, c.want)
		}
	}
}
