package azuremonitor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/trace"
)

// recordSink captures exported log records synchronously (SimpleProcessor).
type recordSink struct {
	mu      sync.Mutex
	records []sdklog.Record
}

func (s *recordSink) Export(_ context.Context, records []sdklog.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range records {
		s.records = append(s.records, r.Clone())
	}
	return nil
}

func (s *recordSink) Shutdown(context.Context) error   { return nil }
func (s *recordSink) ForceFlush(context.Context) error { return nil }

// captureRecord emits one API log record through a real LoggerProvider and
// returns the resulting SDK record, exercising the same path production uses.
func captureRecord(t *testing.T, sev log.Severity, body string, attrs []attribute.KeyValue) sdklog.Record {
	t.Helper()
	sink := &recordSink{}
	lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(sink)))
	defer func() { _ = lp.Shutdown(context.Background()) }()
	var rec log.Record
	rec.SetSeverity(sev)
	rec.SetBody(attribute.StringValue(body))
	rec.AddAttributes(attrs...)
	lp.Logger("test").Emit(context.Background(), rec)
	sink.mu.Lock()
	defer sink.mu.Unlock()
	if len(sink.records) != 1 {
		t.Fatalf("expected 1 captured record, got %d", len(sink.records))
	}
	return sink.records[0]
}

func TestLogToEnvelopeMessageDataStructure(t *testing.T) {
	rec := captureRecord(t, log.SeverityWarn, "warning message", nil)
	env := logToEnvelope(&rec, Config{InstrumentationKey: "ikey"}, identity{Role: "oabcs-api"})

	if env.Name != "Microsoft.ApplicationInsights.Message" {
		t.Fatalf("name = %q", env.Name)
	}
	if env.Ver != 1 || env.IKey != "ikey" || env.SampleRate != 100 {
		t.Fatalf("envelope header = %+v", env)
	}
	if env.Data.BaseType != "MessageData" {
		t.Fatalf("baseType = %q", env.Data.BaseType)
	}
	md, ok := env.Data.BaseData.(MessageData)
	if !ok {
		t.Fatalf("baseData type = %T", env.Data.BaseData)
	}
	if md.Ver != 2 || md.Message != "warning message" || md.SeverityLevel != 2 {
		t.Fatalf("messageData = %+v", md)
	}
	if env.Tags["ai.cloud.role"] != "oabcs-api" {
		t.Fatalf("role tag = %q", env.Tags["ai.cloud.role"])
	}
}

// emitInContext emits one record through a real LoggerProvider using the given
// context, so the SDK fills the trace/span context exactly as in production.
func emitInContext(t *testing.T, ctx context.Context, body string, attrs []attribute.KeyValue) sdklog.Record {
	t.Helper()
	sink := &recordSink{}
	lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(sink)))
	defer func() { _ = lp.Shutdown(context.Background()) }()
	var rec log.Record
	rec.SetSeverity(log.SeverityInfo)
	rec.SetBody(attribute.StringValue(body))
	rec.AddAttributes(attrs...)
	lp.Logger("test").Emit(ctx, rec)
	sink.mu.Lock()
	defer sink.mu.Unlock()
	if len(sink.records) != 1 {
		t.Fatalf("expected 1 captured record, got %d", len(sink.records))
	}
	return sink.records[0]
}

// TestLogToEnvelopeNestsUnderEmittingSpan pins the transaction-view placement:
// a record emitted inside a span carries the span id as ai.operation.parentId,
// like span envelopes do, so the log appears where it happened instead of
// dangling at the operation root.
func TestLogToEnvelopeNestsUnderEmittingSpan(t *testing.T) {
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:     trace.SpanID{17, 18, 19, 20, 21, 22, 23, 24},
		TraceFlags: trace.FlagsSampled,
	})
	rec := emitInContext(t, trace.ContextWithSpanContext(context.Background(), sc), "inside a span", nil)
	env := logToEnvelope(&rec, Config{InstrumentationKey: "k"}, identity{})

	if got, want := env.Tags["ai.operation.id"], sc.TraceID().String(); got != want {
		t.Fatalf("operation id = %q, want %q", got, want)
	}
	if got, want := env.Tags["ai.operation.parentId"], sc.SpanID().String(); got != want {
		t.Fatalf("operation parentId = %q, want %q", got, want)
	}
}

// TestLogToEnvelopeParentsThroughBridgedCorrelation covers a record emitted
// without an active span: the slog bridge still supplies trace_id/span_id as
// attributes, and they must become the parent link instead of being dropped.
func TestLogToEnvelopeParentsThroughBridgedCorrelation(t *testing.T) {
	rec := captureRecord(t, log.SeverityInfo, "outside a span", []attribute.KeyValue{
		attribute.String("trace_id", "0102030405060708090a0b0c0d0e0f10"),
		attribute.String("span_id", "1112131415161718"),
	})
	env := logToEnvelope(&rec, Config{InstrumentationKey: "k"}, identity{})

	if got, want := env.Tags["ai.operation.id"], "0102030405060708090a0b0c0d0e0f10"; got != want {
		t.Fatalf("operation id = %q, want %q", got, want)
	}
	if got, want := env.Tags["ai.operation.parentId"], "1112131415161718"; got != want {
		t.Fatalf("operation parentId = %q, want %q", got, want)
	}
	if _, ok := env.Data.BaseData.(MessageData).Properties["span_id"]; ok {
		t.Fatal("span_id must live in the parent tag, not be duplicated as a property")
	}
}

func TestSeverityLevelMapping(t *testing.T) {
	cases := []struct {
		sev  log.Severity
		want int
	}{
		{log.SeverityUndefined, 1},
		{log.SeverityTrace, 0}, {log.SeverityTrace4, 0},
		{log.SeverityDebug, 0}, {log.SeverityDebug4, 0},
		{log.SeverityInfo, 1}, {log.SeverityInfo4, 1},
		{log.SeverityWarn, 2}, {log.SeverityWarn4, 2},
		{log.SeverityError, 3}, {log.SeverityError4, 3},
		{log.SeverityFatal, 4}, {log.SeverityFatal4, 4},
	}
	for _, c := range cases {
		if got := severityLevel(c.sev); got != c.want {
			t.Errorf("severityLevel(%d) = %d, want %d", c.sev, got, c.want)
		}
	}
}

func TestLogToEnvelopeTruncatesMessage(t *testing.T) {
	long := strings.Repeat("x", maxMessageLength+100)
	rec := captureRecord(t, log.SeverityInfo, long, nil)
	env := logToEnvelope(&rec, Config{InstrumentationKey: "k"}, identity{})
	md := env.Data.BaseData.(MessageData)
	if len(md.Message) != maxMessageLength {
		t.Fatalf("message length = %d, want %d", len(md.Message), maxMessageLength)
	}
}

func TestLogToEnvelopeTruncatesAtRuneBoundary(t *testing.T) {
	long := strings.Repeat("é", maxMessageLength+5)
	rec := captureRecord(t, log.SeverityInfo, long, nil)
	env := logToEnvelope(&rec, Config{InstrumentationKey: "k"}, identity{})
	md := env.Data.BaseData.(MessageData)
	if got, want := md.Message, strings.Repeat("é", maxMessageLength); got != want {
		t.Fatalf("message was not truncated to %d complete runes", maxMessageLength)
	}
}

func TestLogToEnvelopeDropsSensitiveProperties(t *testing.T) {
	rec := captureRecord(t, log.SeverityInfo, "msg", []attribute.KeyValue{
		attribute.String("password", "hunter2"),
		attribute.String("authorization", "Bearer secret-token"),
		attribute.String("connection_string", "InstrumentationKey=abc"),
		attribute.String("safe", "value"),
	})
	env := logToEnvelope(&rec, Config{InstrumentationKey: "k"}, identity{})
	md := env.Data.BaseData.(MessageData)
	for _, k := range []string{"password", "authorization", "connection_string"} {
		if _, ok := md.Properties[k]; ok {
			t.Fatalf("sensitive property %q was exported", k)
		}
	}
	if md.Properties["safe"] != "value" {
		t.Fatalf("safe property missing: %+v", md.Properties)
	}
}

func TestLogToEnvelopeCorrelationFromAttributes(t *testing.T) {
	rec := captureRecord(t, log.SeverityInfo, "msg", []attribute.KeyValue{
		attribute.String("trace_id", "abc123"),
		attribute.String("span_id", "def456"),
	})
	env := logToEnvelope(&rec, Config{InstrumentationKey: "k"}, identity{Role: "role"})
	if env.Tags["ai.operation.id"] != "abc123" {
		t.Fatalf("operation id tag = %q, want trace_id", env.Tags["ai.operation.id"])
	}
	md := env.Data.BaseData.(MessageData)
	if _, ok := md.Properties["trace_id"]; ok {
		t.Fatal("trace_id must live in tags, not properties")
	}
	if _, ok := md.Properties["span_id"]; ok {
		t.Fatal("span_id must not be duplicated as a property")
	}
}

func TestLogExporterTransmitsMessageData(t *testing.T) {
	c := newCaptureServer(t, http.StatusOK)
	e := New(c.config(), Options{BatchSize: 10, FlushInterval: time.Hour, Timeout: 2 * time.Second})
	defer func() { _ = e.Shutdown(context.Background()) }()
	le := NewLogExporter(e)

	rec := captureRecord(t, log.SeverityInfo, "hello world", []attribute.KeyValue{attribute.String("k", "v")})
	if err := le.Export(context.Background(), []sdklog.Record{rec}); err != nil {
		t.Fatalf("export: %v", err)
	}
	if err := le.ForceFlush(context.Background()); err != nil {
		t.Fatalf("force flush: %v", err)
	}
	if c.count() != 1 {
		t.Fatalf("expected 1 transmitted envelope, got %d", c.count())
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.envs[0].Data.BaseType != "MessageData" {
		t.Fatalf("transmitted baseType = %q", c.envs[0].Data.BaseType)
	}
}

// newBlockingServer signals the first request then blocks until release, so the
// bounded queue can be filled while the transmitter is stalled.
func newBlockingServer(started chan<- struct{}, release <-chan struct{}) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		w.WriteHeader(http.StatusOK)
	}))
}

func TestLogExporterBoundedQueueDrops(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := newBlockingServer(started, release)
	defer srv.Close()
	cfg := Config{InstrumentationKey: "k", IngestionEndpoint: srv.URL + "/"}
	e := New(cfg, Options{QueueSize: 2, BatchSize: 1, FlushInterval: time.Hour, Timeout: 2 * time.Second})
	defer func() {
		close(release)
		_ = e.Shutdown(context.Background())
	}()
	le := NewLogExporter(e)

	rec := captureRecord(t, log.SeverityInfo, "first", nil)
	if err := le.Export(context.Background(), []sdklog.Record{rec}); err != nil {
		t.Fatalf("export: %v", err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("transmitter did not start")
	}
	for i := 0; i < 10; i++ {
		_ = le.Export(context.Background(), []sdklog.Record{rec})
	}
	if e.Dropped() == 0 {
		t.Fatal("expected drops when the bounded queue is full")
	}
}

func TestLogExporterShutdownReturnsErrExporterShutdown(t *testing.T) {
	c := newCaptureServer(t, http.StatusOK)
	e := New(c.config(), Options{Timeout: 2 * time.Second})
	le := NewLogExporter(e)
	if err := le.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	rec := captureRecord(t, log.SeverityInfo, "x", nil)
	err := le.Export(context.Background(), []sdklog.Record{rec})
	if !errors.Is(err, sdklog.ErrExporterShutdown) {
		t.Fatalf("expected ErrExporterShutdown after shutdown, got %v", err)
	}
}
