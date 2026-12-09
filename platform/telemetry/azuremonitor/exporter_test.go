package azuremonitor

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func testSpan(t *testing.T) sdktrace.ReadOnlySpan {
	t.Helper()
	return recordSpan(t, trace.SpanKindServer, []attribute.KeyValue{
		attribute.String("http.route", "/api/ping"),
		attribute.Int("http.response.status_code", 200),
	}, codes.Unset)
}

// captureServer records decoded envelope batches sent to the ingestion endpoint.
type captureServer struct {
	mu   sync.Mutex
	envs []Envelope
	srv  *httptest.Server
}

func newCaptureServer(t *testing.T, status int) *captureServer {
	t.Helper()
	c := &captureServer{}
	c.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Encoding") != "gzip" {
			t.Errorf("expected gzip encoding, got %q", r.Header.Get("Content-Encoding"))
		}
		gz, err := gzip.NewReader(r.Body)
		if err != nil {
			t.Errorf("gzip reader: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var batch []Envelope
		if err := json.NewDecoder(gz).Decode(&batch); err != nil {
			t.Errorf("decode: %v", err)
		}
		_ = gz.Close()
		c.mu.Lock()
		c.envs = append(c.envs, batch...)
		c.mu.Unlock()
		w.WriteHeader(status)
	}))
	t.Cleanup(c.srv.Close)
	return c
}

func (c *captureServer) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.envs)
}

func (c *captureServer) config() Config {
	return Config{InstrumentationKey: "test-ikey", IngestionEndpoint: c.srv.URL + "/"}
}

func TestExporterTransmitsAndForceFlushKeepsRunning(t *testing.T) {
	c := newCaptureServer(t, http.StatusOK)
	e := New(c.config(), Options{BatchSize: 10, FlushInterval: time.Hour, Timeout: 2 * time.Second})
	ctx := context.Background()

	if err := e.ExportSpans(ctx, []sdktrace.ReadOnlySpan{testSpan(t)}); err != nil {
		t.Fatalf("export returned error: %v", err)
	}
	// ForceFlush must flush without stopping the transmitter (regression guard).
	if err := e.ForceFlush(ctx); err != nil {
		t.Fatalf("force flush: %v", err)
	}
	if c.count() != 1 {
		t.Fatalf("expected 1 transmitted envelope, got %d", c.count())
	}
	// Still running: a second export flushes too.
	if err := e.ExportSpans(ctx, []sdktrace.ReadOnlySpan{testSpan(t)}); err != nil {
		t.Fatalf("second export: %v", err)
	}
	if err := e.ForceFlush(ctx); err != nil {
		t.Fatalf("second force flush: %v", err)
	}
	if c.count() != 2 {
		t.Fatalf("expected 2 transmitted envelopes, got %d", c.count())
	}
	if err := e.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.envs[0].IKey != "test-ikey" {
		t.Fatalf("ikey = %q", c.envs[0].IKey)
	}
}

// TestExporterBoundedQueueDrops verifies the request path never blocks: when the
// bounded queue is full, telemetry is dropped and counted.
func TestExporterBoundedQueueDrops(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	cfg := Config{InstrumentationKey: "k", IngestionEndpoint: srv.URL + "/"}
	e := New(cfg, Options{QueueSize: 2, BatchSize: 1, FlushInterval: time.Hour, Timeout: 2 * time.Second})
	defer func() {
		close(release)
		_ = e.Shutdown(context.Background())
	}()

	// First envelope is consumed and blocks the transmitter in transmit().
	e.enqueue(Envelope{Name: "first"})
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("transmitter did not start")
	}
	// Transmitter is blocked; the bounded queue (size 2) fills, then drops.
	for i := 0; i < 10; i++ {
		e.enqueue(Envelope{Name: "x"})
	}
	if e.Dropped() == 0 {
		t.Fatal("expected drops when the bounded queue is full")
	}
}

// TestExporterOutageIsOperational verifies repeated export failure never becomes
// a business error: ExportSpans returns nil, failures are counted and retried
// within a bounded budget.
func TestExporterOutageIsOperational(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	cfg := Config{InstrumentationKey: "k", IngestionEndpoint: srv.URL + "/"}
	e := New(cfg, Options{QueueSize: 16, BatchSize: 1, FlushInterval: time.Hour, Timeout: 2 * time.Second})
	defer e.Shutdown(context.Background())

	if err := e.ExportSpans(context.Background(), []sdktrace.ReadOnlySpan{testSpan(t)}); err != nil {
		t.Fatalf("export must not return a business error on outage: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for hits.Load() < maxTransmitRetries && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if e.Failures() == 0 {
		t.Fatal("expected failure counter on exporter outage")
	}
	if hits.Load() < 2 {
		t.Fatalf("expected bounded retries on 5xx, got %d attempts", hits.Load())
	}
	if hits.Load() > maxTransmitRetries {
		t.Fatalf("retries exceeded bounded budget: %d", hits.Load())
	}
}

// syncBuffer is a log sink a test may read while the exporter goroutine is
// still writing to it. A bare bytes.Buffer here is a data race rather than a
// flaky test: the handler writes from the exporter's own goroutine while the
// assertion reads, and the first race-enabled run of this package said so.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestExporterFailureDiagnosticsAreSecretSafe verifies operational failure logs
// never include the instrumentation key, connection string or ingestion URL.
func TestExporterFailureDiagnosticsAreSecretSafe(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest) // non-retryable: logs once
	}))
	defer srv.Close()
	var buf syncBuffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	cfg := Config{InstrumentationKey: "secret-ikey-value", IngestionEndpoint: srv.URL + "/"}
	e := New(cfg, Options{Logger: logger, BatchSize: 1, FlushInterval: time.Hour, Timeout: 2 * time.Second})
	defer e.Shutdown(context.Background())

	e.enqueue(Envelope{Name: "x", IKey: "secret-ikey-value"})
	deadline := time.Now().Add(2 * time.Second)
	for e.Failures() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	out := buf.String()
	if out == "" {
		t.Fatal("expected an operational failure log")
	}
	if strings.Contains(out, "secret-ikey-value") {
		t.Fatalf("failure log leaked instrumentation key: %s", out)
	}
	if strings.Contains(out, srv.URL) {
		t.Fatalf("failure log leaked ingestion URL: %s", out)
	}
}

// TestExporterStatusReportsLastTransmission pins the time dimension of the
// support surface: after an accepted batch the snapshot names when, so a later
// outage can be told apart from "it never worked".
func TestExporterStatusReportsLastTransmission(t *testing.T) {
	c := newCaptureServer(t, http.StatusOK)
	e := New(c.config(), Options{QueueSize: 8, BatchSize: 10, FlushInterval: time.Hour, Timeout: 2 * time.Second})
	defer e.Shutdown(context.Background())

	if st := e.Status(); !st.LastExportAt.IsZero() || st.LastStatus != 0 {
		t.Fatalf("fresh exporter must report no transmission: %+v", st)
	}
	e.enqueue(Envelope{Name: "x"})
	if err := e.ForceFlush(context.Background()); err != nil {
		t.Fatalf("force flush: %v", err)
	}
	st := e.Status()
	if st.LastStatus != http.StatusOK || st.LastExportAt.IsZero() {
		t.Fatalf("status after success = %+v", st)
	}
	if !st.LastFailureAt.IsZero() {
		t.Fatalf("success must not stamp a failure: %+v", st)
	}
	if st.Capacity != 8 || st.Queued != 0 {
		t.Fatalf("queue snapshot = %d/%d, want 0/8", st.Queued, st.Capacity)
	}
}

// TestExporterStatusReportsFailureWithoutSuccess: a rejected batch stamps the
// failure but never the success time, so the snapshot cannot claim delivery.
func TestExporterStatusReportsFailureWithoutSuccess(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()
	cfg := Config{InstrumentationKey: "k", IngestionEndpoint: srv.URL + "/"}
	e := New(cfg, Options{QueueSize: 8, BatchSize: 1, FlushInterval: time.Hour, Timeout: 2 * time.Second})
	defer e.Shutdown(context.Background())

	e.enqueue(Envelope{Name: "x"})
	deadline := time.Now().Add(3 * time.Second)
	for e.Failures() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	st := e.Status()
	if e.Failures() == 0 || st.LastFailureAt.IsZero() {
		t.Fatalf("failure not recorded: %+v", st)
	}
	if st.LastStatus != http.StatusUnauthorized {
		t.Fatalf("lastStatus = %d, want 401", st.LastStatus)
	}
	if !st.LastExportAt.IsZero() {
		t.Fatalf("a failed batch must not stamp a successful export: %+v", st)
	}
}

func TestExporterShutdownFlushesRemaining(t *testing.T) {
	c := newCaptureServer(t, http.StatusOK)
	e := New(c.config(), Options{BatchSize: 100, FlushInterval: time.Hour, Timeout: 2 * time.Second})
	if err := e.ExportSpans(context.Background(), []sdktrace.ReadOnlySpan{testSpan(t)}); err != nil {
		t.Fatalf("export: %v", err)
	}
	// Nothing flushed yet (large batch, long interval); Shutdown must drain it.
	if err := e.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if c.count() != 1 {
		t.Fatalf("expected shutdown to flush 1 envelope, got %d", c.count())
	}
}
