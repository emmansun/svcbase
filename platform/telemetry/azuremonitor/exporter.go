package azuremonitor

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// Exporter converts OTel spans/metrics to the Application Insights data contract
// and transmits them through a bounded asynchronous queue. Enqueue never blocks
// the request path: when the queue is full, telemetry is dropped and counted.
// Export failures are operational (counted/logged secret-safe), never business
// errors. It implements sdktrace.SpanExporter and sdkmetric.Exporter.
type Exporter struct {
	cfg     Config
	id      identity
	queue   chan Envelope
	client  *http.Client
	timeout time.Duration
	batch   int
	flush   time.Duration
	logger  *slog.Logger

	done     chan struct{}
	flushCh  chan chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup

	dropped  atomic.Int64
	failures atomic.Int64

	// Transmission health, so an operator can tell "never worked" from
	// "worked five minutes ago" without reading pod logs. Nanoseconds since
	// the epoch; zero means the event has not happened yet.
	lastExportAt  atomic.Int64
	lastFailureAt atomic.Int64
	lastStatus    atomic.Int64
}

// Options bounds the exporter. Zero values fall back to safe defaults.
type Options struct {
	QueueSize     int
	BatchSize     int
	Timeout       time.Duration
	FlushInterval time.Duration
	// Role, Instance and Environment identify this process in the portal and are
	// stamped on every envelope. Instance is normally the pod hostname, so
	// replicas of one role stay distinguishable; Environment separates clusters
	// that share a role. Empty values are omitted, never sent blank.
	Role        string
	Instance    string
	Environment string
	// SDKVersion is stamped as ai.internal.sdkVersion on every envelope, which is
	// what the portal shows in its "SDK version" column. Empty omits the tag, so
	// an unversioned build reads as unknown instead of as a made-up version.
	SDKVersion string
	HTTPClient *http.Client
	Logger     *slog.Logger
}

const (
	defaultQueueSize     = 2048
	defaultBatchSize     = 512
	defaultTimeout       = 10 * time.Second
	defaultFlushInterval = time.Second
	maxTransmitRetries   = 3
)

// New builds the exporter and starts its bounded background transmitter.
func New(cfg Config, opts Options) *Exporter {
	if opts.QueueSize <= 0 {
		opts.QueueSize = defaultQueueSize
	}
	if opts.BatchSize <= 0 || opts.BatchSize > opts.QueueSize {
		opts.BatchSize = defaultBatchSize
	}
	if opts.Timeout <= 0 {
		opts.Timeout = defaultTimeout
	}
	if opts.FlushInterval <= 0 {
		opts.FlushInterval = defaultFlushInterval
	}
	if opts.HTTPClient == nil {
		opts.HTTPClient = &http.Client{Timeout: opts.Timeout}
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	e := &Exporter{
		cfg: cfg,
		id: identity{
			Role:        opts.Role,
			Instance:    opts.Instance,
			Environment: opts.Environment,
			SDKVersion:  opts.SDKVersion,
		},
		queue:   make(chan Envelope, opts.QueueSize),
		client:  opts.HTTPClient,
		timeout: opts.Timeout,
		batch:   opts.BatchSize,
		flush:   opts.FlushInterval,
		logger:  opts.Logger,
		done:    make(chan struct{}),
		flushCh: make(chan chan struct{}),
	}
	e.wg.Add(1)
	go e.run()
	return e
}

// Dropped reports telemetry dropped because the bounded queue was full.
func (e *Exporter) Dropped() int64 { return e.dropped.Load() }

// Failures reports transmission attempts that failed (operational diagnostics).
func (e *Exporter) Failures() int64 { return e.failures.Load() }

// ExportStatus is a secret-safe snapshot of transmitter health. It answers
// whether anything has ever been accepted by the ingestion endpoint and when the
// last attempt failed, without naming the endpoint, the instrumentation key or
// the connection string, and without a URL or a body.
type ExportStatus struct {
	Queued        int
	Capacity      int
	LastExportAt  time.Time
	LastFailureAt time.Time
	LastStatus    int
}

// Status reports the current transmission health snapshot.
func (e *Exporter) Status() ExportStatus {
	status := ExportStatus{
		Queued:     len(e.queue),
		Capacity:   cap(e.queue),
		LastStatus: int(e.lastStatus.Load()),
	}
	if ns := e.lastExportAt.Load(); ns != 0 {
		status.LastExportAt = time.Unix(0, ns).UTC()
	}
	if ns := e.lastFailureAt.Load(); ns != 0 {
		status.LastFailureAt = time.Unix(0, ns).UTC()
	}
	return status
}

// ExportSpans enqueues converted spans without blocking. Full queues drop.
func (e *Exporter) ExportSpans(_ context.Context, spans []sdktrace.ReadOnlySpan) error {
	for _, span := range spans {
		e.enqueue(spanToEnvelope(span, e.cfg, e.id))
	}
	return nil
}

// Export enqueues converted metrics without blocking. Full queues drop.
func (e *Exporter) Export(_ context.Context, rm *metricdata.ResourceMetrics) error {
	for _, env := range metricsToEnvelopes(rm, e.cfg, e.id) {
		e.enqueue(env)
	}
	return nil
}

// Temporality uses cumulative temporality for the Application Insights contract.
func (e *Exporter) Temporality(_ sdkmetric.InstrumentKind) metricdata.Temporality {
	return metricdata.CumulativeTemporality
}

// Aggregation keeps the SDK default aggregation per instrument kind.
func (e *Exporter) Aggregation(_ sdkmetric.InstrumentKind) sdkmetric.Aggregation {
	return sdkmetric.AggregationDefault{}
}

func (e *Exporter) enqueue(env Envelope) {
	select {
	case e.queue <- env:
	default:
		e.dropped.Add(1)
	}
}

// ForceFlush flushes queued telemetry without stopping the transmitter, bounded
// by the supplied deadline. The OTel SDK calls this during periodic collection
// and provider flush; it must not wait for the worker to exit.
func (e *Exporter) ForceFlush(ctx context.Context) error {
	ack := make(chan struct{})
	select {
	case e.flushCh <- ack:
	case <-e.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-ack:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown stops the transmitter and flushes remaining telemetry bounded by ctx.
func (e *Exporter) Shutdown(ctx context.Context) error {
	e.stopOnce.Do(func() { close(e.done) })
	wait := make(chan struct{})
	go func() { e.wg.Wait(); close(wait) }()
	select {
	case <-wait:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Exporter) run() {
	defer e.wg.Done()
	ticker := time.NewTicker(e.flush)
	defer ticker.Stop()
	batch := make([]Envelope, 0, e.batch)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		e.transmit(batch)
		batch = batch[:0]
	}
	drainQueue := func() {
		for {
			select {
			case env := <-e.queue:
				batch = append(batch, env)
				if len(batch) >= e.batch {
					flush()
				}
			default:
				return
			}
		}
	}
	for {
		select {
		case env := <-e.queue:
			batch = append(batch, env)
			if len(batch) >= e.batch {
				flush()
			}
		case <-ticker.C:
			flush()
		case ack := <-e.flushCh:
			drainQueue()
			flush()
			close(ack)
		case <-e.done:
			drainQueue()
			flush()
			return
		}
	}
}

// transmit POSTs a gzip-compressed envelope batch to the ingestion endpoint with
// bounded retry on transient failures. Diagnostics never include the URL, iKey
// or connection string.
func (e *Exporter) transmit(batch []Envelope) {
	payload, err := json.Marshal(batch)
	if err != nil {
		e.failures.Add(1)
		return
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write(payload); err != nil {
		e.failures.Add(1)
		return
	}
	if err := gz.Close(); err != nil {
		e.failures.Add(1)
		return
	}
	body := buf.Bytes()

	for attempt := 0; attempt < maxTransmitRetries; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(attempt) * 100 * time.Millisecond)
		}
		ctx, cancel := context.WithTimeout(context.Background(), e.timeout)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.cfg.TrackURL(), bytes.NewReader(body))
		if err != nil {
			cancel()
			e.failures.Add(1)
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Content-Encoding", "gzip")
		resp, err := e.client.Do(req)
		if err != nil {
			cancel()
			e.failures.Add(1)
			e.recordFailure(0)
			continue
		}
		status := resp.StatusCode
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		cancel()
		if status >= 200 && status < 300 {
			e.lastExportAt.Store(nowUnixNano())
			e.lastStatus.Store(int64(status))
			return
		}
		e.failures.Add(1)
		e.recordFailure(status)
		if status == http.StatusTooManyRequests || status >= 500 {
			continue // transient: retry within the bounded budget
		}
		e.logFailure(status)
		return // non-retryable client error: drop
	}
	e.logFailure(0)
}

// recordFailure stamps the last failed attempt. Status 0 means the request never
// completed (transport error or timeout), the signature of blocked egress.
func (e *Exporter) recordFailure(status int) {
	e.lastFailureAt.Store(nowUnixNano())
	e.lastStatus.Store(int64(status))
}

// nowUnixNano is the clock used for transmission stamps.
func nowUnixNano() int64 { return time.Now().UnixNano() }

func (e *Exporter) logFailure(status int) {
	e.logger.Warn("azure monitor telemetry export failed",
		slog.Int("status", status),
		slog.Int64("failures", e.failures.Load()),
		slog.Int64("dropped", e.dropped.Load()),
	)
}
