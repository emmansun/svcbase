package azuremonitor

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
)

// maxMessageLength bounds MessageData.Message per the Application Insights data
// contract (the legacy contracts.MessageData.Sanitize truncates at 32768 runes).
const maxMessageLength = 32768

// logToEnvelope converts one OTel log record to an Application Insights
// MessageData envelope (a trace). Only reviewed, non-sensitive attributes are
// copied into bounded properties; sensitive keys are dropped entirely and the
// message is truncated to the contract maximum. Trace correlation is carried in
// the operation tag, preferring the OTel trace context over bridged attributes.
func logToEnvelope(rec *sdklog.Record, cfg Config, id identity) Envelope {
	message := truncateRunes(rec.Body().AsString(), maxMessageLength)

	var attrs []attribute.KeyValue
	rec.WalkAttributes(func(kv attribute.KeyValue) bool {
		attrs = append(attrs, kv)
		return true
	})

	tags := id.tags()
	traceID, spanID := recordCorrelation(rec, attrs)
	if traceID != "" {
		tags["ai.operation.id"] = traceID
	}
	// Parent id nests the trace under the span that emitted it, so the
	// transaction view shows a log where it happened instead of beside the
	// request it belongs to. Spans already stamp it; without it here every log
	// row of a request dangles at the operation root.
	if spanID != "" {
		tags["ai.operation.parentId"] = spanID
	}

	// Correlation identifiers live in tags, not duplicated as properties.
	props := safeProperties(attrs)
	delete(props, "trace_id")
	delete(props, "span_id")

	ts := rec.Timestamp()
	if ts.IsZero() {
		ts = rec.ObservedTimestamp()
	}
	if ts.IsZero() {
		ts = time.Now()
	}

	return Envelope{
		Ver:        1,
		Name:       "Microsoft.ApplicationInsights.Message",
		Time:       ts.UTC().Format(time.RFC3339Nano),
		SampleRate: 100,
		IKey:       cfg.InstrumentationKey,
		Flags:      0,
		Tags:       tags,
		Data: EnvelopeData{
			BaseType: "MessageData",
			BaseData: MessageData{
				Ver:           2,
				Message:       message,
				SeverityLevel: severityLevel(rec.Severity()),
				Properties:    props,
			},
		},
	}
}

// recordCorrelation prefers the record's own trace context and falls back to
// the correlation attributes the slog bridge adds when a record was emitted
// outside an active span. Those attributes are stripped from the properties, so
// without this fallback the parent link would be lost entirely. Values are
// passed through as the bridge rendered them: the bridge is the only writer and
// already emits the portal's hex form.
func recordCorrelation(rec *sdklog.Record, attrs []attribute.KeyValue) (string, string) {
	if traceID := rec.TraceID(); traceID.IsValid() {
		return traceID.String(), rec.SpanID().String()
	}
	return attrString(attrs, "trace_id"), attrString(attrs, "span_id")
}

func truncateRunes(value string, limit int) string {
	count := 0
	for index := range value {
		if count == limit {
			return value[:index]
		}
		count++
	}
	return value
}

// severityLevel maps an OTel log severity to the Application Insights severity
// level contract: 0 Verbose, 1 Information, 2 Warning, 3 Error, 4 Critical.
// Trace/Debug collapse to Verbose; an undefined severity defaults to Information.
func severityLevel(s log.Severity) int {
	switch {
	case s >= log.SeverityFatal1:
		return 4 // Critical
	case s >= log.SeverityError1:
		return 3 // Error
	case s >= log.SeverityWarn1:
		return 2 // Warning
	case s >= log.SeverityInfo1:
		return 1 // Information
	case s >= log.SeverityTrace1:
		return 0 // Verbose
	default:
		return 1 // Information (undefined)
	}
}

// LogExporter adapts the bounded Exporter to the OTel log SDK Exporter interface.
// It shares the same bounded queue and background transmitter as spans and
// metrics, so all telemetry is bounded by one queue/batch budget. A distinct type
// is required because Go forbids overloading Export (metric vs log signatures).
type LogExporter struct {
	e *Exporter
}

// NewLogExporter wraps the shared bounded exporter for log records.
func NewLogExporter(e *Exporter) *LogExporter { return &LogExporter{e: e} }

// Export enqueues converted log records without blocking. Full queues drop and
// count, exactly like spans/metrics. It returns ErrExporterShutdown after the
// shared exporter has been shut down, per the sdk/log.Exporter contract.
func (l *LogExporter) Export(_ context.Context, records []sdklog.Record) error {
	select {
	case <-l.e.done:
		return sdklog.ErrExporterShutdown
	default:
	}
	for i := range records {
		l.e.enqueue(logToEnvelope(&records[i], l.e.cfg, l.e.id))
	}
	return nil
}

// ForceFlush flushes queued telemetry without stopping the transmitter.
func (l *LogExporter) ForceFlush(ctx context.Context) error { return l.e.ForceFlush(ctx) }

// Shutdown stops the shared transmitter and drains within the supplied deadline.
func (l *LogExporter) Shutdown(ctx context.Context) error { return l.e.Shutdown(ctx) }
