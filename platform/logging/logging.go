// Package logging provides structured correlation logs emitted to stdout/stderr
// with secret redaction by construction. Every record carries the OpenTelemetry
// trace/span correlation identifiers when a span is active, the request
// correlation identifier when the context carries one, and sensitive
// attributes (tokens, passwords, private keys, connection strings, full bodies
// or private configuration) are redacted before serialization. Callers pass
// reviewed fields only; the handler adds defense-in-depth redaction by key and by
// value marker, and walks into anything handed to slog.Any - a struct, a map, a
// slice, a type with its own JSON form - because the JSON marshal happens after
// the leaf hook has already run.
//
// Records are also bridged to the global OpenTelemetry LoggerProvider so they
// are exported as MessageData traces when the service has configured one. The
// bridge applies the same redaction.
package logging

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/trace"
)

// RedactedPlaceholder replaces any sensitive attribute value.
const RedactedPlaceholder = "[REDACTED]"

// defaultScope names the instrumentation scope of bridged records when the
// caller passes no service name. A logger without a name is legal but every
// record then shares one nameless scope, which a backend cannot tell apart from
// another service's.
const defaultScope = "svcbase"

// New builds the service logger. Level is parsed from the configured logging
// level (debug/info/warn/error, default info). Records are JSON on stdout so the
// platform collects them without instance log files.
func New(level, serviceName string) *slog.Logger {
	return newLogger(os.Stdout, level, serviceName, true)
}

// NewWithWriter is the testable constructor; production uses stdout.
func NewWithWriter(w io.Writer, level, serviceName string) *slog.Logger {
	return newLogger(w, level, serviceName, true)
}

// NewStdoutOnly builds a logger that emits to stdout without bridging to OTel.
// It is used for telemetry-exporter diagnostics so export failures are never
// re-exported as telemetry (which would create a feedback loop under outage).
func NewStdoutOnly(level, serviceName string) *slog.Logger {
	return newLogger(os.Stdout, level, serviceName, false)
}

func newLogger(w io.Writer, level, serviceName string, bridge bool) *slog.Logger {
	opts := &slog.HandlerOptions{Level: parseLevel(level)}
	// The order matters: the correlation layer adds the identifiers every record
	// carries, and the sanitising layer rewrites the values the JSON handler would
	// otherwise marshal untouched - including the inside of a struct, map or slice
	// handed to slog.Any, which ReplaceAttr never sees.
	handler := &correlationHandler{
		inner:  &sanitizingHandler{inner: slog.NewJSONHandler(w, opts)},
		bridge: bridge,
		scope:  serviceName,
	}
	logger := slog.New(handler)
	if serviceName != "" {
		logger = logger.With(slog.String("service", serviceName))
	}
	return logger
}

func parseLevel(level string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// correlationHandler injects the request correlation identifier and the
// trace/span identifiers from the context into every record before delegating to
// the redacting JSON handler. When bridge is set it also emits the redacted
// record to the global OTel LoggerProvider.
type correlationHandler struct {
	inner    slog.Handler
	bridge   bool
	scope    string
	preAttrs []slog.Attr
}

func (h *correlationHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *correlationHandler) Handle(ctx context.Context, r slog.Record) error {
	var attrs []slog.Attr
	if id := CorrelationID(ctx); id != "" {
		attrs = append(attrs, slog.String("correlation_id", id))
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		attrs = append(attrs,
			slog.String("trace_id", sc.TraceID().String()),
			slog.String("span_id", sc.SpanID().String()),
		)
	}
	if len(attrs) > 0 {
		r = r.Clone()
		r.AddAttrs(attrs...)
	}
	if h.bridge {
		h.emitOTel(ctx, r)
	}
	return h.inner.Handle(ctx, r)
}

func (h *correlationHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &correlationHandler{
		inner:    h.inner.WithAttrs(attrs),
		bridge:   h.bridge,
		scope:    h.scope,
		preAttrs: append(append([]slog.Attr{}, h.preAttrs...), attrs...),
	}
}

func (h *correlationHandler) WithGroup(name string) slog.Handler {
	return &correlationHandler{inner: h.inner.WithGroup(name), bridge: h.bridge, scope: h.scope, preAttrs: h.preAttrs}
}

// emitOTel bridges the redacted, correlated record to the global OTel
// LoggerProvider so structured logs are also exported as MessageData traces.
// Redaction is applied by construction (same rules as stdout). A service that
// configured no logger provider exports nothing, so the bridge stays harmless
// before telemetry is set up.
//
// A record written outside a span is exported: there is no decision to follow,
// and the log is the only signal it produces. A record written inside a span
// follows that span's sampling decision, because a trace the sampler dropped
// would otherwise reappear as log-only fragments nothing else joins to.
func (h *correlationHandler) emitOTel(ctx context.Context, r slog.Record) {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() && !sc.IsSampled() {
		return
	}
	scope := h.scope
	if scope == "" {
		scope = defaultScope
	}
	logger := otel.GetLoggerProvider().Logger(scope)
	var rec log.Record
	rec.SetTimestamp(r.Time)
	rec.SetSeverity(slogSeverityToOTel(r.Level))
	rec.SetBody(attribute.StringValue(r.Message))
	for _, a := range h.preAttrs {
		rec.AddAttributes(slogAttrToKeyValue(sanitizeAttr(a, newRedactionBudget())))
	}
	r.Attrs(func(a slog.Attr) bool {
		rec.AddAttributes(slogAttrToKeyValue(sanitizeAttr(a, newRedactionBudget())))
		return true
	})
	logger.Emit(ctx, rec)
}

// slogSeverityToOTel maps a slog level to an OTel log severity.
func slogSeverityToOTel(level slog.Level) log.Severity {
	switch {
	case level >= slog.LevelError:
		return log.SeverityError
	case level >= slog.LevelWarn:
		return log.SeverityWarn
	case level >= slog.LevelInfo:
		return log.SeverityInfo
	default:
		return log.SeverityDebug
	}
}

// slogAttrToKeyValue converts a sanitised slog attribute to an OTel key/value.
// A group or an arbitrary value has no flat OTel form, so it is rendered as its
// sanitised JSON text: the leaves met the same rules before this point.
func slogAttrToKeyValue(a slog.Attr) attribute.KeyValue {
	switch a.Value.Kind() {
	case slog.KindString:
		return attribute.String(a.Key, a.Value.String())
	case slog.KindInt64:
		return attribute.Int64(a.Key, a.Value.Int64())
	case slog.KindFloat64:
		return attribute.Float64(a.Key, a.Value.Float64())
	case slog.KindBool:
		return attribute.Bool(a.Key, a.Value.Bool())
	case slog.KindGroup, slog.KindAny:
		if encoded, err := json.Marshal(a.Value.Any()); err == nil {
			return attribute.String(a.Key, string(encoded))
		}
		return attribute.String(a.Key, RedactedPlaceholder)
	default:
		return attribute.String(a.Key, a.Value.String())
	}
}

// sensitiveKeyFragments are matched case-insensitively against attribute keys.
// Bare "key" is intentionally excluded to avoid redacting unrelated fields.
var sensitiveKeyFragments = []string{
	"password", "passwd", "secret", "token", "authorization",
	"apikey", "api_key", "privatekey", "private_key",
	"app_key", "home_app_key",
	"connectionstring", "connection_string", "credential",
	"instrumentationkey", "ikey", "accountkey", "sharedaccesssignature",
}

// secretValueMarkers identify secret-bearing string values regardless of key.
var secretValueMarkers = []string{
	"InstrumentationKey=", "AccountKey=", "SharedAccessSignature=",
	"BEGIN RSA PRIVATE KEY", "BEGIN EC PRIVATE KEY", "BEGIN PRIVATE KEY",
	"BEGIN OPENSSH PRIVATE KEY", "Bearer ",
}

func isSensitiveKey(key string) bool {
	lower := strings.ToLower(key)
	for _, fragment := range sensitiveKeyFragments {
		if strings.Contains(lower, fragment) {
			return true
		}
	}
	return false
}

func looksLikeSecret(value string) bool {
	for _, marker := range secretValueMarkers {
		if strings.Contains(value, marker) {
			return true
		}
	}
	return false
}
