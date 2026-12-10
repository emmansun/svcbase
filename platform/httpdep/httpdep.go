// Package httpdep reports one outbound HTTP attempt as one client span, so a
// remote call reaches the trace and the dependency table as what it was: one
// request, ending when the caller has finished with the answer rather than when
// the status line arrived.
//
// Two shapes exist because two kinds of caller do. Transport wraps a
// RoundTripper, which is the only seam a third-party SDK that owns its
// *http.Client leaves open. Do wraps the call itself, for a client this code
// builds. Both run the same attempt - the same name, the same bounded
// attributes, the same ending - so a dependency recorded through a wrapped SDK
// and one recorded at the call site read the same in the portal.
//
// No error text is recorded. net/http embeds the full URL in its errors, query
// string included, and these endpoints carry credentials. The outcome says what
// an operator needs; the URL says what an operator must not see.
package httpdep

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// The outcomes an attempt can report. Only the first two failing ones exist
// here because HTTP has no settlement: a request either completed, failed, or
// was abandoned by its own context.
const (
	// OutcomeSuccess: the status was acceptable (below 400) and the caller closed
	// the body with no transport failure before that. It describes the exchange,
	// not whether the answer proved usable: a caller that has to judge the
	// content ends the attempt itself through Do's Attempt.
	OutcomeSuccess = "success"
	// OutcomeFailure: the transport failed, the body broke, the status was 4xx
	// or 5xx, or the caller refused the answer it read.
	OutcomeFailure = "failure"
	// OutcomeCancelled: the attempt ended because its context or deadline did,
	// which is a shutdown and not an endpoint defect.
	OutcomeCancelled = "cancelled"
)

// The attribute keys. Every one is either a semantic convention the exporter
// already understands or this module's own bounded namespace; nothing else is
// attached to a dependency span.
const (
	attrMethod        = "http.request.method"
	attrStatus        = "http.response.status_code"
	attrServerAddress = "server.address"
	attrServerPort    = "server.port"
	attrURLScheme     = "url.scheme"
	attrPeer          = "peer.service"
	attrOperation     = "svc.operation"
	attrOutcome       = "svc.outcome"
)

// meterName is the instrumentation scope of the dependency instruments. It is
// stable so the portal groups them the same way across releases, and it names
// this concern rather than any of the services that import it.
const meterName = "svcbase/httpdep"

// traceParentHeader is the W3C carrier key. Only one key is written: the trace
// state is the peer's own, and this instrumentation has nothing to add to it.
const traceParentHeader = "traceparent"

// Target is the dependency one call reaches, and how far that call may carry
// this process's trace. It is per call, not per reporter: one process calls
// several peers through one tracer.
type Target struct {
	// Peer names the remote system - a certificate authority, an identity
	// provider, an object store - and becomes peer.service. It is what
	// separates several HTTPS endpoints the portal would otherwise file under
	// one HTTP type.
	Peer string
	// Operation is the caller's own name for what the call does. It is recorded
	// as svc.operation so a business step can be selected without knowing which
	// host serves it. An empty value is not recorded rather than recorded
	// blank.
	Operation string
	// Propagate asks for a W3C trace header on the outgoing request. It is off
	// by default: adding a header changes a call another team owns, and a peer
	// that validates its input strictly can refuse the request because of it.
	Propagate bool
}

// Reporter holds what is built once: the tracer and the two instruments. A nil
// reporter, or one built without a tracer, passes every call straight through,
// which is what a process with telemetry disabled wants - and the guarantee
// that a telemetry fault cannot change a call.
type Reporter struct {
	tracer     trace.Tracer
	operations metric.Int64Counter
	durations  metric.Float64Histogram
}

// NewReporter builds the instruments once. A nil meter provider records spans
// without metrics; an instrument that cannot be created leaves the reporter
// with the tracer, because metrics are operational evidence and never a
// startup dependency.
func NewReporter(tracer trace.Tracer, meterProvider metric.MeterProvider) *Reporter {
	reporter := &Reporter{tracer: tracer}
	if meterProvider == nil {
		return reporter
	}
	meter := meterProvider.Meter(meterName)
	if operations, err := meter.Int64Counter("http.dependency.operations",
		metric.WithUnit("{operation}"),
		metric.WithDescription("Outbound HTTP attempts by peer, operation and outcome"),
	); err == nil {
		reporter.operations = operations
	}
	if durations, err := meter.Float64Histogram("http.dependency.duration",
		metric.WithUnit("ms"),
		metric.WithDescription("Outbound HTTP duration in milliseconds by peer, operation and outcome"),
	); err == nil {
		reporter.durations = durations
	}
	return reporter
}

// Do performs one outbound attempt through client and reports it as exactly one
// client span. The returned response and error are the transport's own:
// instrumentation wraps the body so the span covers the whole exchange, and
// changes nothing else.
//
// The returned attempt lets a caller classify an answer the status line does not
// describe: a 200 whose body is present and unusable is the caller's answer to
// give, and it gives it before the body is closed. Ending the attempt twice is
// harmless, which is what makes the deferred close safe.
func (r *Reporter) Do(ctx context.Context, client *http.Client, request *http.Request, target Target) (*http.Response, Attempt, error) {
	if r == nil || r.tracer == nil {
		response, err := client.Do(request)
		return response, Attempt{}, err
	}
	ctx, attempt := r.start(ctx, request, target)
	response, err := client.Do(prepared(request, ctx, target))
	if err != nil {
		attempt.End(outcomeOf(err), 0)
		return response, Attempt{}, err
	}
	return response, attempt.answered(response), nil
}

// Transport wraps base so each round trip is reported as one client span. It is
// safe for concurrent use and never mutates the caller's request.
//
// A nil tracer returns base unchanged, so a telemetry-disabled process pays
// nothing; with a tracer, a nil base falls back to http.DefaultTransport
// instead of panicking on a nil inner round tripper.
func (r *Reporter) Transport(base http.RoundTripper, target Target) http.RoundTripper {
	if r == nil || r.tracer == nil {
		return base
	}
	if base == nil {
		base = http.DefaultTransport
	}
	return &transport{reporter: r, target: target, base: base}
}

// Wrap wraps base for a caller that builds one client per peer and has no
// instruments to share: it is shorthand for NewReporter(tracer, nil).Transport.
// A caller that reports several peers through one tracer builds the reporter
// once instead and calls Transport on it.
func Wrap(tracer trace.Tracer, base http.RoundTripper, target Target) http.RoundTripper {
	return NewReporter(tracer, nil).Transport(base, target)
}

// transport is the RoundTripper shape of the same attempt.
type transport struct {
	reporter *Reporter
	target   Target
	base     http.RoundTripper
}

func (t *transport) RoundTrip(request *http.Request) (*http.Response, error) {
	ctx, attempt := t.reporter.start(request.Context(), request, t.target)
	response, err := t.base.RoundTrip(prepared(request, ctx, t.target))
	if err != nil {
		attempt.End(outcomeOf(err), 0)
		return nil, err
	}
	attempt.answered(response)
	return response, nil
}

// start opens the attempt's span and returns the context carrying it. The
// request is read but never written here: the header, when there is one, is
// added to a copy the caller never sees.
func (r *Reporter) start(ctx context.Context, request *http.Request, target Target) (context.Context, Attempt) {
	ctx, span := r.tracer.Start(ctx, spanName(request), trace.WithSpanKind(trace.SpanKindClient))
	span.SetAttributes(attributes(request, target)...)
	return ctx, Attempt{
		span:     span,
		reporter: r,
		started:  time.Now(),
		target:   target,
		method:   request.Method,
		once:     &sync.Once{},
	}
}

// prepared returns the request the transport will send: a copy owned by this
// instrumentation, carrying the span and, when the target asked for it and the
// caller set no valid trace header of its own, the W3C parent.
//
// A caller that already propagated a trace keeps the header it set, and work
// with no retained parent starts a trace of its own rather than borrowing one
// from somewhere else.
func prepared(request *http.Request, ctx context.Context, target Target) *http.Request {
	cloned := request.Clone(ctx)
	if target.Propagate && !hasValidTraceParent(cloned.Header.Get(traceParentHeader)) {
		propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(cloned.Header))
	}
	return cloned
}

// spanName is "<METHOD> <host>". The path is omitted on purpose: these
// endpoints carry business identifiers, and the portal groups dependencies by
// name, so a name that varies per record would produce one group per record.
func spanName(request *http.Request) string {
	host := request.URL.Host
	if host == "" {
		host = request.Host
	}
	if host == "" {
		return request.Method
	}
	return request.Method + " " + host
}

// attributes are the bounded values that fill the portal's dependency Target
// and ResultCode columns.
func attributes(request *http.Request, target Target) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String(attrMethod, request.Method),
	}
	if host := request.URL.Hostname(); host != "" {
		attrs = append(attrs, attribute.String(attrServerAddress, host))
	}
	if port, err := strconv.Atoi(request.URL.Port()); err == nil && port > 0 {
		attrs = append(attrs, attribute.Int(attrServerPort, port))
	}
	if scheme := request.URL.Scheme; scheme != "" {
		attrs = append(attrs, attribute.String(attrURLScheme, scheme))
	}
	if target.Peer != "" {
		attrs = append(attrs, attribute.String(attrPeer, target.Peer))
	}
	if target.Operation != "" {
		attrs = append(attrs, attribute.String(attrOperation, target.Operation))
	}
	return attrs
}

// outcomeOf classifies a transport failure. A cancelled attempt is a shutdown,
// not an endpoint defect, and the two are reported apart so a restart does not
// read as a broken dependency.
func outcomeOf(err error) string {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return OutcomeCancelled
	}
	return OutcomeFailure
}

// Attempt is one open dependency span. The zero value records nothing, which is
// what a disabled reporter returns, so a caller never branches on whether
// telemetry is on.
type Attempt struct {
	span     trace.Span
	reporter *Reporter
	started  time.Time
	target   Target
	method   string
	// once is shared with the response body, so the failed read, the close and
	// the caller cannot each end the same attempt. The first answer wins.
	once *sync.Once
}

// answered wraps the response body so the attempt ends with it.
func (a Attempt) answered(response *http.Response) Attempt {
	response.Body = &attemptBody{body: response.Body, attempt: a, status: response.StatusCode}
	return a
}

// End closes the span with a bounded outcome and the status the boundary
// observed, which is zero when it has none. A failure or a cancellation marks
// the span failed; nothing else does.
//
// No error value is passed in on purpose: an error's text carries URLs,
// identifiers and downstream answers. The outcome already says what an operator
// needs.
//
// A second call is a no-op: the attempt is ended by whoever gets there first -
// the failed read, the deferred close or the caller classifying the answer.
func (a Attempt) End(outcome string, statusCode int) {
	if a.span == nil {
		return
	}
	a.once.Do(func() { a.finish(outcome, statusCode) })
}

// finish is the one ending of a span and its measurement.
func (a Attempt) finish(outcome string, statusCode int) {
	if statusCode > 0 {
		a.span.SetAttributes(attribute.Int(attrStatus, statusCode))
	}
	a.span.SetAttributes(attribute.String(attrOutcome, outcome))
	if failed(outcome) {
		a.span.SetStatus(codes.Error, outcome)
	}
	a.span.End()
	a.reporter.record(a.target, a.method, outcome, time.Since(a.started))
}

// failed is the classification the span status and the portal's success column
// both read.
func failed(outcome string) bool {
	return outcome != OutcomeSuccess
}

// record adds one operation and one duration with the same bounded attributes.
// The observer context is the background: a measurement is never cancelled by
// the work it measures, which may be ending because its context did.
func (r *Reporter) record(target Target, method, outcome string, elapsed time.Duration) {
	attrs := []attribute.KeyValue{
		attribute.String(attrOutcome, outcome),
		attribute.String(attrMethod, method),
	}
	if target.Peer != "" {
		attrs = append(attrs, attribute.String(attrPeer, target.Peer))
	}
	if target.Operation != "" {
		attrs = append(attrs, attribute.String(attrOperation, target.Operation))
	}
	measure := metric.WithAttributes(attrs...)
	if r.operations != nil {
		r.operations.Add(context.Background(), 1, measure)
	}
	if r.durations != nil {
		r.durations.Record(context.Background(), float64(elapsed)/float64(time.Millisecond), measure)
	}
}

// attemptBody is the body of one answered attempt. It ends that attempt with the
// answer's own status when it is closed, or with a transport outcome when the
// read fails.
//
// Reading to the end does not end the attempt: the caller still has to decide
// what the answer means. The guard this body shares with the attempt makes the
// ending single, so whichever finishes first - the failed read, the caller's own
// classification or the close - is the outcome recorded.
//
// Close does not require the body to have been read to its end. Closing before
// EOF is the caller abandoning the rest of the answer, which is a decision, not
// a defect in the endpoint; only a read that fails says the exchange broke.
//
// A caller that abandons the body without closing it leaves the span unended,
// which is the same contract net/http already has for connections.
type attemptBody struct {
	body    io.ReadCloser
	attempt Attempt
	status  int
}

func (b *attemptBody) Read(buffer []byte) (int, error) {
	read, err := b.body.Read(buffer)
	switch {
	case err == nil, errors.Is(err, io.EOF):
		// A complete body is not yet a usable answer; Close ends the attempt
		// after the caller has had its say.
	case errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		b.attempt.End(OutcomeCancelled, b.status)
	default:
		b.attempt.End(OutcomeFailure, b.status)
	}
	return read, err
}

// Close ends an attempt the caller did not classify itself, using the status the
// answer carried. Its own error is not reported: a body that was read to its end
// carries no answer of its own, and a transport failure has already surfaced on
// Read, so turning a Close error into an outcome would relabel a boundary that
// behaved.
//
// How much of the body was read is deliberately not part of the verdict: this
// package cannot control how much a caller reads, and http.Client closes the
// intermediate response of a redirect itself without draining it, so requiring
// EOF would report every redirect as a failed dependency. A caller whose answer
// must be judged by its content says so through Do's Attempt, before the body is
// closed.
func (b *attemptBody) Close() error {
	if b.status >= 400 {
		b.attempt.End(OutcomeFailure, b.status)
	} else {
		b.attempt.End(OutcomeSuccess, b.status)
	}
	return b.body.Close()
}

// hasValidTraceParent reports whether a header value is a trace header this
// process can honour. An invalid one is replaced rather than forwarded: a
// malformed parent would make the receiving service drop the trace anyway.
func hasValidTraceParent(value string) bool {
	if value == "" {
		return false
	}
	carrier := propagation.HeaderCarrier{http.CanonicalHeaderKey(traceParentHeader): []string{value}}
	extracted := propagation.TraceContext{}.Extract(context.Background(), carrier)
	spanContext := trace.SpanContextFromContext(extracted)
	return spanContext.IsValid() && spanContext.IsRemote()
}
