// Package inflight tracks operations that a peer reports as started and later
// as finished, and reports each one as exactly one client span.
//
// The shape is one every client that reports its own attempts converges on: an
// attempt is identified by the connection it was sent on together with the
// identifier the peer assigned it, the start and the terminal event are paired
// through that key, and the table holding the open spans is bounded so an
// attempt whose terminal event never arrives cannot hold a span for the life of
// the process.
//
// What a span is called, which value names the remote system, and how many
// attempts may be open at once are the caller's policy. This package names no
// command, no collection and no peer of its own: it attaches only the
// coordinates the semantic conventions define, and only when the caller
// supplied them.
package inflight

import (
	"context"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Attempt is one operation a peer reported as started.
//
// Connection and Request identify it: the request identifier alone repeats
// across connections, so both halves are needed to pair the terminal event with
// this start. Every other field is optional; an empty one is omitted from the
// span rather than rendered as an empty value.
type Attempt struct {
	// Connection is the connection the operation was sent on.
	Connection string
	// Request is the identifier the peer assigned to the operation.
	Request int64
	// Operation is the class the operation is reported under. An empty value
	// means the caller does not report it under a name of its own: the span
	// still opens, and no operation attribute is attached.
	Operation string
	// Namespace is the database or equivalent namespace the operation ran
	// against. It is the deployment's own name, never a caller's value.
	Namespace string
	// Collection is the collection the operation named, when the caller decided
	// it is safe to report. An empty value omits the attribute.
	Collection string
}

// Policy is what the caller decides about the spans, as opposed to how they are
// paired and ended, which is what this package owns.
type Policy struct {
	// Name is the span name for one attempt. A nil Name uses the operation, so
	// an attempt with no operation falls back to an empty name.
	Name func(Attempt) string
	// System is the value reported as db.system, for example "mongodb". Empty
	// omits the attribute.
	System string
	// Peer is the value reported as peer.service: the logical name of the
	// remote end, never an address or a URI, which would carry a credential.
	// Empty omits the attribute.
	Peer string
	// MaxInflight bounds the attempts one tracker may have open at once. Zero
	// or negative tracks every attempt the caller reports.
	MaxInflight int
}

// key identifies one attempt. Both halves are needed: a request identifier is
// only unique per connection.
type key struct {
	connection string
	request    int64
}

// Tracker pairs the start and terminal events of the attempts a client reports
// and holds one open span per in-flight attempt. It is safe for concurrent use:
// the client reports from its own goroutines.
type Tracker struct {
	tracer trace.Tracer
	// server is the endpoint the client dials, reported as server.address. It is
	// one host standing for the deployment rather than the configured string: a
	// URI would carry the password.
	server string
	policy Policy

	mu      sync.Mutex
	pending map[key]trace.Span
}

// New builds a tracker over the tracer. A nil tracer yields a tracker that is
// disabled rather than absent, so a caller can either keep it, where every
// method records nothing, or drop it, where nothing is installed; see Enabled.
func New(tracer trace.Tracer, server string, policy Policy) *Tracker {
	return &Tracker{
		tracer:  tracer,
		server:  server,
		policy:  policy,
		pending: make(map[key]trace.Span),
	}
}

// Enabled reports whether this tracker records anything. It is what lets a
// caller decide between installing it and installing nothing.
func (t *Tracker) Enabled() bool {
	return t != nil && t.tracer != nil
}

// Start opens the span for one attempt and remembers it under the attempt's
// identifiers.
//
// A key the client reuses replaces its entry in place and ends the earlier
// span: reuse happens only after an identifier wraps, and the earlier attempt
// would otherwise stay open forever. An attempt past the bound is not reported
// at all rather than counted and dropped, because telemetry never grows the
// process it measures.
func (t *Tracker) Start(ctx context.Context, attempt Attempt) {
	if !t.Enabled() {
		return
	}
	name := attempt.Operation
	if t.policy.Name != nil {
		name = t.policy.Name(attempt)
	}
	attributes := t.attributes(attempt)

	// The bound and the recording are one decision. Checking the table in one
	// critical section and inserting in another lets concurrent attempts each
	// see room on the last free slot, and the process then tracks more open
	// spans than the bound allows. Holding the section while the span is created
	// is what keeps the bound true: the only code that runs there is the
	// handler's own OnStart, and a span processor that blocks would already be
	// on the reporting path.
	k := key{connection: attempt.Connection, request: attempt.Request}
	t.mu.Lock()
	previous, reused := t.pending[k]
	if !reused && t.policy.MaxInflight > 0 && len(t.pending) >= t.policy.MaxInflight {
		t.mu.Unlock()
		return
	}
	_, span := t.tracer.Start(ctx, name, trace.WithSpanKind(trace.SpanKindClient))
	// The coordinates are set after the start rather than passed as start
	// options: what a processor reads is the ended span, and one sequence for
	// every caller is what keeps the reported order the same across callers.
	span.SetAttributes(attributes...)
	t.pending[k] = span
	t.mu.Unlock()
	if reused {
		previous.End()
	}
}

// Finish ends the attempt the identifiers name. An attempt that is not tracked
// is ignored: a terminal event without its start is the client's business, and
// a terminal event reported twice is already answered.
//
// codes.Unset is what the caller passes for a completed operation: an unset
// status is what the exporter reads as success, and setting it would claim a
// judgement the span data already carries. Any other status is set before the
// span ends.
func (t *Tracker) Finish(connection string, request int64, status codes.Code) {
	if t == nil {
		return
	}
	k := key{connection: connection, request: request}
	t.mu.Lock()
	span, tracked := t.pending[k]
	delete(t.pending, k)
	t.mu.Unlock()
	if !tracked {
		return
	}
	if status != codes.Unset {
		span.SetStatus(status, "")
	}
	span.End()
}

// Tracked reports how many attempts are open. It is the observable form of what
// proves a finished attempt was released, which no callback visible from
// outside can show.
func (t *Tracker) Tracked() int {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.pending)
}

// attributes composes the span's coordinates, omitting every one the caller did
// not supply.
func (t *Tracker) attributes(attempt Attempt) []attribute.KeyValue {
	attributes := make([]attribute.KeyValue, 0, 6)
	if t.policy.System != "" {
		attributes = append(attributes, attribute.String("db.system", t.policy.System))
	}
	if t.policy.Peer != "" {
		attributes = append(attributes, attribute.String("peer.service", t.policy.Peer))
	}
	if t.server != "" {
		attributes = append(attributes, attribute.String("server.address", t.server))
	}
	if attempt.Namespace != "" {
		attributes = append(attributes, attribute.String("db.namespace", attempt.Namespace))
	}
	if attempt.Operation != "" {
		attributes = append(attributes, attribute.String("db.operation.name", attempt.Operation))
	}
	if attempt.Collection != "" {
		attributes = append(attributes, attribute.String("db.collection.name", attempt.Collection))
	}
	return attributes
}
