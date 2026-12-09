// Package telemetry holds the parts of OpenTelemetry wiring every service needs
// and no service can shape differently: the operation a span belongs to, and
// the Go runtime gauges. Building the providers from a service's own
// configuration is not here - that reads a service's settings, and the export
// switches differ by deployment.
package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/emmansun/svcbase/platform/telemetry/azuremonitor"
)

// attrOperationName is the span attribute carrying the operation a span belongs
// to. Application Insights files a dependency under the operation its envelope
// names, so without it a store, broker or peer call reads as an operation of its
// own - `mongodb find` - and the dependency blade cannot be filtered by the
// request an operator is actually chasing.
//
// The key is our own namespace, not a vendor convention the exporter has to
// interpret, and it is read from the exporter rather than repeated beside it:
// the two halves ship in one module, so a rename cannot drift.
const attrOperationName = azuremonitor.OperationNameAttribute

// operationNameKey carries the operation a span belongs to down a context. A
// span started with it is one step of that operation; a span started without it
// opens an operation of its own.
type operationNameKey struct{}

// operationRef is the operation a span belongs to, as seen from inside it. A
// resolver, when set, is asked every time a name is needed instead of being
// read once: a served request is named after a route the router matches while
// the request runs, so its envelope carries the final name only once it ends,
// and the spans it starts have to read the same name.
type operationRef struct {
	name    string
	resolve func() string
}

// current is the operation name to record now.
func (r operationRef) current() string {
	if r.resolve != nil {
		if name := r.resolve(); name != "" {
			return name
		}
	}
	return r.name
}

// operationTracer stamps the operation onto every span it starts and hands the
// context on carrying it.
//
// A boundary span - a served request, or a consumed delivery where the service
// has one - always opens a new operation, whatever its context held: that is
// where this process took the work over rather than continued it. Every other
// span inherits the nearest enclosing operation, which is what makes a store
// call part of the request that caused it.
type operationTracer struct{ trace.Tracer }

// NewOperationTracer wraps the tracer that resolves span names, so every span it
// starts carries the operation it belongs to. A nil tracer stays nil: a caller
// that records nothing keeps recording nothing.
func NewOperationTracer(tracer trace.Tracer) trace.Tracer {
	if tracer == nil {
		return nil
	}
	return operationTracer{Tracer: tracer}
}

// WithOperationName registers the operation the spans started from this
// context belong to, resolved whenever a name is needed. It exists for a
// boundary whose own name is not known when it starts - the HTTP middleware
// starts the request span with the method and learns the route template while
// the request runs - because what the request causes has to be filed under the
// route, not under the verb.
func WithOperationName(ctx context.Context, resolve func() string) context.Context {
	if resolve == nil {
		return ctx
	}
	ref, _ := ctx.Value(operationNameKey{}).(operationRef)
	ref.resolve = resolve
	return context.WithValue(ctx, operationNameKey{}, ref)
}

// Start resolves the operation name before the span is created, so the
// attribute is part of the span rather than a late mutation. A boundary that
// only learns its name at the end stamps it as it ends instead.
func (t operationTracer) Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	ref, _ := ctx.Value(operationNameKey{}).(operationRef)
	config := trace.NewSpanStartConfig(opts...)
	boundary := false
	switch config.SpanKind() {
	case trace.SpanKindServer, trace.SpanKindConsumer:
		boundary = true
	}
	if boundary {
		// This process took the work over, so the operation starts here. Only a
		// resolver the caller registered survives: the span may learn its own
		// name later, and the spans it starts have to read that name.
		ref = operationRef{resolve: ref.resolve}
	}
	if ref.name == "" && ref.resolve == nil {
		ref.name = name
	}

	ctx, span := t.Tracer.Start(ctx, name, opts...)
	if boundary && ref.resolve != nil {
		span = lateOperation{Span: span, ref: ref}
	} else {
		span.SetAttributes(attribute.String(attrOperationName, ref.current()))
	}
	return context.WithValue(ctx, operationNameKey{}, ref), span
}

// lateOperation stamps the operation onto its span as it ends. The attribute
// has to carry the name the envelope ends up with, and a request whose route is
// matched while it runs only knows that name at the end.
type lateOperation struct {
	trace.Span
	ref operationRef
}

func (s lateOperation) End(opts ...trace.SpanEndOption) {
	if name := s.ref.current(); name != "" {
		s.Span.SetAttributes(attribute.String(attrOperationName, name))
	}
	s.Span.End(opts...)
}
