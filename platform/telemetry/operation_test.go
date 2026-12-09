package telemetry

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// newOperationSpans is the in-memory provider these tests read spans from: no
// exporter, no portal and no clock.
func newOperationSpans(t *testing.T) (*sdktrace.TracerProvider, *tracetest.SpanRecorder) {
	t.Helper()
	spans := tracetest.NewSpanRecorder()
	return sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)), spans
}

// operationOf reads one attribute the way the exporter does.
func operationOf(span sdktrace.ReadOnlySpan, key string) (string, bool) {
	for _, kv := range span.Attributes() {
		if string(kv.Key) == key {
			return kv.Value.Emit(), true
		}
	}
	return "", false
}

// TestOperationTracerFilesAClientSpanUnderItsRequest is the shape the portal
// needs: the request keeps its own name and the store call keeps its own name
// too, but the store call also reports the request as the operation it belongs
// to.
func TestOperationTracerFilesAClientSpanUnderItsRequest(t *testing.T) {
	provider, spans := newOperationSpans(t)
	tracer := NewOperationTracer(provider.Tracer("test"))

	ctx, request := tracer.Start(context.Background(), "POST /api/documents",
		trace.WithSpanKind(trace.SpanKindServer))
	_, call := tracer.Start(ctx, "mongodb insert", trace.WithSpanKind(trace.SpanKindClient))
	call.End()
	request.End()

	ended := spans.Ended()
	if len(ended) != 2 {
		t.Fatalf("%d spans ended, want the request and the call", len(ended))
	}
	store := ended[0]
	if store.Name() != "mongodb insert" {
		t.Fatalf("client span name = %q, want the name it was started with", store.Name())
	}
	if got, ok := operationOf(store, attrOperationName); !ok || got != "POST /api/documents" {
		t.Fatalf("client operation = %q (%t), want the enclosing request", got, ok)
	}
	if got, _ := operationOf(ended[1], attrOperationName); got != "POST /api/documents" {
		t.Fatalf("request operation = %q, want its own name", got)
	}
}

// TestOperationTracerFilesAConsumerSpanUnderItsDelivery is the same rule for the
// service that consumes rather than serves: a receive is a boundary, so the work
// it starts is filed under the delivery and not under the caller's operation.
func TestOperationTracerFilesAConsumerSpanUnderItsDelivery(t *testing.T) {
	provider, spans := newOperationSpans(t)
	tracer := NewOperationTracer(provider.Tracer("test"))

	const deliveryName = "ESM/INBOUND receive"
	ctx, delivery := tracer.Start(context.Background(), deliveryName,
		trace.WithSpanKind(trace.SpanKindConsumer))
	_, call := tracer.Start(ctx, "mongo insert", trace.WithSpanKind(trace.SpanKindClient))
	call.End()
	delivery.End()

	ended := spans.Ended()
	if len(ended) != 2 {
		t.Fatalf("%d spans ended, want the delivery and the call", len(ended))
	}
	if got, _ := operationOf(ended[0], attrOperationName); got != deliveryName {
		t.Fatalf("child operation = %q, want the enclosing delivery", got)
	}
	if got, _ := operationOf(ended[1], attrOperationName); got != deliveryName {
		t.Fatalf("delivery operation = %q, want its own name", got)
	}
}

// TestOperationTracerOpensANewOperationAtEveryBoundary is the other half: a
// served request is a new operation even when the context already carried one,
// because that is where this process took the work over rather than continued
// it.
func TestOperationTracerOpensANewOperationAtEveryBoundary(t *testing.T) {
	provider, spans := newOperationSpans(t)
	tracer := NewOperationTracer(provider.Tracer("test"))

	outerCtx, outer := tracer.Start(context.Background(), "GET /api/health",
		trace.WithSpanKind(trace.SpanKindClient))
	ctx, request := tracer.Start(outerCtx, "POST /api/documents",
		trace.WithSpanKind(trace.SpanKindServer))
	_, call := tracer.Start(ctx, "mongodb insert", trace.WithSpanKind(trace.SpanKindClient))
	call.End()
	request.End()
	outer.End()

	ended := spans.Ended()
	if len(ended) != 3 {
		t.Fatalf("%d spans ended, want three", len(ended))
	}
	for _, span := range ended {
		want := "POST /api/documents"
		if span.Name() == "GET /api/health" {
			want = "GET /api/health"
		}
		if got, _ := operationOf(span, attrOperationName); got != want {
			t.Errorf("span %q operation = %q, want %q", span.Name(), got, want)
		}
	}
}

// TestOperationTracerKeepsARootSpanNamedAfterItself covers work this process
// starts on its own: a sweep has no enclosing operation, so it is one.
func TestOperationTracerKeepsARootSpanNamedAfterItself(t *testing.T) {
	provider, spans := newOperationSpans(t)
	tracer := NewOperationTracer(provider.Tracer("test"))

	_, span := tracer.Start(context.Background(), "cleanup sweep")
	span.End()

	ended := spans.Ended()
	if len(ended) != 1 {
		t.Fatalf("%d spans ended, want one", len(ended))
	}
	if got, _ := operationOf(ended[0], attrOperationName); got != "cleanup sweep" {
		t.Fatalf("operation = %q, want the span's own name", got)
	}
}

// TestOperationTracerResolvesALateRoute covers the served request that learns
// its own name while it runs: the middleware starts the span with the method
// alone and only the router knows the template, yet the request and the store
// call it causes have to be filed under the template - never under the bare
// verb, and never under two different names.
func TestOperationTracerResolvesALateRoute(t *testing.T) {
	provider, spans := newOperationSpans(t)
	tracer := NewOperationTracer(provider.Tracer("test"))

	route := ""
	ctx := WithOperationName(context.Background(), func() string { return route })
	ctx, request := tracer.Start(ctx, "GET", trace.WithSpanKind(trace.SpanKindServer))

	// The router matches the request while it runs, before anything it causes.
	route = "GET /api/wallets"
	_, call := tracer.Start(ctx, "mongodb find", trace.WithSpanKind(trace.SpanKindClient))
	call.End()

	request.SetName(route)
	request.End()

	ended := spans.Ended()
	if len(ended) != 2 {
		t.Fatalf("%d spans ended, want the request and the call", len(ended))
	}
	for _, span := range ended {
		if got, ok := operationOf(span, attrOperationName); !ok || got != route {
			t.Errorf("span %q operation = %q (%t), want the matched route %q", span.Name(), got, ok, route)
		}
	}
}

// TestWithOperationNameIgnoresAMissingResolver keeps the middleware honest on
// the disabled path: a request that runs without a routable name must not
// acquire an empty operation because the caller passed nil.
func TestWithOperationNameIgnoresAMissingResolver(t *testing.T) {
	ctx := context.Background()
	if got := WithOperationName(ctx, nil); got != ctx {
		t.Fatal("a nil resolver must return the context it was given")
	}
}

// TestNewOperationTracerKeepsNilNil is the disabled path: a caller that records
// nothing must not start recording something because of a wrapper.
func TestNewOperationTracerKeepsNilNil(t *testing.T) {
	if tracer := NewOperationTracer(nil); tracer != nil {
		t.Fatalf("tracer = %v, want nil", tracer)
	}
}

// TestOperationAttributeIsANameNotAPayload keeps the attribute a dimension: it
// is a route or destination, never a caller's value, so it stays bounded.
func TestOperationAttributeIsANameNotAPayload(t *testing.T) {
	if attrOperationName != "svc.operation.name" {
		t.Fatalf("attribute key = %q, want the documented name", attrOperationName)
	}
	if attribute.Key(attrOperationName) == attribute.Key("ai.operation.name") {
		t.Fatal("the attribute must not reuse the exporter's own tag name")
	}
}
