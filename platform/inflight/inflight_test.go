package inflight

import (
	"context"
	"sync"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func newTracerProvider(t *testing.T) (*sdktrace.TracerProvider, *tracetest.SpanRecorder) {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	return sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)), recorder
}

func newTracker(t *testing.T) (*Tracker, *tracetest.SpanRecorder) {
	t.Helper()
	provider, recorder := newTracerProvider(t)
	return New(provider.Tracer("test"), "db.example.com", Policy{
		Name:   func(attempt Attempt) string { return "op " + attempt.Operation },
		System: "store",
		Peer:   "store",
	}), recorder
}

func attributesOf(span sdktrace.ReadOnlySpan) map[string]string {
	attributes := map[string]string{}
	for _, kv := range span.Attributes() {
		attributes[string(kv.Key)] = kv.Value.Emit()
	}
	return attributes
}

// TestOneAttemptIsOneClientSpan pins the shape a dependency needs: client kind,
// the caller's name, and the coordinates a backend groups by.
func TestOneAttemptIsOneClientSpan(t *testing.T) {
	tracker, recorder := newTracker(t)

	tracker.Start(context.Background(), Attempt{
		Connection: "conn-1",
		Request:    7,
		Operation:  "read",
		Namespace:  "ns",
		Collection: "things",
	})
	if got := tracker.Tracked(); got != 1 {
		t.Fatalf("tracked = %d, want 1 while the attempt is open", got)
	}
	tracker.Finish("conn-1", 7, codes.Unset)

	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1", len(spans))
	}
	span := spans[0]
	if span.SpanKind() != trace.SpanKindClient {
		t.Fatalf("kind = %v, want client", span.SpanKind())
	}
	if span.Name() != "op read" {
		t.Fatalf("name = %q, want %q", span.Name(), "op read")
	}
	want := map[string]string{
		"db.system":          "store",
		"peer.service":       "store",
		"server.address":     "db.example.com",
		"db.namespace":       "ns",
		"db.operation.name":  "read",
		"db.collection.name": "things",
	}
	got := attributesOf(span)
	for key, value := range want {
		if got[key] != value {
			t.Fatalf("attr %s = %q, want %q", key, got[key], value)
		}
	}
	if code := span.Status().Code; code == codes.Error {
		t.Fatal("a completed attempt was reported as an error")
	}
	if tracker.Tracked() != 0 {
		t.Fatalf("tracked = %d after the terminal event, want none", tracker.Tracked())
	}
}

// TestEmptyFieldsAreOmitted keeps an absent value out of the span instead of
// rendering it as an empty string.
func TestEmptyFieldsAreOmitted(t *testing.T) {
	provider, recorder := newTracerProvider(t)
	tracker := New(provider.Tracer("test"), "", Policy{
		Name: func(Attempt) string { return "unnamed" },
	})

	tracker.Start(context.Background(), Attempt{Connection: "c", Request: 1})
	tracker.Finish("c", 1, codes.Unset)

	attributes := attributesOf(recorder.Ended()[0])
	for key := range attributes {
		if attributes[key] == "" {
			t.Fatalf("attribute %q was recorded empty", key)
		}
	}
	if _, recorded := attributes["db.operation.name"]; recorded {
		t.Fatal("an absent operation was reported as a dimension")
	}
}

// TestTheNameFallsBackToTheOperation is the behaviour a caller gets by leaving
// Policy.Name nil.
func TestTheNameFallsBackToTheOperation(t *testing.T) {
	provider, recorder := newTracerProvider(t)
	tracker := New(provider.Tracer("test"), "", Policy{})

	tracker.Start(context.Background(), Attempt{Connection: "c", Request: 1, Operation: "list"})
	tracker.Finish("c", 1, codes.Unset)

	if got := recorder.Ended()[0].Name(); got != "list" {
		t.Fatalf("name = %q, want the operation", got)
	}
}

// TestConcurrentAttemptsStayDistinct guards the pair of identifiers: the
// request id alone repeats across connections.
func TestConcurrentAttemptsStayDistinct(t *testing.T) {
	tracker, recorder := newTracker(t)
	attempts := []Attempt{
		{Connection: "conn-1", Request: 1, Operation: "a"},
		{Connection: "conn-2", Request: 1, Operation: "b"},
		{Connection: "conn-1", Request: 2, Operation: "c"},
	}
	for _, attempt := range attempts {
		tracker.Start(context.Background(), attempt)
	}
	if got := tracker.Tracked(); got != len(attempts) {
		t.Fatalf("tracked = %d, want %d", got, len(attempts))
	}
	// Finish in a different order than the starts: the pairing is by key, not
	// by arrival.
	tracker.Finish("conn-1", 2, codes.Unset)
	tracker.Finish("conn-2", 1, codes.Unset)
	tracker.Finish("conn-1", 1, codes.Unset)

	if got := len(recorder.Ended()); got != len(attempts) {
		t.Fatalf("spans = %d, want %d", got, len(attempts))
	}
	if got := tracker.Tracked(); got != 0 {
		t.Fatalf("tracked = %d, want none", got)
	}
}

// TestEveryTerminalPathReleasesTheAttempt covers a completed and a failed
// attempt through the one path that ends them.
func TestEveryTerminalPathReleasesTheAttempt(t *testing.T) {
	tracker, recorder := newTracker(t)
	for i, status := range []codes.Code{codes.Unset, codes.Error} {
		tracker.Start(context.Background(), Attempt{Connection: "c", Request: int64(i), Operation: "op"})
		tracker.Finish("c", int64(i), status)
	}
	if got := tracker.Tracked(); got != 0 {
		t.Fatalf("tracked = %d, want none", got)
	}
	spans := recorder.Ended()
	if len(spans) != 2 {
		t.Fatalf("spans = %d, want 2", len(spans))
	}
	if spans[0].Status().Code == codes.Error {
		t.Fatal("the completed attempt was marked failed")
	}
	if spans[1].Status().Code != codes.Error {
		t.Fatalf("status = %v, want error", spans[1].Status().Code)
	}
}

// TestATerminalEventWithoutAStartIsIgnored is the pairing contract from the
// other side.
func TestATerminalEventWithoutAStartIsIgnored(t *testing.T) {
	tracker, recorder := newTracker(t)
	tracker.Finish("unknown", 99, codes.Error)
	if got := len(recorder.Ended()); got != 0 {
		t.Fatalf("spans = %d, want none", got)
	}
}

// TestAReusedIdentifierEndsTheEarlierAttempt: a client reuses the pair only
// after an identifier wraps, and the earlier span would otherwise never end.
func TestAReusedIdentifierEndsTheEarlierAttempt(t *testing.T) {
	tracker, recorder := newTracker(t)

	tracker.Start(context.Background(), Attempt{Connection: "c", Request: 5, Operation: "first"})
	tracker.Start(context.Background(), Attempt{Connection: "c", Request: 5, Operation: "second"})

	if got := tracker.Tracked(); got != 1 {
		t.Fatalf("tracked = %d, want the newer attempt only", got)
	}
	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("ended spans = %d, want the replaced one", len(spans))
	}
	if spans[0].Name() != "op first" {
		t.Fatalf("ended span = %q, want the earlier attempt", spans[0].Name())
	}

	tracker.Finish("c", 5, codes.Unset)
	if got := tracker.Tracked(); got != 0 {
		t.Fatalf("tracked = %d, want none", got)
	}
	if got := len(recorder.Ended()); got != 2 {
		t.Fatalf("ended spans = %d, want both", got)
	}
}

// TestSaturatedTrackingStartsNoSpan is the bound from the outside.
func TestSaturatedTrackingStartsNoSpan(t *testing.T) {
	provider, recorder := newTracerProvider(t)
	tracker := New(provider.Tracer("test"), "", Policy{
		Name:        func(attempt Attempt) string { return attempt.Operation },
		MaxInflight: 2,
	})

	for i := 0; i < 3; i++ {
		tracker.Start(context.Background(), Attempt{Connection: "c", Request: int64(i), Operation: "op"})
	}
	if got := tracker.Tracked(); got != 2 {
		t.Fatalf("tracked = %d, want the bound", got)
	}
	tracker.Finish("c", 0, codes.Unset)
	tracker.Finish("c", 1, codes.Unset)
	if got := len(recorder.Ended()); got != 2 {
		t.Fatalf("spans = %d, want 2: the attempt past the bound is not reported", got)
	}
}

// TestTheBoundIsDecidedTogetherWithTheSpan is the concurrency property: the
// check and the insert are one critical section, so a burst cannot exceed the
// bound even though every attempt sees room on the last free slot.
func TestTheBoundIsDecidedTogetherWithTheSpan(t *testing.T) {
	const bound = 8
	provider, recorder := newTracerProvider(t)
	tracker := New(provider.Tracer("test"), "", Policy{
		Name:        func(attempt Attempt) string { return attempt.Operation },
		MaxInflight: bound,
	})

	var start sync.WaitGroup
	start.Add(1)
	var done sync.WaitGroup
	for i := 0; i < bound*4; i++ {
		done.Add(1)
		go func(i int) {
			defer done.Done()
			start.Wait()
			tracker.Start(context.Background(), Attempt{Connection: "c", Request: int64(i), Operation: "op"})
		}(i)
	}
	start.Done()
	done.Wait()

	if got := tracker.Tracked(); got != bound {
		t.Fatalf("tracked = %d, want exactly the bound %d", got, bound)
	}
	if got := len(recorder.Started()); got != bound {
		t.Fatalf("started spans = %d, want %d", got, bound)
	}
}

// TestTheSpanJoinsTheCallerTrace is what puts the call under the operation that
// issued it rather than in an orphan trace.
func TestTheSpanJoinsTheCallerTrace(t *testing.T) {
	provider, recorder := newTracerProvider(t)
	tracker := New(provider.Tracer("test"), "", Policy{
		Name: func(attempt Attempt) string { return attempt.Operation },
	})

	ctx, parent := provider.Tracer("test").Start(context.Background(), "operation")
	tracker.Start(ctx, Attempt{Connection: "c", Request: 1, Operation: "op"})
	tracker.Finish("c", 1, codes.Unset)

	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1", len(spans))
	}
	if got, want := spans[0].Parent().SpanID(), parent.SpanContext().SpanID(); got != want {
		t.Fatalf("parent span id = %s, want %s", got, want)
	}
	parent.End()
}

// TestADisabledTrackerRecordsNothing keeps the deployment that injects no
// tracer on one code path.
func TestADisabledTrackerRecordsNothing(t *testing.T) {
	tracker := New(nil, "host", Policy{Name: func(Attempt) string { return "op" }})
	if tracker.Enabled() {
		t.Fatal("a tracker built without a tracer reports itself enabled")
	}
	tracker.Start(context.Background(), Attempt{Connection: "c", Request: 1, Operation: "op"})
	tracker.Finish("c", 1, codes.Error)
	if got := tracker.Tracked(); got != 0 {
		t.Fatalf("tracked = %d, want none", got)
	}

	var absent *Tracker
	if absent.Enabled() {
		t.Fatal("a nil tracker reports itself enabled")
	}
	absent.Start(context.Background(), Attempt{})
	absent.Finish("c", 1, codes.Unset)
	if got := absent.Tracked(); got != 0 {
		t.Fatalf("tracked = %d, want none", got)
	}
}

// TestPolicyValuesAreTheCallersOwn guards the neutrality of the package: an
// empty policy attaches no coordinate at all.
func TestPolicyValuesAreTheCallersOwn(t *testing.T) {
	provider, recorder := newTracerProvider(t)
	tracker := New(provider.Tracer("test"), "", Policy{})
	tracker.Start(context.Background(), Attempt{Connection: "c", Request: 1})
	tracker.Finish("c", 1, codes.Unset)

	for _, kv := range recorder.Ended()[0].Attributes() {
		switch kv.Key {
		case attribute.Key("db.system"), attribute.Key("peer.service"), attribute.Key("server.address"):
			t.Fatalf("attribute %q was attached although the policy left it empty", kv.Key)
		}
	}
}
