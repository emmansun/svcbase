package httpdep

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// const validParent is a W3C trace header this process can honour.
const validParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

// stubTransport answers with a fixed response.
type stubTransport struct {
	resp *http.Response
	err  error
}

func (s *stubTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return s.resp, s.err
}

func answered(code int) *http.Response {
	return &http.Response{
		StatusCode: code,
		Status:     http.StatusText(code),
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader("{}")),
	}
}

// failingBody is an answer whose transfer breaks on every read, which is what a
// truncated stream looks like to the caller.
type failingBody struct{ err error }

func (b failingBody) Read([]byte) (int, error) { return 0, b.err }
func (b failingBody) Close() error             { return nil }

func newRecorder(t *testing.T, meter bool) (*Reporter, *tracetest.SpanRecorder, *sdkmetric.ManualReader) {
	t.Helper()
	spans := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	if !meter {
		return NewReporter(provider.Tracer("test"), nil), spans, nil
	}
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	return NewReporter(provider.Tracer("test"), meterProvider), spans, reader
}

func newRequest(t *testing.T, method, target string) *http.Request {
	t.Helper()
	request, err := http.NewRequest(method, target, nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	return request
}

func attributesOf(span sdktrace.ReadOnlySpan) map[string]string {
	attrs := map[string]string{}
	for _, kv := range span.Attributes() {
		attrs[string(kv.Key)] = kv.Value.Emit()
	}
	return attrs
}

// TestTransportReportsOneClientSpanPerRequest pins what the dependency table
// reads: kind, a name that carries no path, and the semantic conventions that
// fill its Target and ResultCode columns.
func TestTransportReportsOneClientSpanPerRequest(t *testing.T) {
	reporter, spans, _ := newRecorder(t, false)
	client := &http.Client{Transport: reporter.Transport(&stubTransport{resp: answered(http.StatusOK)},
		Target{Peer: "fabricca", Operation: "enroll"})}

	request := newRequest(t, http.MethodGet, "https://ca.example.com:7054/api/v1/cainfo?token=must-not-leak")
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	ended := spans.Ended()
	if len(ended) != 1 {
		t.Fatalf("spans = %d, want 1", len(ended))
	}
	span := ended[0]
	if span.SpanKind() != trace.SpanKindClient {
		t.Fatalf("kind = %v, want client", span.SpanKind())
	}
	if got, want := span.Name(), "GET ca.example.com:7054"; got != want {
		t.Fatalf("name = %q, want %q", got, want)
	}
	if strings.Contains(span.Name(), "must-not-leak") {
		t.Fatal("query string leaked into the span name")
	}
	attrs := attributesOf(span)
	want := map[string]string{
		"http.request.method":       http.MethodGet,
		"server.address":            "ca.example.com",
		"server.port":               "7054",
		"url.scheme":                "https",
		"peer.service":              "fabricca",
		"svc.operation":             "enroll",
		"svc.outcome":               OutcomeSuccess,
		"http.response.status_code": "200",
	}
	for key, value := range want {
		if attrs[key] != value {
			t.Errorf("attr %s = %q, want %q", key, attrs[key], value)
		}
	}
	if span.Status().Code == codes.Error {
		t.Fatal("a 200 response was reported as an error")
	}
}

// TestTheAttemptEndsWhenTheCallerClosesTheBody pins the ending and the default
// verdict. The span stays open until Close, and how much of the body was read
// before it is not part of the verdict: closing early is the caller abandoning
// the rest of the answer, so the status line still decides. A read that breaks
// is reported apart, by TestABrokenReadFailsTheAttemptEvenWithAnOKStatus.
func TestTheAttemptEndsWhenTheCallerClosesTheBody(t *testing.T) {
	cases := []struct {
		name   string
		before func(io.Reader)
	}{
		{"not read at all", func(io.Reader) {}},
		{"read in part", func(body io.Reader) { _, _ = io.ReadFull(body, make([]byte, 1)) }},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			reporter, spans, _ := newRecorder(t, false)
			client := &http.Client{Transport: reporter.Transport(&stubTransport{resp: answered(http.StatusOK)}, Target{Peer: "oss"})}

			response, err := client.Do(newRequest(t, http.MethodGet, "https://store.example.com/object"))
			if err != nil {
				t.Fatalf("do: %v", err)
			}
			testCase.before(response.Body)
			if len(spans.Ended()) != 0 {
				t.Fatal("the span ended before the body was closed")
			}
			if err := response.Body.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			ended := spans.Ended()
			if len(ended) != 1 {
				t.Fatalf("spans = %d, want 1", len(ended))
			}
			if got := attributesOf(ended[0])["svc.outcome"]; got != OutcomeSuccess {
				t.Fatalf("outcome = %q, want success for a 200 the caller closed", got)
			}
		})
	}
}

// TestABrokenReadFailsTheAttemptEvenWithAnOKStatus is the half a status line
// cannot describe: a 200 whose stream breaks is a failed dependency, and the
// failure is recorded when the read fails rather than when the body is closed.
func TestABrokenReadFailsTheAttemptEvenWithAnOKStatus(t *testing.T) {
	reporter, spans, _ := newRecorder(t, false)
	response := answered(http.StatusOK)
	response.Body = failingBody{err: errors.New("unexpected EOF")}
	client := &http.Client{Transport: reporter.Transport(&stubTransport{resp: response}, Target{Peer: "oss"})}

	answer, err := client.Do(newRequest(t, http.MethodGet, "https://store.example.com/object"))
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	if _, readErr := io.ReadAll(answer.Body); readErr == nil {
		t.Fatal("expected the broken body to surface on read")
	}
	ended := spans.Ended()
	if len(ended) != 1 {
		t.Fatalf("spans = %d, want 1: the failed read ends the attempt", len(ended))
	}
	if got := attributesOf(ended[0])["svc.outcome"]; got != OutcomeFailure {
		t.Fatalf("outcome = %q, want failure", got)
	}
	if ended[0].Status().Code != codes.Error {
		t.Fatalf("status = %v, want error", ended[0].Status().Code)
	}
	if err := answer.Body.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

// TestAnErrorStatusFailsTheAttempt keeps a rejected call visible as a failure
// instead of a silently successful dependency.
func TestAnErrorStatusFailsTheAttempt(t *testing.T) {
	for _, code := range []int{http.StatusUnauthorized, http.StatusInternalServerError} {
		reporter, spans, _ := newRecorder(t, false)
		client := &http.Client{Transport: reporter.Transport(&stubTransport{resp: answered(code)}, Target{Peer: "peer"})}

		response, err := client.Do(newRequest(t, http.MethodPost, "https://example.com/api"))
		if err != nil {
			t.Fatalf("do: %v", err)
		}
		_ = response.Body.Close()

		span := spans.Ended()[0]
		if span.Status().Code != codes.Error {
			t.Fatalf("status %d produced %v, want error", code, span.Status().Code)
		}
		if got := attributesOf(span)["svc.outcome"]; got != OutcomeFailure {
			t.Fatalf("outcome = %q, want failure", got)
		}
	}
}

// TestATransportFailureIsReportedWithoutDetail verifies a transport error marks
// the span failed but never copies the error text, which embeds the full URL.
func TestATransportFailureIsReportedWithoutDetail(t *testing.T) {
	reporter, spans, _ := newRecorder(t, false)
	stub := &stubTransport{err: errors.New("dial https://user:secret@host/api?token=secret: refused")}
	client := &http.Client{Transport: reporter.Transport(stub, Target{Peer: "peer"})}

	if _, err := client.Do(newRequest(t, http.MethodGet, "https://host/api")); err == nil {
		t.Fatal("expected the transport error to surface")
	}

	span := spans.Ended()[0]
	if span.Status().Code != codes.Error {
		t.Fatalf("status = %v, want error", span.Status().Code)
	}
	if len(span.Events()) != 0 {
		t.Fatalf("events = %d, want 0: the error text must not be recorded", len(span.Events()))
	}
}

// TestTheAttemptKeepsTheCallersParent makes the dependency show up under the
// request in the application map instead of as an orphan trace.
func TestTheAttemptKeepsTheCallersParent(t *testing.T) {
	reporter, spans, _ := newRecorder(t, false)
	client := &http.Client{Transport: reporter.Transport(&stubTransport{resp: answered(http.StatusOK)}, Target{Peer: "peer"})}

	ctx, parent := sdktrace.NewTracerProvider().Tracer("test").
		Start(context.Background(), "operation")
	response, err := client.Do(newRequest(t, http.MethodGet, "https://host/api").WithContext(ctx))
	if err != nil {
		parent.End()
		t.Fatalf("do: %v", err)
	}
	_ = response.Body.Close()

	ended := spans.Ended()
	if len(ended) != 1 {
		parent.End()
		t.Fatalf("spans = %d, want 1 before the parent ends", len(ended))
	}
	if got, want := ended[0].Parent().SpanID(), parent.SpanContext().SpanID(); got != want {
		t.Fatalf("parent span id = %s, want %s", got, want)
	}
	parent.End()
}

func TestANilReporterPassesThrough(t *testing.T) {
	base := &stubTransport{resp: answered(http.StatusOK)}
	var reporter *Reporter
	if got := reporter.Transport(base, Target{Peer: "peer"}); got != http.RoundTripper(base) {
		t.Fatalf("Transport(nil) = %v, want the base transport unchanged", got)
	}
	client := &http.Client{Transport: base}
	response, _, err := reporter.Do(context.Background(), client, newRequest(t, http.MethodGet, "https://host/api"), Target{})
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	_ = response.Body.Close()
}

// TestATransportWithoutTracerIsReturnedUnchanged guards the disabled path: a
// process that records nothing must not pay for a wrapper.
func TestATransportWithoutTracerIsReturnedUnchanged(t *testing.T) {
	base := &stubTransport{}
	reporter := NewReporter(nil, nil)
	if got := reporter.Transport(base, Target{Peer: "peer"}); got != http.RoundTripper(base) {
		t.Fatal("a reporter without a tracer wrapped the transport")
	}
}

// TestANilBaseUsesTheDefaultTransport guards the other nil path: a client whose
// Transport field is set must never carry a nil inner round tripper.
func TestANilBaseUsesTheDefaultTransport(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	reporter, spans, _ := newRecorder(t, false)
	client := &http.Client{Transport: reporter.Transport(nil, Target{Peer: "peer"})}
	response, err := client.Get(server.URL)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	_ = response.Body.Close()
	if ended := spans.Ended(); len(ended) != 1 {
		t.Fatalf("spans = %d, want 1", len(ended))
	}
}

// TestDoLetsTheCallerClassifyTheAnswer is the business boundary: a 200 whose
// body is unusable is the caller's answer to give, and it wins over the status.
func TestDoLetsTheCallerClassifyTheAnswer(t *testing.T) {
	reporter, spans, _ := newRecorder(t, false)
	response, attempt, err := reporter.Do(context.Background(), &http.Client{Transport: &stubTransport{resp: answered(http.StatusOK)}},
		newRequest(t, http.MethodGet, "https://host/api"), Target{Peer: "console", Operation: "fetch"})
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	attempt.End(OutcomeFailure, response.StatusCode)
	_ = response.Body.Close()

	ended := spans.Ended()
	if len(ended) != 1 {
		t.Fatalf("spans = %d, want 1", len(ended))
	}
	if got := attributesOf(ended[0])["svc.outcome"]; got != OutcomeFailure {
		t.Fatalf("outcome = %q, want the caller's failure", got)
	}
}

// TestEndingTwiceKeepsTheFirstAnswer pins the guard shared with the body.
func TestEndingTwiceKeepsTheFirstAnswer(t *testing.T) {
	reporter, spans, _ := newRecorder(t, false)
	response, attempt, err := reporter.Do(context.Background(), &http.Client{Transport: &stubTransport{resp: answered(http.StatusInternalServerError)}},
		newRequest(t, http.MethodGet, "https://host/api"), Target{Peer: "console"})
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	attempt.End(OutcomeSuccess, 0)

	if got := attributesOf(spans.Ended()[0])["svc.outcome"]; got != OutcomeFailure {
		t.Fatalf("outcome = %q, want the close's failure", got)
	}
}

// TestACancelledAttemptIsNotAFailure keeps a shutdown apart from an endpoint
// defect: the span still records the cancellation, but as its own outcome.
func TestACancelledAttemptIsNotAFailure(t *testing.T) {
	reporter, spans, _ := newRecorder(t, false)
	client := &http.Client{Transport: reporter.Transport(&stubTransport{err: context.Canceled}, Target{Peer: "dft"})}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.Do(newRequest(t, http.MethodPost, "https://host/api").WithContext(cancelled)); err == nil {
		t.Fatal("expected the cancellation to surface")
	}
	if got := attributesOf(spans.Ended()[0])["svc.outcome"]; got != OutcomeCancelled {
		t.Fatalf("outcome = %q, want cancelled", got)
	}
}

// TestPropagationIsOptedIntoPerTarget covers both directions: a target that
// asked for it gets a header, one that did not keeps the request untouched.
func TestPropagationIsOptedIntoPerTarget(t *testing.T) {
	for _, propagate := range []bool{true, false} {
		reporter, _, _ := newRecorder(t, false)
		var seen string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
			seen = request.Header.Get(traceParentHeader)
			w.WriteHeader(http.StatusOK)
		}))

		ctx, parent := sdktrace.NewTracerProvider().Tracer("test").
			Start(context.Background(), "operation")
		client := &http.Client{Transport: reporter.Transport(nil, Target{Peer: "console", Propagate: propagate})}
		response, err := client.Do(newRequest(t, http.MethodGet, server.URL).WithContext(ctx))
		if err != nil {
			parent.End()
			server.Close()
			t.Fatalf("do: %v", err)
		}
		_ = response.Body.Close()
		parent.End()
		server.Close()

		if propagate && !strings.HasPrefix(seen, "00-") {
			t.Fatalf("trace header = %q, want an injected parent", seen)
		}
		if !propagate && seen != "" {
			t.Fatalf("trace header = %q, want none for an unapproved peer", seen)
		}
	}
}

// TestAnExistingParentIsNotReplaced covers the caller that propagated already:
// its header is the one that travels.
func TestAnExistingParentIsNotReplaced(t *testing.T) {
	reporter, _, _ := newRecorder(t, false)
	var seen string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		seen = request.Header.Get(traceParentHeader)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	request := newRequest(t, http.MethodGet, server.URL)
	request.Header.Set(traceParentHeader, validParent)
	client := &http.Client{Transport: reporter.Transport(nil, Target{Peer: "console", Propagate: true})}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	_ = response.Body.Close()

	if seen != validParent {
		t.Fatalf("trace header = %q, want the caller's %q", seen, validParent)
	}
}

// TestTheMeasurementCarriesTheSameBuckets keeps the metric dimensions identical
// to the span's, so a dashboard can join the two.
func TestTheMeasurementCarriesTheSameBuckets(t *testing.T) {
	reporter, _, reader := newRecorder(t, true)
	client := &http.Client{Transport: reporter.Transport(&stubTransport{resp: answered(http.StatusOK)},
		Target{Peer: "console", Operation: "fetch"})}
	response, err := client.Do(newRequest(t, http.MethodGet, "https://host/api"))
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	_ = response.Body.Close()

	var collected metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &collected); err != nil {
		t.Fatalf("collect: %v", err)
	}
	points := counterPoints(t, collected, "http.dependency.operations")
	if len(points) != 1 {
		t.Fatalf("counter points = %d, want 1", len(points))
	}
	if points[0].Value != 1 {
		t.Fatalf("count = %d, want 1", points[0].Value)
	}
	attrs := map[string]string{}
	for _, kv := range points[0].Attributes.ToSlice() {
		attrs[string(kv.Key)] = kv.Value.Emit()
	}
	if attrs["peer.service"] != "console" || attrs["svc.outcome"] != OutcomeSuccess || attrs["http.request.method"] != http.MethodGet {
		t.Fatalf("metric attributes = %v, want the span's own buckets", attrs)
	}
}

func counterPoints(t *testing.T, collected metricdata.ResourceMetrics, name string) []metricdata.DataPoint[int64] {
	t.Helper()
	for _, scope := range collected.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name != name {
				continue
			}
			sum, ok := instrument.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("%s is %T, want a sum", name, instrument.Data)
			}
			return sum.DataPoints
		}
	}
	return nil
}
