package azuremonitor

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func recordSpan(t *testing.T, kind trace.SpanKind, attrs []attribute.KeyValue, status codes.Code) sdktrace.ReadOnlySpan {
	t.Helper()
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	_, span := tp.Tracer("test").Start(context.Background(), "operation",
		trace.WithSpanKind(kind), trace.WithAttributes(attrs...))
	if status != codes.Unset {
		span.SetStatus(status, "")
	}
	span.End()
	ended := sr.Ended()
	if len(ended) != 1 {
		t.Fatalf("expected 1 ended span, got %d", len(ended))
	}
	return ended[0]
}

func TestSpanToEnvelopeServerRequest(t *testing.T) {
	span := recordSpan(t, trace.SpanKindServer, []attribute.KeyValue{
		attribute.String("http.request.method", "POST"),
		attribute.String("http.route", "/api/ping"),
		attribute.Int("http.response.status_code", 200),
		attribute.String("url.full", "https://host/api/ping"),
	}, codes.Unset)
	cfg := Config{InstrumentationKey: "ikey"}
	env := spanToEnvelope(span, cfg, identity{Role: "oabcs-api"})

	if env.Name != "Microsoft.ApplicationInsights.Request" {
		t.Fatalf("name = %q", env.Name)
	}
	if env.IKey != "ikey" || env.Ver != 1 || env.SampleRate != 100 {
		t.Fatalf("envelope header = %+v", env)
	}
	if env.Data.BaseType != "RequestData" {
		t.Fatalf("baseType = %q", env.Data.BaseType)
	}
	req, ok := env.Data.BaseData.(RequestData)
	if !ok {
		t.Fatalf("baseData type = %T", env.Data.BaseData)
	}
	if req.Name != "POST /api/ping" {
		t.Fatalf("request name = %q, want verb and route template", req.Name)
	}
	if env.Tags["ai.operation.name"] != req.Name {
		t.Fatalf("operation name tag = %q, want %q", env.Tags["ai.operation.name"], req.Name)
	}
	if req.ResponseCode != "200" || !req.Success {
		t.Fatalf("responseCode/success = %q/%v", req.ResponseCode, req.Success)
	}
	if env.Tags["ai.cloud.role"] != "oabcs-api" {
		t.Fatalf("role tag = %q", env.Tags["ai.cloud.role"])
	}
	if env.Tags["ai.operation.id"] == "" {
		t.Fatal("missing operation id tag")
	}
}

func TestSpanToEnvelopeRemovesURLCredentialsAndQuery(t *testing.T) {
	span := recordSpan(t, trace.SpanKindServer, []attribute.KeyValue{
		attribute.String("url.full", "https://user:password@host/api/items?token=secret#fragment"),
	}, codes.Unset)
	env := spanToEnvelope(span, Config{InstrumentationKey: "k"}, identity{})
	req := env.Data.BaseData.(RequestData)
	if req.URL != "https://host/api/items" {
		t.Fatalf("request URL = %q, want query-free URL without credentials", req.URL)
	}
	if _, ok := req.Properties["url.full"]; ok {
		t.Fatal("full URL must not be duplicated into request properties")
	}
}

// TestSpanToEnvelopeRequestNameLeadsWithVerb pins the operation-name shape:
// Application Insights groups requests by RequestData.Name, so two methods on
// one route must not collapse into a single operation.
func TestSpanToEnvelopeRequestNameLeadsWithVerb(t *testing.T) {
	cases := []struct {
		name  string
		attrs []attribute.KeyValue
		want  string
	}{
		{
			name: "verb and route template",
			attrs: []attribute.KeyValue{
				attribute.String("http.request.method", "GET"),
				attribute.String("http.route", "/api/admin/networkconfig/find/{networkId}"),
			},
			want: "GET /api/admin/networkconfig/find/{networkId}",
		},
		{
			name:  "verb without a matched route",
			attrs: []attribute.KeyValue{attribute.String("http.request.method", "POST")},
			want:  "POST",
		},
		{
			name:  "no method attribute falls back to the route template",
			attrs: []attribute.KeyValue{attribute.String("http.route", "/api/ping")},
			want:  "/api/ping",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			span := recordSpan(t, trace.SpanKindServer, tc.attrs, codes.Unset)
			env := spanToEnvelope(span, Config{InstrumentationKey: "k"}, identity{})
			req := env.Data.BaseData.(RequestData)
			if req.Name != tc.want {
				t.Fatalf("request name = %q, want %q", req.Name, tc.want)
			}
			if env.Tags["ai.operation.name"] != tc.want {
				t.Fatalf("operation name tag = %q, want %q", env.Tags["ai.operation.name"], tc.want)
			}
		})
	}
}

func TestSpanToEnvelopeServerErrorIsUnsuccessful(t *testing.T) {
	span := recordSpan(t, trace.SpanKindServer, []attribute.KeyValue{
		attribute.Int("http.response.status_code", 503),
	}, codes.Unset)
	env := spanToEnvelope(span, Config{InstrumentationKey: "k"}, identity{})
	req := env.Data.BaseData.(RequestData)
	if req.Success {
		t.Fatal("5xx request must be unsuccessful")
	}
	if req.ResponseCode != "503" {
		t.Fatalf("responseCode = %q", req.ResponseCode)
	}
}

// TestSpanToEnvelopeConsumerIsARequest pins the inbound mapping: a consumed
// message is an operation this process received, so it becomes the request that
// roots the trace - named by the destination it came from, coded by the bounded
// outcome because a queue has no status line, and never filed as a dependency on
// the queue it read from.
func TestSpanToEnvelopeConsumerIsARequest(t *testing.T) {
	span := recordSpan(t, trace.SpanKindConsumer, []attribute.KeyValue{
		attribute.String("messaging.destination.name", "EX/CORE/EVENT"),
		attribute.String("svc.outcome", "redeliver"),
	}, codes.Error)

	env := spanToEnvelope(span, Config{InstrumentationKey: "ikey"}, identity{})
	if env.Name != "Microsoft.ApplicationInsights.Request" {
		t.Fatalf("envelope name = %q, want a request", env.Name)
	}
	if env.Data.BaseType != "RequestData" {
		t.Fatalf("baseType = %q, want RequestData", env.Data.BaseType)
	}
	req, ok := env.Data.BaseData.(RequestData)
	if !ok {
		t.Fatalf("baseData type = %T", env.Data.BaseData)
	}
	if req.Name != span.Name() {
		t.Fatalf("request name = %q, want the span's own %q", req.Name, span.Name())
	}
	if req.ResponseCode != "redeliver" {
		t.Fatalf("responseCode = %q, want the bounded outcome", req.ResponseCode)
	}
	if req.Success {
		t.Fatal("a delivery the broker was told to redeliver was exported as a success")
	}
	if req.URL != "" {
		t.Fatalf("request url = %q, want none for a queue delivery", req.URL)
	}
	if env.Tags["ai.operation.name"] != req.Name {
		t.Fatalf("operation name tag = %q, want %q", env.Tags["ai.operation.name"], req.Name)
	}
}

// TestSpanToEnvelopeProducerStaysADependency is the other half: a publish leaves
// this process, so it is a dependency and its destination is not a request name.
func TestSpanToEnvelopeProducerStaysADependency(t *testing.T) {
	span := recordSpan(t, trace.SpanKindProducer, []attribute.KeyValue{
		attribute.String("messaging.destination.name", "EX/-/D/APP/PUB/EVT/DELIVERY/V01/N/-"),
		attribute.String("svc.outcome", "acknowledged"),
	}, codes.Unset)

	env := spanToEnvelope(span, Config{InstrumentationKey: "ikey"}, identity{})
	dep, ok := env.Data.BaseData.(RemoteDependencyData)
	if !ok {
		t.Fatalf("baseData type = %T, want a dependency", env.Data.BaseData)
	}
	if dep.Type != "Queue Message" || dep.ResultCode != "acknowledged" || !dep.Success {
		t.Fatalf("dependency = %+v, want a successful queue message", dep)
	}
}

func TestSpanToEnvelopeClientDependency(t *testing.T) {
	span := recordSpan(t, trace.SpanKindClient, []attribute.KeyValue{
		attribute.String("server.address", "peer.example"),
		attribute.Int("http.response.status_code", 200),
	}, codes.Unset)
	env := spanToEnvelope(span, Config{InstrumentationKey: "k"}, identity{})
	if env.Name != "Microsoft.ApplicationInsights.RemoteDependency" {
		t.Fatalf("name = %q", env.Name)
	}
	dep, ok := env.Data.BaseData.(RemoteDependencyData)
	if !ok {
		t.Fatalf("baseData type = %T", env.Data.BaseData)
	}
	if dep.Type != "HTTP" || dep.Target != "peer.example" {
		t.Fatalf("dependency type/target = %q/%q", dep.Type, dep.Target)
	}
	if env.Tags["ai.operation.name"] != span.Name() {
		t.Fatalf("operation name tag = %q, want the span's own name %q",
			env.Tags["ai.operation.name"], span.Name())
	}
}

// TestDependencyIsFiledUnderTheOperationThatCausedIt pins the shape the portal
// groups by: a client span inside a delivery names the delivery's operation, so
// the dependency blade can be filtered by the delivery an operator is chasing.
// The attribute is a tag, never a property as well - the Java build has no such
// column, and a duplicate would be a dimension nobody wrote.
func TestDependencyIsFiledUnderTheOperationThatCausedIt(t *testing.T) {
	span := recordSpan(t, trace.SpanKindClient, []attribute.KeyValue{
		attribute.String("db.system", "mongodb"),
		attribute.String("db.operation.name", "insert"),
		attribute.String("db.collection.name", "undeliverMessage"),
		attribute.String(OperationNameAttribute, "EX/CORE/EVENT receive"),
	}, codes.Unset)
	env := spanToEnvelope(span, Config{InstrumentationKey: "k"}, identity{})

	if got := env.Tags["ai.operation.name"]; got != "EX/CORE/EVENT receive" {
		t.Fatalf("operation name tag = %q, want the enclosing operation", got)
	}
	dep, ok := env.Data.BaseData.(RemoteDependencyData)
	if !ok {
		t.Fatalf("baseData type = %T", env.Data.BaseData)
	}
	if dep.Name != span.Name() {
		t.Fatalf("dependency name = %q, want the span's own name %q", dep.Name, span.Name())
	}
	if _, ok := dep.Properties[OperationNameAttribute]; ok {
		t.Fatalf("properties carry %s, want it only as the operation tag", OperationNameAttribute)
	}
}

// TestBlobDependencyEnvelopeCarriesNoCredential pins the Azure Blob seam's
// attribute set through the exporter: the dependency is filed as HTTP against
// the fixed target, the service's status is the result code, and neither the
// properties nor the serialised envelope can carry a query string or a SAS
// signature — the request URL is where that lives and it is never recorded.
func TestBlobDependencyEnvelopeCarriesNoCredential(t *testing.T) {
	span := recordSpan(t, trace.SpanKindClient, []attribute.KeyValue{
		attribute.String("http.request.method", "PUT"),
		attribute.String("peer.service", "azureblob"),
		attribute.Int("http.response.status_code", 404),
	}, codes.Error)
	env := spanToEnvelope(span, Config{InstrumentationKey: "k"}, identity{Role: "DEV2_dss"})
	dep, ok := env.Data.BaseData.(RemoteDependencyData)
	if !ok {
		t.Fatalf("baseData type = %T", env.Data.BaseData)
	}
	if env.Tags["ai.cloud.role"] != "DEV2_dss" {
		t.Errorf("cloud role = %q, want the configured role on a dependency too", env.Tags["ai.cloud.role"])
	}
	if dep.Type != "HTTP" || dep.Target != "azureblob" || dep.ResultCode != "404" || dep.Success {
		t.Fatalf("dependency = %+v, want HTTP/azureblob/404/unsuccessful", dep)
	}
	for key, value := range dep.Properties {
		if strings.Contains(key+value, "sig=") || strings.Contains(key+value, "?") {
			t.Errorf("property %q = %q, want no query string or signature", key, value)
		}
	}
	encoded, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal the envelope: %v", err)
	}
	if strings.Contains(string(encoded), "sig=") {
		t.Errorf("envelope carries a signature: %s", encoded)
	}
}

// TestSpanToEnvelopeDependencyNameKeepsRouteOnly guards the dependency half:
// a client span that happens to carry http.route must not gain a verb, which
// would rename every downstream call in the portal.
func TestSpanToEnvelopeDependencyNameKeepsRouteOnly(t *testing.T) {
	span := recordSpan(t, trace.SpanKindClient, []attribute.KeyValue{
		attribute.String("http.request.method", "GET"),
		attribute.String("http.route", "/downstream"),
	}, codes.Unset)
	env := spanToEnvelope(span, Config{InstrumentationKey: "k"}, identity{})
	dep := env.Data.BaseData.(RemoteDependencyData)
	if dep.Name != "/downstream" {
		t.Fatalf("dependency name = %q, want the route only", dep.Name)
	}
}

// TestDependencyTypeFollowsProtocol pins the dependency chart: a MongoDB or gRPC
// call must not be filed as an HTTP dependency. The span kind alone used to
// decide, which put every client call on the HTTP axis.
func TestDependencyTypeFollowsProtocol(t *testing.T) {
	cases := []struct {
		name  string
		scope string
		attrs []attribute.KeyValue
		kind  trace.SpanKind
		want  string
	}{
		{
			name:  "db.system wins over the scope",
			scope: "test",
			attrs: []attribute.KeyValue{attribute.String("db.system", "mongodb")},
			kind:  trace.SpanKindClient,
			want:  "mongodb",
		},
		{
			name:  "rpc.system wins over the scope",
			scope: "test",
			attrs: []attribute.KeyValue{attribute.String("rpc.system", "grpc")},
			kind:  trace.SpanKindClient,
			want:  "grpc",
		},
		{
			name:  "mongodb scope without attributes",
			scope: "mongodb",
			kind:  trace.SpanKindClient,
			want:  "mongodb",
		},
		{
			name:  "fabric transport is gRPC",
			scope: "fabric",
			kind:  trace.SpanKindClient,
			want:  "grpc",
		},
		{
			// The fabric CA adapter's scope contains "fabric", but it speaks
			// HTTPS; an explicit HTTP attribute must win over that word match.
			name:  "http attributes outrank a fabric scope",
			scope: "fabricca",
			attrs: []attribute.KeyValue{attribute.String("http.request.method", "POST")},
			kind:  trace.SpanKindClient,
			want:  "HTTP",
		},
		{
			name:  "unclassified client stays HTTP",
			scope: "test",
			kind:  trace.SpanKindClient,
			want:  "HTTP",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := dependencyType(tc.scope, tc.attrs, tc.kind); got != tc.want {
				t.Fatalf("dependencyType = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestDependencyResultCodeFollowsProtocol pins the ResultCode column: an HTTP
// dependency shows its response status, a gRPC dependency its gRPC code, so
// neither is left blank and a cancelled listener stays a successful row.
func TestDependencyResultCodeFollowsProtocol(t *testing.T) {
	cases := []struct {
		name  string
		attrs []attribute.KeyValue
		want  string
	}{
		{
			name:  "http status",
			attrs: []attribute.KeyValue{attribute.Int("http.response.status_code", 503)},
			want:  "503",
		},
		{
			name:  "grpc status fallback",
			attrs: []attribute.KeyValue{attribute.Int("rpc.grpc.status_code", 14)},
			want:  "14",
		},
		{
			name:  "http outranks grpc",
			attrs: []attribute.KeyValue{attribute.Int("http.response.status_code", 200), attribute.Int("rpc.grpc.status_code", 1)},
			want:  "200",
		},
		{
			// A broker boundary has no status line; the bounded outcome the
			// integration span recorded is the only result code it can report.
			name:  "queue outcome fallback",
			attrs: []attribute.KeyValue{attribute.String("svc.outcome", "accepted")},
			want:  "accepted",
		},
		{
			name: "http outranks the queue outcome",
			attrs: []attribute.KeyValue{
				attribute.Int("http.response.status_code", 503),
				attribute.String("svc.outcome", "failure"),
			},
			want: "503",
		},
		{
			// A store call has no protocol code of its own; the portal reads the
			// default as completed and the success flag carries the outcome.
			name: "no code",
			want: "0",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := dependencyResultCode(tc.attrs); got != tc.want {
				t.Fatalf("dependencyResultCode = %q, want %q", got, tc.want)
			}
		})
	}

	// A cancelled listener carries code 1 and must still be a successful row.
	span := recordSpan(t, trace.SpanKindClient, []attribute.KeyValue{
		attribute.String("rpc.system", "grpc"),
		attribute.Int("rpc.grpc.status_code", 1),
	}, codes.Unset)
	dep := spanToEnvelope(span, Config{InstrumentationKey: "k"}, identity{}).Data.BaseData.(RemoteDependencyData)
	if !dep.Success || dep.ResultCode != "1" || dep.Type != "grpc" {
		t.Fatalf("dependency = success %v, resultCode %q, type %q", dep.Success, dep.ResultCode, dep.Type)
	}
}

// TestDependencyTargetAcceptsHostsOnly pins the target fallback and its bound:
// host-shaped attributes are used, a URI or connection string never is.
func TestDependencyTargetAcceptsHostsOnly(t *testing.T) {
	cases := []struct {
		name  string
		attrs []attribute.KeyValue
		want  string
	}{
		{
			name:  "server.address first",
			attrs: []attribute.KeyValue{attribute.String("server.address", "peer.example"), attribute.String("peer.service", "peer0.org1")},
			want:  "peer.example",
		},
		{
			name:  "net.peer.name fallback",
			attrs: []attribute.KeyValue{attribute.String("net.peer.name", "peer0.org1")},
			want:  "peer0.org1",
		},
		{
			name:  "peer.service fallback",
			attrs: []attribute.KeyValue{attribute.String("peer.service", "orderer0.org1")},
			want:  "orderer0.org1",
		},
		{
			name:  "connection string is never a target",
			attrs: []attribute.KeyValue{attribute.String("db.connection_string", "mongodb://user:secret@host/oabcs")},
			want:  "",
		},
		{
			// A database call names the server and the database it opened, the
			// shape the Java agent reports.
			name: "database joins the server",
			attrs: []attribute.KeyValue{
				attribute.String("db.system", "mongodb"),
				attribute.String("server.address", "10.0.0.5"),
				attribute.String("db.namespace", "esm"),
			},
			want: "10.0.0.5 | esm",
		},
		{
			name: "database name from the legacy key",
			attrs: []attribute.KeyValue{
				attribute.String("db.system", "mongodb"),
				attribute.String("server.address", "10.0.0.5"),
				attribute.String("db.name", "esm"),
			},
			want: "10.0.0.5 | esm",
		},
		{
			name: "database without a host",
			attrs: []attribute.KeyValue{
				attribute.String("db.system", "mongodb"),
				attribute.String("db.namespace", "esm"),
			},
			want: "esm",
		},
		{
			name: "host without a database",
			attrs: []attribute.KeyValue{
				attribute.String("db.system", "mongodb"),
				attribute.String("server.address", "10.0.0.5"),
			},
			want: "10.0.0.5",
		},
		{
			name:  "a database call with no coordinates keeps its system",
			attrs: []attribute.KeyValue{attribute.String("db.system", "mongodb")},
			want:  "mongodb",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := dependencyTarget(tc.attrs); got != tc.want {
				t.Fatalf("dependencyTarget = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestEnvelopeCarriesTheCommonDimensionsAndKeepsMappedOnesOut verifies the two
// halves of the property rule: every item names the environment and the service,
// and an attribute the envelope already reports as a field is not copied as a
// dimension as well.
func TestEnvelopeCarriesTheCommonDimensionsAndKeepsMappedOnesOut(t *testing.T) {
	span := recordSpan(t, trace.SpanKindServer, []attribute.KeyValue{
		attribute.String("http.request.method", "GET"),
		attribute.String("http.route", "/api/ping"),
		attribute.Int("http.response.status_code", 200),
		attribute.String("component", "esm"),
	}, codes.Unset)

	env := spanToEnvelope(span, Config{InstrumentationKey: "k"}, identity{Role: "esm", Environment: "int2"})
	props := env.Data.BaseData.(RequestData).Properties
	want := map[string]string{
		"component":   "esm",
		"environment": "int2",
		"serviceName": "esm",
	}
	if len(props) != len(want) {
		t.Fatalf("properties = %v, want exactly %v", props, want)
	}
	for key, value := range want {
		if props[key] != value {
			t.Errorf("property %q = %q, want %q", key, props[key], value)
		}
	}
}

// TestSpanToEnvelopeDropsSensitiveProperties verifies secrets never leave the
// process, even as redacted placeholders.
func TestSpanToEnvelopeDropsSensitiveProperties(t *testing.T) {
	span := recordSpan(t, trace.SpanKindServer, []attribute.KeyValue{
		attribute.String("component", "esm"),
		attribute.String("authorization", "Bearer secret-token"),
		attribute.String("password", "hunter2"),
		attribute.String("connection_string", "InstrumentationKey=abc"),
		// The union this copy shares with the stdout logger: an application key
		// is a credential under a key that names no other secret.
		attribute.String("app_key", "dft-app-secret"),
		attribute.String("home_app_key", "dft-home-secret"),
		// Key matching alone does not protect a value whose key is innocuous.
		attribute.String("note", "Bearer abcdef"),
		attribute.String("config", "InstrumentationKey=abcdef"),
		attribute.String("safe", "value"),
	}, codes.Unset)
	env := spanToEnvelope(span, Config{InstrumentationKey: "k"}, identity{})
	req := env.Data.BaseData.(RequestData)
	for _, k := range []string{"authorization", "password", "connection_string", "app_key", "home_app_key", "note", "config"} {
		if value, ok := req.Properties[k]; ok {
			t.Fatalf("sensitive property %q was exported as %q", k, value)
		}
	}
	if req.Properties["safe"] != "value" {
		t.Fatalf("safe property missing: %+v", req.Properties)
	}
	// The union must not be so wide that ordinary text is lost.
	if _, ok := req.Properties["component"]; !ok {
		t.Fatalf("a non-sensitive property was dropped: %+v", req.Properties)
	}
}

// TestSpanToEnvelopeDropsValuesThatAreNotDimensions pins the other half of the
// export-side rule: a structured value carrying a credential key is a caller's
// nested object, and a value past the length bound is a payload rather than a
// dimension. Both are dropped; a small, innocuous value is kept.
func TestSpanToEnvelopeDropsValuesThatAreNotDimensions(t *testing.T) {
	span := recordSpan(t, trace.SpanKindServer, []attribute.KeyValue{
		attribute.String("component", "esm"),
		attribute.String("payload", `{"note":"ok","credentials":{"password":"hunter2"}}`),
		attribute.String("list", `[{"api_key":"abc"}]`),
		attribute.String("oversized", strings.Repeat("x", maxPropertyValueLength+1)),
		attribute.String("broken_json", `{"password":`),
		attribute.String("small", `{"note":"ok"}`),
	}, codes.Unset)

	env := spanToEnvelope(span, Config{InstrumentationKey: "k"}, identity{})
	req := env.Data.BaseData.(RequestData)
	for _, key := range []string{"payload", "list", "oversized"} {
		if value, ok := req.Properties[key]; ok {
			t.Errorf("property %q was exported as %q", key, value)
		}
	}
	// A value that only contains an innocuous key is a legitimate dimension, and
	// one that is not structured at all is left to the marker check.
	for _, key := range []string{"small", "broken_json", "component"} {
		if _, ok := req.Properties[key]; !ok {
			t.Errorf("property %q was dropped although it carries no credential: %+v", key, req.Properties)
		}
	}
}

// TestSpanToEnvelopeDropsAValueItsWalkCannotFinish pins the fail-closed half of
// the export-side nested rule. The walk of a flat JSON property is bounded, and a
// value whose credential key sits past the bound must be dropped like one that
// was found: "could not finish checking" is not "clear", and the property is the
// only place the inside of the value is ever visible.
func TestSpanToEnvelopeDropsAValueItsWalkCannotFinish(t *testing.T) {
	deep := `{"app_key":"dft"}`
	for depth := 0; depth <= maxPropertyValueDepth; depth++ {
		deep = "[" + deep + "]"
	}
	wide := "[" + strings.Repeat("0,", maxPropertyValueNodes) + "0]"

	span := recordSpan(t, trace.SpanKindServer, []attribute.KeyValue{
		attribute.String("http.route", "/api/x"),
		attribute.String("deep", deep),
		attribute.String("wide", wide),
		attribute.String("small", `{"note":"ok"}`),
	}, codes.Unset)

	env := spanToEnvelope(span, Config{InstrumentationKey: "k"}, identity{})
	req := env.Data.BaseData.(RequestData)
	for _, key := range []string{"deep", "wide"} {
		if value, ok := req.Properties[key]; ok {
			t.Errorf("property %q was exported as %q although its walk stopped early", key, value)
		}
	}
	if _, ok := req.Properties["small"]; !ok {
		t.Errorf("a value inside the bounds was dropped: %+v", req.Properties)
	}
}

func TestFormatDuration(t *testing.T) {
	cases := []struct {
		d    time.Duration
		want string
	}{
		{0, "00.00:00:00.000"},
		{1500 * time.Millisecond, "00.00:00:01.500"},
		{time.Hour + 2*time.Minute + 3*time.Second + 4*time.Millisecond, "00.01:02:03.004"},
		{-time.Second, "00.00:00:00.000"},
	}
	for _, c := range cases {
		if got := formatDuration(c.d); got != c.want {
			t.Fatalf("formatDuration(%v) = %q, want %q", c.d, got, c.want)
		}
	}
}
