package azuremonitor

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// OperationNameAttribute is the span attribute the tracer stamps with the
// operation a span belongs to. It is exported because the package that writes it
// (`platform/telemetry`) and this one read the same key: one constant, so a
// rename cannot leave the two halves of the contract disagreeing.
const OperationNameAttribute = "svc.operation.name"

// Envelope is the Application Insights ingestion envelope (data contract v1).
// name selects the telemetry type; data carries the typed baseData payload.
type Envelope struct {
	Ver        int               `json:"ver"`
	Name       string            `json:"name"`
	Time       string            `json:"time"`
	SampleRate float64           `json:"sampleRate"`
	IKey       string            `json:"iKey"`
	Flags      int               `json:"flags"`
	Tags       map[string]string `json:"tags,omitempty"`
	Data       EnvelopeData      `json:"data"`
}

// EnvelopeData wraps the typed baseData with its baseType discriminator.
type EnvelopeData struct {
	BaseType string `json:"baseType"`
	BaseData any    `json:"baseData"`
}

// RequestData is the Application Insights server-request telemetry (ver 2).
type RequestData struct {
	Ver          int               `json:"ver"`
	ID           string            `json:"id"`
	Name         string            `json:"name"`
	Duration     string            `json:"duration"`
	ResponseCode string            `json:"responseCode"`
	Success      bool              `json:"success"`
	URL          string            `json:"url,omitempty"`
	Source       string            `json:"source,omitempty"`
	Properties   map[string]string `json:"properties,omitempty"`
}

// RemoteDependencyData is the Application Insights dependency telemetry (ver 2).
type RemoteDependencyData struct {
	Ver        int               `json:"ver"`
	ID         string            `json:"id"`
	Name       string            `json:"name"`
	Duration   string            `json:"duration"`
	ResultCode string            `json:"resultCode,omitempty"`
	Success    bool              `json:"success"`
	Data       string            `json:"data,omitempty"`
	Target     string            `json:"target,omitempty"`
	Type       string            `json:"type,omitempty"`
	Properties map[string]string `json:"properties,omitempty"`
}

// MetricData is the Application Insights metric telemetry (ver 2).
type MetricData struct {
	Ver        int               `json:"ver"`
	Metrics    []DataPoint       `json:"metrics"`
	Properties map[string]string `json:"properties,omitempty"`
}

// DataPoint is one Application Insights metric data point. Kind 0 is a
// measurement (gauge/last value); kind 1 is an aggregation (sum/histogram).
type DataPoint struct {
	NS    string  `json:"ns,omitempty"`
	Name  string  `json:"name"`
	Kind  int     `json:"kind"`
	Value float64 `json:"value"`
	Count int     `json:"count,omitempty"`
	Min   float64 `json:"min,omitempty"`
	Max   float64 `json:"max,omitempty"`
	Sum   float64 `json:"sum,omitempty"`
}

// MessageData is the Application Insights trace/log telemetry (ver 2). OTel log
// records are converted to MessageData so structured logs are exported as traces.
// SeverityLevel follows the Application Insights contract: 0 Verbose, 1
// Information, 2 Warning, 3 Error, 4 Critical.
type MessageData struct {
	Ver           int               `json:"ver"`
	Message       string            `json:"message"`
	SeverityLevel int               `json:"severityLevel"`
	Properties    map[string]string `json:"properties,omitempty"`
}

// maxProperties bounds the diagnostic properties copied from span/metric
// attributes to control payload size and label cardinality.
const maxProperties = 16

// maxPropertyValueLength bounds one copied value. An attribute is a dimension,
// not a payload: a long value is caller data whose place is the log, and
// shipping it would spend the ingestion budget on something nobody groups by.
const maxPropertyValueLength = 256

// The bounds on reading a structured value back. They are the same kind of bound
// the stdout sanitiser uses and for the same reason: the walk happens on a
// request path and must not be able to run away.
const (
	maxPropertyValueDepth = 6
	maxPropertyValueNodes = 64
)

// spanToEnvelope converts one OTel span to an Application Insights envelope.
// Server and consumer spans become RequestData: both are operations this process
// received - an HTTP call, a queue delivery, a configuration notice - and a
// consumed message is the root of its trace, not a call the process made. Every
// producer and client span becomes RemoteDependencyData.
// Every envelope carries the resolved identity (role, instance, environment) so
// replicas and clusters stay distinguishable. Only reviewed, non-sensitive
// attributes are copied into properties.
func spanToEnvelope(span sdktrace.ReadOnlySpan, cfg Config, id identity) Envelope {
	sc := span.SpanContext()
	attrs := span.Attributes()
	name := span.Name()
	route := attrString(attrs, "http.route")
	if route != "" {
		name = route
	}
	inbound := span.SpanKind() == trace.SpanKindServer || span.SpanKind() == trace.SpanKindConsumer
	if span.SpanKind() == trace.SpanKindServer {
		// Application Insights groups requests by this name, so it leads with the
		// verb: "POST /api/x" and "GET /api/x" are two operations, not one path.
		// The route template follows to keep cardinality bounded.
		if verb := attrString(attrs, "http.request.method"); verb != "" {
			name = verb
			if route != "" {
				name += " " + route
			}
		}
	}

	tags := id.tags()
	tags["ai.operation.id"] = sc.TraceID().String()
	tags["ai.operation.name"] = operationName(attrs, name)
	if parent := span.Parent(); parent.IsValid() {
		tags["ai.operation.parentId"] = parent.SpanID().String()
	}

	success := span.Status().Code != codes.Error
	duration := formatDuration(span.EndTime().Sub(span.StartTime()))
	props := withCommonProperties(spanProperties(attrs), id)

	var baseType string
	var baseData any
	if inbound {
		baseType = "RequestData"
		// A request reports the code its protocol answered with. A queue has no
		// status line, so the bounded outcome the integration span recorded takes
		// its place: leaving it at a default would report every consumed message
		// as a 200, including the ones the broker was told to redeliver.
		responseCode := attrString(attrs, "http.response.status_code")
		if responseCode == "" {
			responseCode = attrString(attrs, "svc.outcome")
		}
		if code, err := strconv.Atoi(responseCode); err == nil && code >= 400 {
			success = false
		}
		baseData = RequestData{
			Ver:          2,
			ID:           sc.SpanID().String(),
			Name:         name,
			Duration:     duration,
			ResponseCode: responseCode,
			Success:      success,
			URL:          safeRequestURL(attrString(attrs, "url.full")),
			Properties:   props,
		}
	} else {
		baseType = "RemoteDependencyData"
		baseData = RemoteDependencyData{
			Ver:        2,
			ID:         sc.SpanID().String(),
			Name:       name,
			Duration:   duration,
			ResultCode: dependencyResultCode(attrs),
			Success:    success,
			Target:     dependencyTarget(attrs),
			Type:       dependencyType(span.InstrumentationScope().Name, attrs, span.SpanKind()),
			Properties: props,
		}
	}

	return Envelope{
		Ver:        1,
		Name:       "Microsoft.ApplicationInsights." + envelopeName(baseType),
		Time:       span.StartTime().UTC().Format(time.RFC3339Nano),
		SampleRate: 100,
		IKey:       cfg.InstrumentationKey,
		Flags:      0,
		Tags:       tags,
		Data:       EnvelopeData{BaseType: baseType, BaseData: baseData},
	}
}

func envelopeName(baseType string) string {
	switch baseType {
	case "RequestData":
		return "Request"
	case "RemoteDependencyData":
		return "RemoteDependency"
	case "MetricData":
		return "Metric"
	case "MessageData":
		return "Message"
	default:
		return "Event"
	}
}

// dependencyType classifies a client span for the portal. The protocol is read
// from the semantic-convention attributes first, then from the instrumentation
// scope, and only then from the span kind: reporting every client span as HTTP
// puts database and gRPC calls on the wrong dependency chart. A consumer span has
// no case here because it is a request, not a dependency.
func dependencyType(scope string, attrs []attribute.KeyValue, kind trace.SpanKind) string {
	if system := attrString(attrs, "db.system"); system != "" {
		return strings.ToLower(system)
	}
	if system := attrString(attrs, "rpc.system"); system != "" {
		return strings.ToLower(system)
	}
	// An explicit HTTP attribute outranks the scope name: the fabric CA and
	// Alibaba Cloud adapters use scopes that would otherwise fall through to the
	// gRPC rule even though every call is plain HTTPS.
	if attrString(attrs, "http.request.method") != "" {
		return "HTTP"
	}
	lower := strings.ToLower(scope)
	switch {
	case strings.Contains(lower, "mongodb"):
		return "mongodb"
	case strings.Contains(lower, "fabric"), strings.Contains(lower, "grpc"):
		// The Fabric adapter talks to peers and orderers over gRPC.
		return "grpc"
	}
	switch kind {
	case trace.SpanKindClient:
		return "HTTP"
	case trace.SpanKindProducer:
		return "Queue Message"
	default:
		return "InProc"
	}
}

// dependencyResultCode is the protocol's own completion code: the HTTP status
// when there is one, the gRPC status otherwise, so a grpc row shows 0, 1 or 14
// instead of a blank ResultCode and the cancellation of a listener is visible
// without opening the row.
//
// A queue boundary has neither: a Solace delivery or publish has no status line,
// so the bounded outcome the integration span records is used instead. Leaving
// the column blank would make every broker dependency look like an operation
// that never reported anything, which is the one thing this mapping exists to
// avoid.
//
// A call with no protocol code at all - a store round trip - reports 0, which is
// what the Java agent stores for one and what the portal reads as completed. The
// success flag, not this column, says whether the call worked.
func dependencyResultCode(attrs []attribute.KeyValue) string {
	if code := attrString(attrs, "http.response.status_code"); code != "" {
		return code
	}
	if code := attrString(attrs, "rpc.grpc.status_code"); code != "" {
		return code
	}
	if outcome := attrString(attrs, "svc.outcome"); outcome != "" {
		return outcome
	}
	return "0"
}

// dependencyTarget names the remote end of a client span. Only host-shaped
// attributes are accepted: a connection string, DSN or URI is never a target,
// because it would ship credentials to the portal.
//
// A database call adds the database it opened - `<host> | <database>` - which is
// the shape the Java agent reports and the one the portal's dependency blade
// groups by: one server with two databases is two targets, not one. The database
// names the deployment, never a caller's data, and it travels in the target
// rather than in a dimension of its own.
func dependencyTarget(attrs []attribute.KeyValue) string {
	target := ""
	for _, key := range []string{"server.address", "net.peer.name", "peer.service"} {
		if value := attrString(attrs, key); value != "" {
			target = value
			break
		}
	}
	system := attrString(attrs, "db.system")
	if system == "" {
		return target
	}
	database := attrString(attrs, "db.namespace")
	if database == "" {
		database = attrString(attrs, "db.name")
	}
	switch {
	case target != "" && database != "":
		return target + " | " + database
	case target != "":
		return target
	case database != "":
		return database
	default:
		return system
	}
}

// formatDuration renders a Go duration as the Application Insights timespan
// "DD.HH:MM:SS.mmm" format.
func formatDuration(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	totalMs := d.Milliseconds()
	days := totalMs / 86_400_000
	totalMs %= 86_400_000
	hours := totalMs / 3_600_000
	totalMs %= 3_600_000
	minutes := totalMs / 60_000
	totalMs %= 60_000
	seconds := totalMs / 1000
	millis := totalMs % 1000
	return fmt.Sprintf("%02d.%02d:%02d:%02d.%03d", days, hours, minutes, seconds, millis)
}

func attrString(attrs []attribute.KeyValue, key string) string {
	for _, kv := range attrs {
		if string(kv.Key) == key {
			return kv.Value.Emit()
		}
	}
	return ""
}

// operationName is the operation an envelope belongs to. A boundary span names
// its own: this process started the work. A client or producer span inside one
// names the operation the recorder resolved for it, so a store call is filed
// under the work that made it instead of reading as an operation of its own.
//
// A span from an instrumentation that stamps nothing - a contrib wrapper, a test
// stub - keeps its own name, which is what every envelope reported before the
// attribute existed.
func operationName(attrs []attribute.KeyValue, name string) string {
	if operation := attrString(attrs, OperationNameAttribute); operation != "" {
		return operation
	}
	return name
}

// isMappedAttribute reports whether the conversion already reports the attribute
// as a field of the envelope. The list follows the map below rather than the
// whole semantic conventions: a key that sets a name, a code, a type, a target or
// the operation is not copied as a custom dimension as well, which is what the
// Java and JavaScript builds of this platform do.
func isMappedAttribute(key string) bool {
	switch strings.ToLower(key) {
	// The operation a span belongs to, and the name of a served request.
	case OperationNameAttribute, "http.route", "http.request.method", "http.method":
		return true
	// The code a request or a dependency reports.
	case "http.response.status_code", "http.status_code", "rpc.grpc.status_code", "svc.outcome":
		return true
	// What a dependency reports: its type, its target, the operation it names and
	// the data this mapping leaves empty.
	case "db.system", "rpc.system", "db.operation.name", "db.operation",
		"server.address", "net.peer.name", "peer.service",
		"db.namespace", "db.name", "db.statement", "db.query.text":
		return true
	default:
		return false
	}
}

// spanProperties is the property set of a span envelope: the reviewed attributes
// minus the ones the envelope already reports as a field.
func spanProperties(attrs []attribute.KeyValue) map[string]string {
	return copyProperties(attrs, isMappedAttribute)
}

// safeProperties copies up to maxProperties non-sensitive string attributes.
// Sensitive keys are dropped entirely (never redacted-then-sent) so secrets do
// not leave the process even as placeholders, and so is a value that embeds a
// configured secret marker under an innocuous key - the same union the stdout
// logger applies.
func safeProperties(attrs []attribute.KeyValue) map[string]string {
	return copyProperties(attrs, nil)
}

// copyProperties is the one copy loop. Two value shapes are refused: one longer
// than a dimension should be, and one that carries a credential key inside a
// structured value. The second is the export-side half of the nested rule: an
// attribute is a flat string, so a caller's nested object only reaches here as
// JSON, and the key rules have to be applied to what it contains.
//
// A metric dimension is kept even where a span would report it as a field: a
// data point has no name, code or target of its own, and its dimensions are all
// it carries.
func copyProperties(attrs []attribute.KeyValue, skip func(string) bool) map[string]string {
	if len(attrs) == 0 {
		return nil
	}
	props := make(map[string]string)
	for _, kv := range attrs {
		if len(props) >= maxProperties {
			break
		}
		key := string(kv.Key)
		if isSensitiveAttribute(key) || isURLAttribute(key) {
			continue
		}
		if skip != nil && skip(key) {
			continue
		}
		value := kv.Value.Emit()
		if len(value) > maxPropertyValueLength || looksLikeSecretValue(value) || embedsCredentialKey(value) {
			continue
		}
		props[key] = value
	}
	if len(props) == 0 {
		return nil
	}
	return props
}

// embedsCredentialKey reports whether a structured value carries a key the
// redaction union names. A value that is not a JSON object or array is not
// structured, and a value that cannot be read is left to the marker check rather
// than guessed at.
func embedsCredentialKey(value string) bool {
	trimmed := strings.TrimSpace(value)
	if len(trimmed) < 2 || (trimmed[0] != '{' && trimmed[0] != '[') {
		return false
	}
	decoder := json.NewDecoder(strings.NewReader(trimmed))
	decoder.UseNumber()
	var generic any
	if err := decoder.Decode(&generic); err != nil {
		return false
	}
	nodes := maxPropertyValueNodes
	return carriesCredentialKey(generic, 0, &nodes)
}

// carriesCredentialKey walks a decoded value within the bounds. A walk that runs
// out of budget reports the value as carrying one rather than as clear: the
// property is a flat attribute whose inside is only visible here, so "could not
// finish checking" and "found nothing" cannot share an answer, and a value deep
// enough to hold a credential key past the bound would otherwise be exported
// unchanged.
func carriesCredentialKey(value any, depth int, nodes *int) bool {
	if depth > maxPropertyValueDepth || *nodes <= 0 {
		return true
	}
	*nodes = *nodes - 1
	switch typed := value.(type) {
	case map[string]any:
		for key, nested := range typed {
			if isSensitiveAttribute(key) {
				return true
			}
			if carriesCredentialKey(nested, depth+1, nodes) {
				return true
			}
		}
	case []any:
		for _, nested := range typed {
			if carriesCredentialKey(nested, depth+1, nodes) {
				return true
			}
		}
	}
	return false
}

// looksLikeSecretValue reports whether an exported value embeds a credential.
// Key matching alone does not protect a secret that arrives under a key nobody
// listed, so the markers are checked on the value as well.
func looksLikeSecretValue(value string) bool {
	for _, marker := range secretValueMarkers {
		if strings.Contains(value, marker) {
			return true
		}
	}
	return false
}

func isSensitiveAttribute(key string) bool {
	lower := strings.ToLower(key)
	for _, fragment := range sensitiveFragments {
		if strings.Contains(lower, fragment) {
			return true
		}
	}
	return false
}

func safeRequestURL(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.ForceQuery = false
	parsed.Fragment = ""
	parsed.RawFragment = ""
	return parsed.String()
}

// sensitiveFragments and secretValueMarkers are the credential-redaction union
// this copy shares with the stdout logger (`observability/sensitiveKeyFragments`
// and `observability/secretValueMarkers`). The two lists cannot be imported
// across the package boundary, so they are kept in step by hand and compared by
// `deploy/telemetry-parity.py`: a fragment added on one side and not the other is
// drift.
var sensitiveFragments = []string{
	"password", "passwd", "secret", "token", "authorization",
	"apikey", "api_key", "privatekey", "private_key",
	"app_key", "home_app_key",
	"connectionstring", "connection_string", "credential",
	"instrumentationkey", "ikey", "accountkey", "sharedaccesssignature",
}

var secretValueMarkers = []string{
	"InstrumentationKey=", "AccountKey=", "SharedAccessSignature=",
	"BEGIN RSA PRIVATE KEY", "BEGIN EC PRIVATE KEY", "BEGIN PRIVATE KEY",
	"BEGIN OPENSSH PRIVATE KEY", "Bearer ",
}

func isURLAttribute(key string) bool {
	switch strings.ToLower(key) {
	case "url.full", "url.query", "http.url", "http.target":
		return true
	default:
		return false
	}
}
