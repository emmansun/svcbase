package mongodep

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// The fixture values are deliberately distinctive: every one of them appears in
// the command document of these events, and none of them may reach a span.
const (
	fixtureTenant   = "TENANT-9f3c-DISTINCT"
	fixtureFileName = "bill-of-lading-9f3c.pdf"
	fixtureFileHash = "HASH-9f3c-DEADBEEF"
	fixtureUUID     = "0f1c2d5e-9f3c-4a5b-8c6d-7e8f9a0b1c2d"
	// The server and database a span reports. The database is the one the driver
	// event carries, so it matches the fixture's DatabaseName.
	storeHost     = "db.example"
	storeDatabase = "testdb"
)

// trackedCollections is the closed set the fixture monitor declares, the way a
// service declares the collections it owns.
var trackedCollections = []string{"records", "tenants"}

// spanRecorder is the tracer seam: the exporter keeps what the monitor produced,
// so a test can assert the span rather than the driver.
func spanRecorder(t *testing.T) (*tracetest.InMemoryExporter, trace.Tracer) {
	t.Helper()
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = provider.Shutdown(ctx)
	})
	return exporter, provider.Tracer("mongodb")
}

// bsonRaw composes a command document so a test can synthesise a command event
// without a server.
func bsonRaw(t *testing.T, document bson.D) bson.Raw {
	t.Helper()
	raw, err := bson.Marshal(document)
	if err != nil {
		t.Fatalf("marshal the command: %v", err)
	}
	return raw
}

// filter is the part of a command the monitor must never look at: it carries the
// tenant, the file name, the hash and the document uuid.
func filter() bson.D {
	return bson.D{
		{Key: "tenantId", Value: fixtureTenant},
		{Key: "fileName", Value: fixtureFileName},
		{Key: "fileHash", Value: fixtureFileHash},
		{Key: "documentuuid", Value: fixtureUUID},
	}
}

// started builds one command event of the shape the driver emits.
func started(t *testing.T, command string, value any, requestID int64, connectionID string) *event.CommandStartedEvent {
	t.Helper()
	document := bson.D{{Key: command, Value: value}, {Key: "filter", Value: filter()}}
	return &event.CommandStartedEvent{
		Command:      bsonRaw(t, document),
		DatabaseName: storeDatabase,
		CommandName:  command,
		RequestID:    requestID,
		ConnectionID: connectionID,
	}
}

// finished builds the terminal events for one command.
func finished(command string, requestID int64, connectionID string) (*event.CommandSucceededEvent, *event.CommandFailedEvent) {
	finished := event.CommandFinishedEvent{
		CommandName:  command,
		DatabaseName: storeDatabase,
		RequestID:    requestID,
		ConnectionID: connectionID,
		Duration:     time.Millisecond,
	}
	return &event.CommandSucceededEvent{CommandFinishedEvent: finished},
		&event.CommandFailedEvent{CommandFinishedEvent: finished, Failure: errors.New("boom")}
}

// attributes reduces a span's attributes to a map so a test can assert the whole
// key set rather than the keys it remembered to check.
func attributes(span tracetest.SpanStub) map[string]string {
	out := map[string]string{}
	for _, kv := range span.Attributes {
		out[string(kv.Key)] = kv.Value.Emit()
	}
	return out
}

// One data command is one client span named after the operation and the
// collection, carrying exactly the reviewed attributes.
func TestACommandIsOneSpanNamedAfterTheCollection(t *testing.T) {
	exporter, tracer := spanRecorder(t)
	monitor := NewMonitor(tracer, storeHost, trackedCollections)
	succeeded, _ := finished("find", 7, "conn-1")

	monitor.Started(context.Background(), started(t, "find", "records", 7, "conn-1"))
	monitor.Succeeded(context.Background(), succeeded)

	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1", len(spans))
	}
	span := spans[0]
	if span.Name != "find records" {
		t.Errorf("span name = %q, want %q", span.Name, "find records")
	}
	if span.SpanKind != trace.SpanKindClient {
		t.Errorf("span kind = %v, want client", span.SpanKind)
	}
	if span.Status.Code != codes.Unset {
		t.Errorf("status = %v, want unset for a successful command", span.Status.Code)
	}

	got := attributes(span)
	want := map[string]string{
		"db.system":          "mongodb",
		"db.operation.name":  "find",
		"db.collection.name": "records",
		"peer.service":       "mongodb",
		"server.address":     storeHost,
		"db.namespace":       storeDatabase,
	}
	if len(got) != len(want) {
		t.Fatalf("attributes = %v, want exactly %v", got, want)
	}
	for key, value := range want {
		if got[key] != value {
			t.Errorf("%s = %q, want %q", key, got[key], value)
		}
	}
	if monitorInflight(monitor) != 0 {
		t.Errorf("in-flight commands = %d, want none after the terminal event", monitorInflight(monitor))
	}
}

// getMore names its collection in a separate field and carries the cursor ID as
// its value: only the collection may be reported, and only when declared.
func TestGetMoreReportsTheDeclaredCollectionAndNeverTheCursor(t *testing.T) {
	const cursorID int64 = 424242
	exporter, tracer := spanRecorder(t)
	monitor := NewMonitor(tracer, storeHost, trackedCollections)
	succeeded, _ := finished("getMore", 9, "conn-1")

	command := bsonRaw(t, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "records"},
		{Key: "filter", Value: filter()},
	})
	monitor.Started(context.Background(), &event.CommandStartedEvent{
		Command:      command,
		DatabaseName: storeDatabase,
		CommandName:  "getMore",
		RequestID:    9,
		ConnectionID: "conn-1",
	})
	monitor.Succeeded(context.Background(), succeeded)

	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1", len(spans))
	}
	if spans[0].Name != "getMore records" {
		t.Errorf("span name = %q, want %q", spans[0].Name, "getMore records")
	}
	attrs := attributes(spans[0])
	if attrs["db.collection.name"] != "records" {
		t.Errorf("db.collection.name = %q, want records", attrs["db.collection.name"])
	}
	for key, value := range attrs {
		if strings.Contains(value, "424242") {
			t.Errorf("attribute %q carries the cursor ID: %q", key, value)
		}
	}
}

// A collection outside the declared set is omitted, never reported; the span
// keeps the operation name alone.
func TestACollectionOutsideTheDeclaredSetIsOmitted(t *testing.T) {
	exporter, tracer := spanRecorder(t)
	monitor := NewMonitor(tracer, storeHost, trackedCollections)
	succeeded, _ := finished("find", 1, "conn-1")

	monitor.Started(context.Background(), started(t, "find", "otherCollection", 1, "conn-1"))
	monitor.Succeeded(context.Background(), succeeded)

	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1", len(spans))
	}
	if spans[0].Name != "find" {
		t.Errorf("span name = %q, want find", spans[0].Name)
	}
	if _, ok := attributes(spans[0])["db.collection.name"]; ok {
		t.Errorf("attributes = %v, want no collection attribute", attributes(spans[0]))
	}
}

// An unrecognised command is reported under the generic name with no operation
// attribute; its declared collection, when there is one, still follows.
func TestAnUnknownCommandIsReportedAsAGenericCommand(t *testing.T) {
	cases := []struct {
		name       string
		command    string
		value      any
		wantName   string
		wantColl   string
		wantHasCol bool
	}{
		{"no collection", "buildInfo", 1, "command", "", false},
		{"declared collection", "customOp", "records", "command records", "records", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exporter, tracer := spanRecorder(t)
			monitor := NewMonitor(tracer, storeHost, trackedCollections)
			succeeded, _ := finished(tc.command, 1, "conn-1")

			monitor.Started(context.Background(), started(t, tc.command, tc.value, 1, "conn-1"))
			monitor.Succeeded(context.Background(), succeeded)

			spans := exporter.GetSpans()
			if len(spans) != 1 {
				t.Fatalf("spans = %d, want 1", len(spans))
			}
			if spans[0].Name != tc.wantName {
				t.Errorf("span name = %q, want %q", spans[0].Name, tc.wantName)
			}
			attrs := attributes(spans[0])
			if _, ok := attrs["db.operation.name"]; ok {
				t.Errorf("attributes = %v, want no operation attribute for an unrecognised command", attrs)
			}
			if got, ok := attrs["db.collection.name"]; ok != tc.wantHasCol || (tc.wantHasCol && got != tc.wantColl) {
				t.Errorf("db.collection.name = %q (present=%v), want %q (present=%v)", got, ok, tc.wantColl, tc.wantHasCol)
			}
		})
	}
}

// Two commands in flight do not cross their spans: the correlation key is the
// connection and the request, and each terminal event closes its own span.
func TestTwoConcurrentCommandsDoNotCrossTheirSpans(t *testing.T) {
	exporter, tracer := spanRecorder(t)
	monitor := NewMonitor(tracer, storeHost, trackedCollections)
	firstSucceeded, _ := finished("find", 11, "conn-a")
	secondSucceeded, _ := finished("insert", 22, "conn-b")

	monitor.Started(context.Background(), started(t, "find", "records", 11, "conn-a"))
	monitor.Started(context.Background(), started(t, "insert", "tenants", 22, "conn-b"))
	if got := monitorInflight(monitor); got != 2 {
		t.Fatalf("in-flight commands = %d, want 2", got)
	}
	// Terminal events arrive in the opposite order to the starts.
	monitor.Succeeded(context.Background(), secondSucceeded)
	monitor.Succeeded(context.Background(), firstSucceeded)

	spans := exporter.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("spans = %d, want 2", len(spans))
	}
	seen := map[string]string{}
	for _, span := range spans {
		seen[span.Name] = attributes(span)["db.collection.name"]
	}
	if seen["find records"] != "records" {
		t.Errorf("the find span carries %q", seen["find records"])
	}
	if seen["insert tenants"] != "tenants" {
		t.Errorf("the insert span carries %q", seen["insert tenants"])
	}
	if got := monitorInflight(monitor); got != 0 {
		t.Errorf("in-flight commands = %d, want none", got)
	}
}

// A failed command is marked failed with an empty description: the driver's
// message can quote a filter value.
func TestAFailedCommandIsMarkedFailedWithoutItsMessage(t *testing.T) {
	exporter, tracer := spanRecorder(t)
	monitor := NewMonitor(tracer, storeHost, trackedCollections)
	_, failed := finished("update", 5, "conn-1")
	failed.Failure = errors.New("update failed for filter {tenantId: " + fixtureTenant + "}")

	monitor.Started(context.Background(), started(t, "update", "records", 5, "conn-1"))
	monitor.Failed(context.Background(), failed)

	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1", len(spans))
	}
	if spans[0].Status.Code != codes.Error {
		t.Errorf("status = %v, want error", spans[0].Status.Code)
	}
	if spans[0].Status.Description != "" {
		t.Errorf("status description = %q, want it empty", spans[0].Status.Description)
	}
	assertNoPayload(t, spans[0])
}

// No attribute — key or value — carries the command document or any part of it.
func TestNoCommandPayloadReachesTheSpan(t *testing.T) {
	exporter, tracer := spanRecorder(t)
	monitor := NewMonitor(tracer, storeHost, trackedCollections)
	succeeded, _ := finished("find", 3, "conn-1")

	monitor.Started(context.Background(), started(t, "find", "records", 3, "conn-1"))
	monitor.Succeeded(context.Background(), succeeded)

	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1", len(spans))
	}
	assertNoPayload(t, spans[0])
}

// The housekeeping commands never become spans.
func TestHousekeepingCommandsAreNotReported(t *testing.T) {
	for _, command := range []string{"hello", "isMaster", "ping", "endSessions"} {
		t.Run(command, func(t *testing.T) {
			exporter, tracer := spanRecorder(t)
			monitor := NewMonitor(tracer, storeHost, trackedCollections)
			succeeded, _ := finished(command, 1, "conn-1")

			monitor.Started(context.Background(), started(t, command, "records", 1, "conn-1"))
			// The terminal event of a skipped command must not panic: the driver
			// sends it whether or not the started event produced a span.
			monitor.Succeeded(context.Background(), succeeded)

			if spans := exporter.GetSpans(); len(spans) != 0 {
				t.Errorf("spans = %v, want none for %s", spans, command)
			}
			if got := monitorInflight(monitor); got != 0 {
				t.Errorf("in-flight commands = %d, want none", got)
			}
		})
	}
}

// A terminal event with no matching start is ignored rather than panicking: the
// monitor is attached to a pool the driver may already have been using.
func TestATerminalEventWithoutAStartIsIgnored(t *testing.T) {
	exporter, tracer := spanRecorder(t)
	monitor := NewMonitor(tracer, storeHost, trackedCollections)
	succeeded, failed := finished("find", 99, "conn-unknown")

	monitor.Succeeded(context.Background(), succeeded)
	monitor.Failed(context.Background(), failed)

	if spans := exporter.GetSpans(); len(spans) != 0 {
		t.Errorf("spans = %v, want none", spans)
	}
}

// A nil tracer yields no monitor at all; the caller installs nothing and the
// nil value tolerates the driver calling into it.
func TestANilTracerYieldsNoMonitor(t *testing.T) {
	if monitor := NewMonitor(nil, storeHost, trackedCollections); monitor != nil {
		t.Fatalf("monitor = %v, want nil without a tracer", monitor)
	}
	var monitor *Monitor
	if got := monitor.Driver(); got != nil {
		t.Errorf("Driver() = %v, want nil for a nil monitor", got)
	}
	succeeded, failed := finished("find", 1, "conn-1")
	monitor.Started(context.Background(), started(t, "find", "records", 1, "conn-1"))
	monitor.Succeeded(context.Background(), succeeded)
	monitor.Failed(context.Background(), failed)
}

// The open-attempt table is bounded: past the bound a new attempt is not
// reported rather than growing the process.
func TestTrackingIsBounded(t *testing.T) {
	monitor := NewMonitor(trace.NewNoopTracerProvider().Tracer("mongodb"), storeHost, trackedCollections)
	for i := 0; i < maxInflight+5; i++ {
		monitor.Started(context.Background(), started(t, "find", "records", int64(i), "conn-1"))
	}
	if got := monitorInflight(monitor); got != maxInflight {
		t.Fatalf("in-flight attempts = %d, want %d", got, maxInflight)
	}
}

// assertNoPayload is the allowlist assertion: no attribute key or value carries
// a fixture value, a Mongo keyword or a command document.
func assertNoPayload(t *testing.T, span tracetest.SpanStub) {
	t.Helper()
	for _, kv := range span.Attributes {
		for _, forbidden := range []string{fixtureTenant, fixtureFileName, fixtureFileHash, fixtureUUID, "filter", "documents"} {
			if strings.Contains(string(kv.Key), forbidden) {
				t.Errorf("attribute key %q carries %q", kv.Key, forbidden)
			}
			if strings.Contains(kv.Value.Emit(), forbidden) {
				t.Errorf("attribute %q carries %q: %q", kv.Key, forbidden, kv.Value.Emit())
			}
		}
	}
}

// monitorInflight counts the commands the monitor still holds, so a leak shows up
// as a growing table.
func monitorInflight(m *Monitor) int {
	if m == nil {
		return 0
	}
	return m.tracker.Tracked()
}
