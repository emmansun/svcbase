// Package mongodep reports MongoDB dependency spans: one client span per command
// attempt, built from the driver's command monitor.
//
// The monitor is the one place that sees a whole command document — the filters
// carry tenant ids, file names, hashes and document uuids — so the span is built
// from the event's metadata only: the command name, the collection the command
// names, and fixed service labels. Nothing here reads a filter, a projection, a
// sort key or a reply.
//
// Both dimensions are closed sets. The operation is reported only when it is one
// of the commands a store repository issues; the collection is reported only
// when the caller declared it as one this service owns. Anything else degrades
// to a generic command span instead of turning an unrecognised name into a
// dimension, so telemetry can neither leak business data nor grow without bound.
//
// Housekeeping commands are skipped: the readiness ping and the pool heartbeat
// run on their own cadence and would otherwise dominate the dependency chart.
package mongodep

import (
	"context"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/emmansun/svcbase/platform/inflight"
)

// spanPeerService is the logical name of the remote end. It is what the exporter
// reads as the dependency target: a URI or DSN would carry the password.
const spanPeerService = "mongodb"

// spanSystem is the value reported as db.system, which is what the exporter
// reads as the dependency type.
const spanSystem = "mongodb"

// fallbackOperation is the name an unrecognised command is reported under. The
// command itself is never copied into a span name: a server-side command name
// comes from the driver or the server, not from a service's own constants.
const fallbackOperation = "command"

// getMoreCommand is the one command whose collection is not under its own name:
// `getMore` carries the cursor ID as its value and names the collection in a
// separate field. Reading the ID would put a per-query number in a dimension.
const getMoreCommand = "getMore"

// maxInflight bounds the attempts one client may have open at once. A command
// that is reported as started and never finishes — a dropped connection, a
// cancelled context the driver does not report — would otherwise hold a span
// open for the life of the process. Past the bound the attempt is not reported:
// telemetry never grows the process it measures.
const maxInflight = 1024

// operations are the commands a store repository issues. Every one appears here
// by explicit decision; a command nobody listed is reported as `command` with no
// operation attribute.
var operations = map[string]struct{}{
	"find":          {},
	"findAndModify": {},
	"aggregate":     {},
	"insert":        {},
	"update":        {},
	"delete":        {},
	"count":         {},
	"distinct":      {},
	"bulkWrite":     {},
	"getMore":       {},
	"createIndexes": {},
	"dropIndexes":   {},
	"listIndexes":   {},
}

// housekeeping are the commands the driver sends to keep the pool alive rather
// than to move a document. Reported, they would multiply the dependency count
// without answering any question, and the readiness answer already reports the
// same fact. Keys are lower case because the driver relays the command name as
// the server spells it.
var housekeeping = map[string]bool{
	"hello":       true,
	"ismaster":    true,
	"ping":        true,
	"endsessions": true,
}

// Monitor turns the driver's command events into spans. One span per command
// attempt: a retried write produces one span per attempt, which is what makes a
// slow retry visible instead of averaging it away.
//
// The pairing of a start with its terminal event, the lifetime of the span and
// the bookkeeping that proves an attempt was released belong to the tracker;
// this type decides only what is reported and how it is named.
type Monitor struct {
	tracker     *inflight.Tracker
	collections map[string]struct{}
}

// NewMonitor builds a monitor over the tracer. A nil tracer returns a nil
// monitor, which the caller must not install, so a deployment or a test that
// injects no tracer leaves the driver options untouched.
//
// collections is the closed set of collection names the service owns (its
// schema). Only those names may appear on a span; a name outside the set is
// omitted rather than reported.
func NewMonitor(tracer trace.Tracer, host string, collections []string) *Monitor {
	if tracer == nil {
		return nil
	}
	tracked := make(map[string]struct{}, len(collections))
	for _, name := range collections {
		if name != "" {
			tracked[name] = struct{}{}
		}
	}
	return &Monitor{
		tracker:     inflight.New(tracer, host, policy()),
		collections: tracked,
	}
}

// policy is the one policy every service shares: a span is named after the
// operation and, when it is a declared collection, the collection the command
// targets; the coordinates are fixed and the open-attempt table is bounded.
func policy() inflight.Policy {
	return inflight.Policy{
		// An operator reads `find documents` on the dependency blade; a command
		// that names no collection is named after the operation alone, and an
		// unrecognised command under the generic name.
		Name: func(attempt inflight.Attempt) string {
			name := attempt.Operation
			if name == "" {
				name = fallbackOperation
			}
			if attempt.Collection == "" {
				return name
			}
			return name + " " + attempt.Collection
		},
		System:      spanSystem,
		Peer:        spanPeerService,
		MaxInflight: maxInflight,
	}
}

// Driver returns the value the client options take. The callbacks are the
// monitor's own methods so the driver's event objects never leave this package.
// A nil monitor returns nil: nothing is installed.
func (m *Monitor) Driver() *event.CommandMonitor {
	if m == nil {
		return nil
	}
	return &event.CommandMonitor{
		Started:   m.Started,
		Succeeded: m.Succeeded,
		Failed:    m.Failed,
	}
}

// Started opens the span for one command attempt.
func (m *Monitor) Started(ctx context.Context, evt *event.CommandStartedEvent) {
	if m == nil || m.tracker == nil || evt == nil {
		return
	}
	operation := evt.CommandName
	if operation == "" || housekeeping[strings.ToLower(operation)] {
		return
	}
	reported := ""
	if _, known := operations[operation]; known {
		reported = operation
	}
	m.tracker.Start(ctx, inflight.Attempt{
		Connection: evt.ConnectionID,
		Request:    evt.RequestID,
		Operation:  reported,
		Namespace:  evt.DatabaseName,
		Collection: m.collectionOf(operation, evt.Command),
	})
}

// Succeeded closes the span the matching Started opened.
func (m *Monitor) Succeeded(_ context.Context, evt *event.CommandSucceededEvent) {
	if m == nil || m.tracker == nil || evt == nil {
		return
	}
	m.tracker.Finish(evt.ConnectionID, evt.RequestID, codes.Unset)
}

// Failed closes the span and marks it failed without a description: driver
// errors can quote a filter value, so neither the message nor the code is
// exported.
func (m *Monitor) Failed(_ context.Context, evt *event.CommandFailedEvent) {
	if m == nil || m.tracker == nil || evt == nil {
		return
	}
	m.tracker.Finish(evt.ConnectionID, evt.RequestID, codes.Error)
}

// collectionOf reads the one field that may name a collection, and only when
// the name is one the service declared. For `getMore` that is its `collection`
// field and never its value, which is the cursor ID. No other element of the
// command document is looked at, which is what keeps a filter out of the span.
func (m *Monitor) collectionOf(commandName string, command bson.Raw) string {
	if len(command) == 0 {
		return ""
	}
	field := commandName
	if commandName == getMoreCommand {
		field = "collection"
	}
	value, err := command.LookupErr(field)
	if err != nil {
		return ""
	}
	name, ok := value.StringValueOK()
	if !ok {
		return ""
	}
	if _, tracked := m.collections[name]; !tracked {
		return ""
	}
	return name
}
