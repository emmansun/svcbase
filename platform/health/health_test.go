package health

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestComposerCachesWithinTheTTL(t *testing.T) {
	var calls atomic.Int32
	composer := NewComposer(time.Second, 50*time.Millisecond)
	composer.Register(CheckerFunc{
		CheckerName: "mongodb",
		Fn: func(context.Context) Result {
			calls.Add(1)
			return Result{Status: StatusPass}
		},
	}, true)

	composer.Snapshot(context.Background())
	composer.Snapshot(context.Background())
	if got := calls.Load(); got != 1 {
		t.Errorf("check ran %d times inside the TTL, want 1", got)
	}

	time.Sleep(60 * time.Millisecond)
	composer.Snapshot(context.Background())
	if got := calls.Load(); got != 2 {
		t.Errorf("check ran %d times after the TTL, want 2", got)
	}
}

func TestAZeroTTLNeverReusesAResult(t *testing.T) {
	// A zero TTL is "no caching", not "cache for one clock tick": answering a
	// probe with the previous probe's outcome is the behaviour the setting exists
	// to forbid.
	var calls atomic.Int32
	composer := NewComposer(time.Second, 0)
	composer.Register(CheckerFunc{
		CheckerName: "mongodb",
		Fn: func(context.Context) Result {
			calls.Add(1)
			return Result{Status: StatusPass}
		},
	}, true)

	composer.Snapshot(context.Background())
	composer.Snapshot(context.Background())
	if got := calls.Load(); got != 2 {
		t.Errorf("check ran %d times with caching off, want 2", got)
	}
}

func TestComposerBoundsACheckThatIgnoresItsContext(t *testing.T) {
	composer := NewComposer(20*time.Millisecond, 0)
	composer.Register(CheckerFunc{
		CheckerName: "azure-blob",
		Fn: func(context.Context) Result {
			time.Sleep(time.Second)
			return Result{Status: StatusPass}
		},
	}, true)

	start := time.Now()
	snapshot := composer.Snapshot(context.Background())
	elapsed := time.Since(start)

	if elapsed > 500*time.Millisecond {
		t.Errorf("snapshot took %s, want it bounded by the check timeout", elapsed)
	}
	if result := snapshot["azure-blob"]; result.Status != StatusFail {
		t.Errorf("status = %s, want fail", result.Status)
	}
	if message, _ := snapshot["azure-blob"].Output["error"].(string); message != "dependency check timed out" {
		t.Errorf("output = %v, want a timeout diagnostic", snapshot["azure-blob"].Output)
	}
}

func TestComposerSurvivesAPanickingCheck(t *testing.T) {
	composer := NewComposer(time.Second, 0)
	composer.Register(CheckerFunc{
		CheckerName: "ali-oss",
		Fn: func(context.Context) Result {
			panic("boom")
		},
	}, true)

	snapshot := composer.Snapshot(context.Background())
	result := snapshot["ali-oss"]
	if result.Status != StatusFail {
		t.Errorf("status = %s, want fail", result.Status)
	}
	// The panic value is a payload; the probe body names the failure instead.
	if message, _ := result.Output["error"].(string); message != "dependency check panicked" {
		t.Errorf("output = %v, want the reviewed panic diagnostic", result.Output)
	}
}

func TestSnapshotStampsTheCheckTime(t *testing.T) {
	composer := NewComposer(time.Second, 0)
	composer.Register(CheckerFunc{
		CheckerName: "mongodb",
		Fn:          func(context.Context) Result { return Result{Status: StatusPass} },
	}, true)

	result := composer.Snapshot(context.Background())["mongodb"]
	if result.CheckedAt.IsZero() {
		t.Error("a check that reported no time must be stamped by the composer")
	}
}

// Failing and CriticalReady are the same statement in two shapes: the names of
// the critical dependencies that are down, and whether there are any.
func TestFailingNamesOnlyCriticalFailures(t *testing.T) {
	composer := NewComposer(time.Second, 0)
	composer.Register(CheckerFunc{
		CheckerName: "mongodb",
		Fn:          func(context.Context) Result { return Result{Status: StatusPass} },
	}, true)
	composer.Register(CheckerFunc{
		CheckerName: "idcs",
		Fn:          func(context.Context) Result { return Result{Status: StatusFail} },
	}, true)
	composer.Register(CheckerFunc{
		CheckerName: "ali-oss",
		Fn:          func(context.Context) Result { return Result{Status: StatusFail} },
	}, false)

	failing := composer.Failing(context.Background())
	if len(failing) != 1 || failing[0] != "idcs" {
		t.Fatalf("failing = %v, want only the critical failure", failing)
	}
	if composer.CriticalReady(context.Background()) {
		t.Error("a failing critical check must withdraw readiness")
	}

	// A warning is a degradation, not an outage.
	warned := NewComposer(time.Second, 0)
	warned.Register(CheckerFunc{
		CheckerName: "idcs",
		Fn:          func(context.Context) Result { return Result{Status: StatusWarn} },
	}, true)
	if !warned.CriticalReady(context.Background()) {
		t.Error("a critical warning must not withdraw readiness")
	}
}

func TestWithNoChecksRegisteredTheServiceIsReady(t *testing.T) {
	composer := NewComposer(time.Second, time.Second)
	if failing := composer.Failing(context.Background()); len(failing) != 0 {
		t.Errorf("failing = %v, want none", failing)
	}
	if !composer.CriticalReady(context.Background()) {
		t.Error("a composer with no checks has nothing to wait for")
	}
}

func TestAggregateReportsTheWorstStatus(t *testing.T) {
	cases := []struct {
		name    string
		results map[string]Result
		want    Status
	}{
		{"empty", nil, StatusPass},
		{"all pass", map[string]Result{"a": {Status: StatusPass}}, StatusPass},
		{"a warning", map[string]Result{"a": {Status: StatusPass}, "b": {Status: StatusWarn}}, StatusWarn},
		{"a failure outranks a warning", map[string]Result{"a": {Status: StatusWarn}, "b": {Status: StatusFail}}, StatusFail},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := Aggregate(testCase.results); got != testCase.want {
				t.Errorf("aggregate = %s, want %s", got, testCase.want)
			}
		})
	}
}

// TestAFailedReloadRaisesTheConfigurationCheck covers the reload half of the
// loud-failure requirement: a failed reload keeps the snapshot and withdraws
// readiness, rather than degrading to an empty view or restarting the pod.
func TestAFailedReloadRaisesTheConfigurationCheck(t *testing.T) {
	// stale stands in for the resolver's Health: it reports the cause and holds
	// no value, exactly as a configuration resolver does.
	var stale error
	composer := NewComposer(time.Second, 0)
	composer.Register(ConfigChecker("configuration", func() error { return stale }), true)

	if !composer.CriticalReady(context.Background()) {
		t.Fatal("readiness must stay open while the snapshot is current")
	}

	stale = errors.New("cmsconfig: unavailable: fetch https://config-service/config: connection refused")

	result := composer.Snapshot(context.Background())["configuration"]
	if result.Status != StatusFail {
		t.Errorf("configuration check = %s, want fail", result.Status)
	}
	if cause, ok := result.Output["error"].(string); !ok || !strings.Contains(cause, "config-service") {
		t.Errorf("check output = %v, want the redacted cause", result.Output)
	}
	if failing := composer.Failing(context.Background()); len(failing) != 1 || failing[0] != "configuration" {
		t.Errorf("failing = %v, want the stale configuration named", failing)
	}

	// Recovery clears the signal without touching the snapshot.
	stale = nil
	if !composer.CriticalReady(context.Background()) {
		t.Error("readiness must reopen once the reload succeeds again")
	}
}

func TestTheConfigurationCheckIsOptional(t *testing.T) {
	// No resolver means no staleness signal, which must read as passing rather
	// than as an unregistered dependency that gates readiness forever.
	result := ConfigChecker("configuration", nil).Check(context.Background())
	if result.Status != StatusPass {
		t.Errorf("status = %s, want pass", result.Status)
	}
}
