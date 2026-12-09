package lifecycle

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A fresh manager is neither started, ready nor draining: the probes must report
// "starting" rather than claim a state the process has not reached.
func TestProbeStateBeforeAndAfterReady(t *testing.T) {
	m := NewManager(100*time.Millisecond, time.Second)

	if m.Ready() || m.Started() || m.Draining() {
		t.Fatal("a fresh manager must be not started, not ready and not draining")
	}
	m.MarkReady()
	if !m.Ready() || !m.Started() {
		t.Fatal("MarkReady must open both the startup and the readiness signal")
	}
}

// Startup completion and readiness are separate facts: the startup probe passes
// as soon as the listener is bound, while readiness waits for admission.
func TestStatusSeparatesStartupFromReadiness(t *testing.T) {
	m := NewManager(100*time.Millisecond, time.Second)

	if ready, reason := m.Status(); ready || reason != "startup has not completed" {
		t.Fatalf("before startup = %v/%q, want not ready and the initial reason", ready, reason)
	}

	m.MarkStarted()
	if ready, reason := m.Status(); ready || reason != "startup is still in progress" {
		t.Fatalf("after startup = %v/%q, want not ready and the startup reason", ready, reason)
	}
	if !m.Started() {
		t.Fatal("MarkStarted must report the startup probe as satisfied")
	}

	m.MarkReady()
	if ready, _ := m.Status(); !ready {
		t.Fatal("MarkReady must report ready")
	}
}

// Readiness is withdrawn before the drain and never restored, even if the
// platform keeps probing while the process terminates.
func TestWithdrawReadyIsPermanent(t *testing.T) {
	m := NewManager(100*time.Millisecond, time.Second)
	m.MarkStarted()
	m.MarkReady()
	if ready, _ := m.Status(); !ready {
		t.Fatal("a started manager that was marked ready must report ready")
	}

	m.WithdrawReady("shutdown has begun")
	if ready, reason := m.Status(); ready || reason != "shutdown has begun" {
		t.Fatalf("ready = %v/%q, want the withdrawal and its reason", ready, reason)
	}

	m.MarkReady()
	if ready, _ := m.Status(); ready {
		t.Fatal("readiness must not be restored after it was withdrawn")
	}
}

// Readiness is withdrawn the moment draining begins, before admission stops.
func TestReadinessWithdrawnOnDrain(t *testing.T) {
	mgr := NewManager(time.Second, 2*time.Second)
	mgr.MarkReady()
	if !mgr.Ready() {
		t.Fatal("want ready after MarkReady")
	}

	withdrawn := make(chan struct{})
	err := mgr.Drain(context.Background(), func(ctx context.Context) error {
		if mgr.Ready() {
			t.Error("readiness must be false during drain")
		}
		if !mgr.Draining() {
			t.Error("draining flag must be set")
		}
		close(withdrawn)
		return nil
	})
	if err != nil {
		t.Fatalf("drain error: %v", err)
	}
	<-withdrawn
	if mgr.Ready() {
		t.Fatal("readiness must remain false after drain")
	}
	if _, reason := mgr.Status(); reason != "shutdown has begun" {
		t.Errorf("status reason = %q, want the drain reason", reason)
	}
	select {
	case <-mgr.Done():
	default:
		t.Fatal("Done must be closed after drain")
	}
}

// An active in-flight request completes within the drain budget while new
// admission stops (http.Server.Shutdown semantics).
func TestActiveRequestDrainsWithinBudget(t *testing.T) {
	var completed atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(80 * time.Millisecond)
		completed.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	mgr := NewManager(time.Second, 2*time.Second)
	mgr.MarkReady()

	// Start an in-flight request.
	reqDone := make(chan int, 1)
	go func() {
		resp, err := srv.Client().Get(srv.URL)
		if err != nil {
			reqDone <- -1
			return
		}
		defer resp.Body.Close()
		reqDone <- resp.StatusCode
	}()
	time.Sleep(20 * time.Millisecond) // let the request enter the handler

	err := mgr.Drain(context.Background(), func(ctx context.Context) error {
		return srv.Config.Shutdown(ctx)
	})
	if err != nil {
		t.Fatalf("drain error: %v", err)
	}
	if !completed.Load() {
		t.Fatal("in-flight request must complete during drain")
	}
	if code := <-reqDone; code != http.StatusOK {
		t.Fatalf("in-flight request status = %d, want 200", code)
	}
}

// A hanging request that exceeds the drain deadline surfaces the deadline error
// so the caller can force-close; the sequence still finishes bounded.
func TestDrainDeadlineExceeded(t *testing.T) {
	mgr := NewManager(40*time.Millisecond, 200*time.Millisecond)
	mgr.MarkReady()

	err := mgr.Drain(context.Background(), func(ctx context.Context) error {
		<-ctx.Done() // simulate a request that never finishes
		return ctx.Err()
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain error = %v, want deadline exceeded", err)
	}
	select {
	case <-mgr.Done():
	default:
		t.Fatal("Done must close even on deadline expiry")
	}
}

// The drain stays inside its own budget even when admission has to be cut off.
func TestDrainIsBoundedByDrainTimeout(t *testing.T) {
	m := NewManager(30*time.Millisecond, 500*time.Millisecond)
	m.MarkReady()

	start := time.Now()
	err := m.Drain(context.Background(), func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("a drain that exceeds its deadline must report it")
	}
	if !strings.Contains(err.Error(), "drain admission") {
		t.Errorf("error %q must name the admission step", err)
	}
	if elapsed > 400*time.Millisecond {
		t.Errorf("drain took %s, longer than the bounded budget", elapsed)
	}
}

// Dependency hooks run after admission stops, in registration order; a failing
// hook is reported without skipping the others.
func TestHooksRunInOrderAfterAdmissionStops(t *testing.T) {
	m := NewManager(time.Second, 2*time.Second)

	var mu sync.Mutex
	var order []string
	var drainedFirst atomic.Bool
	record := func(name string) {
		mu.Lock()
		order = append(order, name)
		mu.Unlock()
	}
	m.RegisterHook("telemetry", func(context.Context) error {
		if !drainedFirst.Load() {
			t.Error("hooks must run after admission stops")
		}
		record("telemetry")
		return nil
	})
	m.RegisterHook("mongo", func(context.Context) error {
		record("mongo")
		return nil
	})

	err := m.Drain(context.Background(), func(context.Context) error {
		drainedFirst.Store(true)
		record("admission")
		return nil
	})
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	want := []string{"admission", "telemetry", "mongo"}
	if len(order) != len(want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order = %v, want %v", order, want)
		}
	}
}

// Every failing hook is named in the joined error.
func TestHookFailuresAreReportedTogether(t *testing.T) {
	m := NewManager(100*time.Millisecond, time.Second)
	m.RegisterHook("telemetry", func(context.Context) error {
		return errors.New("flush failed")
	})
	m.RegisterHook("mongo", func(context.Context) error {
		return errors.New("close failed")
	})

	err := m.Drain(context.Background(), nil)
	if err == nil {
		t.Fatal("hook failures must be reported")
	}
	for _, want := range []string{"telemetry", "flush failed", "mongo", "close failed"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
}

// A second signal is not a second shutdown: the duplicate call waits for the
// sequence already running and does not stop admission again.
func TestSecondDrainWaitsForTheSameSequence(t *testing.T) {
	m := NewManager(100*time.Millisecond, time.Second)
	m.MarkReady()

	var mu sync.Mutex
	var calls int
	admissionStarted := make(chan struct{})
	first := make(chan error, 1)
	go func() {
		first <- m.Drain(context.Background(), func(context.Context) error {
			mu.Lock()
			calls++
			mu.Unlock()
			close(admissionStarted)
			time.Sleep(20 * time.Millisecond)
			return nil
		})
	}()

	// Wait until the first sequence owns the manager, so the second call is
	// unambiguously the duplicate signal (SIGINT after SIGTERM).
	<-admissionStarted
	if err := m.Drain(context.Background(), func(context.Context) error {
		mu.Lock()
		calls++
		mu.Unlock()
		return nil
	}); err != nil {
		t.Fatalf("second Drain: %v", err)
	}
	if err := <-first; err != nil {
		t.Fatalf("first Drain: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if calls != 1 {
		t.Errorf("admission stopped %d times, want 1", calls)
	}
}

// A resource is closed after everything registered on top of it, which is the
// only order in which a dependency is still open while its dependants release
// themselves.
func TestRunClosesInReverseRegistrationOrder(t *testing.T) {
	var order []string
	steps := &Steps{}
	for _, name := range []string{"mongo", "plans", "core-solace"} {
		name := name
		steps.Add(name, func(context.Context) error {
			order = append(order, name)
			return nil
		})
	}

	if err := steps.Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	if got := strings.Join(order, ","); got != "core-solace,plans,mongo" {
		t.Fatalf("close order = %q, want the reverse of the registration order", got)
	}
}

// One failing close must not leave the resources registered under it open, and
// the joined error still names the step that failed.
func TestRunClosesEveryStepAfterAFailure(t *testing.T) {
	var closed []string
	steps := &Steps{}
	steps.Add("mongo", func(context.Context) error {
		closed = append(closed, "mongo")
		return nil
	})
	steps.Add("plans", func(context.Context) error {
		closed = append(closed, "plans")
		return errors.New("the refresh loop did not stop")
	})
	steps.Add("core-solace", func(context.Context) error {
		closed = append(closed, "core-solace")
		return nil
	})

	err := steps.Run(context.Background())
	if err == nil {
		t.Fatal("a failing step must be reported")
	}
	if !strings.Contains(err.Error(), "plans") {
		t.Fatalf("error = %q, want it to name the failing step", err)
	}
	if got := strings.Join(closed, ","); got != "core-solace,plans,mongo" {
		t.Fatalf("close order = %q, want every step attempted", got)
	}
}

// A close that returns the budget's own error was cut short by the shutdown
// deadline, not by the resource, and must not read as if the resource refused
// to close. Both kinds are still reported, and a step's own failure keeps its
// own words.
func TestRunSeparatesASpentBudgetFromAFailingStep(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	steps := &Steps{}
	steps.Add("telemetry", func(ctx context.Context) error { return ctx.Err() })
	steps.Add("mongo", func(context.Context) error {
		return errors.New("the pool is already closed")
	})

	err := steps.Run(ctx)
	if err == nil {
		t.Fatal("both failures must be reported")
	}
	for _, want := range []string{
		"telemetry",
		"budget ran out",
		"mongo",
		"the pool is already closed",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
}

// The hooks share one budget on purpose, so the first to exhaust it leaves the
// following ones with a cancelled context. What the log must separate is a hook
// that ran out of time from one that reached its resource and failed.
func TestDrainSeparatesASpentBudgetFromAFailingHook(t *testing.T) {
	m := NewManager(10*time.Millisecond, 30*time.Millisecond)
	m.RegisterHook("telemetry", func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	m.RegisterHook("mongo", func(context.Context) error {
		return errors.New("the pool is already closed")
	})

	err := m.Drain(context.Background(), nil)
	if err == nil {
		t.Fatal("both failures must be reported")
	}
	for _, want := range []string{
		"shutdown telemetry",
		"budget ran out",
		"shutdown mongo",
		"the pool is already closed",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
}

// The composition root hands its steps to another owner; a caller that appended
// to what List returned must not be able to change what this value will close.
func TestListReturnsACopyInRegistrationOrder(t *testing.T) {
	steps := &Steps{}
	steps.Add("mongo", func(context.Context) error { return nil })
	steps.Add("plans", func(context.Context) error { return nil })

	list := steps.List()
	if len(list) != 2 || list[0].Name != "mongo" || list[1].Name != "plans" {
		t.Fatalf("list = %v, want the registration order", list)
	}
	list[0].Name = "changed"
	if again := steps.List(); again[0].Name != "mongo" {
		t.Fatalf("List aliased the registered steps: %q", again[0].Name)
	}
	if steps.Len() != 2 {
		t.Fatalf("len = %d, want 2", steps.Len())
	}
}

// A registration without a close is not a step: counting it would make a startup
// diagnostic promise a release that never happens.
func TestAddIgnoresAStepWithoutAClose(t *testing.T) {
	steps := &Steps{}
	steps.Add("nothing", nil)
	if steps.Len() != 0 {
		t.Fatalf("len = %d, want none", steps.Len())
	}
}
