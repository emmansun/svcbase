package workpool

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The pool tests drive the executor with tasks that park until the test releases
// them, so "how many run at once" is observed rather than slept on.

func newTestPool(t *testing.T, limit, backlog int) (*Pool, context.CancelFunc) {
	t.Helper()
	base, stop := context.WithCancel(context.Background())
	pool := New(Options{Limit: limit, Backlog: backlog, Base: base})
	t.Cleanup(func() {
		stop()
		waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := pool.Wait(waitCtx); err != nil {
			t.Errorf("the pool did not stop: %v", err)
		}
	})
	return pool, stop
}

func TestThePoolRunsNoMoreTasksAtOnceThanItsLimit(t *testing.T) {
	pool, stop := newTestPool(t, 2, 8)

	started := make(chan string, 5)
	release := make(chan struct{})
	for i := 0; i < 5; i++ {
		name := "task-" + string(rune('a'+i))
		if err := pool.Submit(context.Background(), func() {
			started <- name
			<-release
		}); err != nil {
			t.Fatalf("submit %s: %v", name, err)
		}
	}
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d tasks started while the limit is 2", i)
		}
	}
	select {
	case name := <-started:
		t.Fatalf("%s started while both workers were still busy", name)
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	stop()
}

func TestThePoolRefusesWhenTheQueueIsFull(t *testing.T) {
	// A bounded queue that grew or blocked would hide the pressure from the
	// caller, which is the party that has to answer for the work.
	pool, _ := newTestPool(t, 1, 1)

	running := make(chan struct{})
	release := make(chan struct{})
	if err := pool.Submit(context.Background(), func() {
		close(running)
		<-release
	}); err != nil {
		t.Fatalf("the one worker did not take the first task: %v", err)
	}
	<-running
	if err := pool.Submit(context.Background(), func() {}); err != nil {
		t.Fatalf("the backlog did not take the second task: %v", err)
	}

	if err := pool.Submit(context.Background(), func() {
		t.Error("the refusing pool ran a task it said it would not take")
	}); !errors.Is(err, ErrFull) {
		t.Errorf("submit on a full queue = %v, want ErrFull", err)
	}

	close(release)
}

func TestThePoolGivesAContinuationAPlaceOfItsOwn(t *testing.T) {
	// The backlog is full exactly when a pass hands its rest back, so a
	// continuation is offered to a place of its own: the refusal that stopped
	// new work does not also stop the work the pool already accepted.
	pool, _ := newTestPool(t, 1, 1)

	started := make(chan struct{})
	release := make(chan struct{})
	if err := pool.Submit(context.Background(), func() {
		close(started)
		<-release
	}); err != nil {
		t.Fatalf("the one worker did not take the first task: %v", err)
	}
	<-started
	if err := pool.Submit(context.Background(), func() {}); err != nil {
		t.Fatalf("the backlog did not take the second task: %v", err)
	}
	if err := pool.Submit(context.Background(), func() {
		t.Error("the pool took new work its backlog had no room for")
	}); !errors.Is(err, ErrFull) {
		t.Fatalf("submit on a full backlog = %v, want ErrFull", err)
	}

	ran := make(chan struct{})
	if err := pool.SubmitContinuation(context.Background(), func() { close(ran) }); err != nil {
		t.Fatalf("the continuation was refused while the backlog was full: %v", err)
	}

	close(release)
	select {
	case <-ran:
	case <-time.After(2 * time.Second):
		t.Fatal("the continuation was taken but never ran")
	}
}

func TestThePoolTakesTheBacklogAndTheContinuationsInTurn(t *testing.T) {
	// Neither side may starve the other: a batch that keeps handing its rest
	// back has to let queued work run, and a backlog that never empties has to
	// let the rest of the batch run. The worker asks one queue first and swaps
	// the preference every round, so the two alternate.
	pool, _ := newTestPool(t, 1, 2)

	order := make(chan string, 4)
	started := make(chan struct{})
	release := make(chan struct{})
	if err := pool.Submit(context.Background(), func() {
		close(started)
		<-release
		order <- "first"
	}); err != nil {
		t.Fatalf("the worker did not take the first task: %v", err)
	}
	<-started
	for _, name := range []string{"second", "third"} {
		if err := pool.Submit(context.Background(), func() { order <- name }); err != nil {
			t.Fatalf("the backlog did not take %s: %v", name, err)
		}
	}
	if err := pool.SubmitContinuation(context.Background(), func() { order <- "continuation" }); err != nil {
		t.Fatalf("no place took the continuation: %v", err)
	}

	close(release)
	for _, want := range []string{"first", "continuation", "second", "third"} {
		select {
		case got := <-order:
			if got != want {
				t.Fatalf("ran %q, want %q", got, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%q never ran", want)
		}
	}
}

func TestThePoolTakesNothingWhenTheRequestIsAlreadyDone(t *testing.T) {
	// The request is what admission is for: once it is gone, the pool must not
	// hold a task that would start after the caller gave up on it.
	pool, _ := newTestPool(t, 1, 4)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	var ran atomic.Int32
	err := pool.Submit(cancelled, func() { ran.Add(1) })
	if !errors.Is(err, context.Canceled) {
		t.Errorf("submit for a cancelled request = %v, want the request's error", err)
	}
	if err := pool.SubmitContinuation(cancelled, func() { ran.Add(1) }); !errors.Is(err, context.Canceled) {
		t.Errorf("continuation for a cancelled request = %v, want the request's error", err)
	}
	time.Sleep(50 * time.Millisecond)
	if got := ran.Load(); got != 0 {
		t.Errorf("%d tasks ran for a request that was already gone", got)
	}
}

func TestThePoolTakesNothingOnceItIsStopped(t *testing.T) {
	pool, stop := newTestPool(t, 1, 2)
	stop()
	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := pool.Wait(waitCtx); err != nil {
		cancel()
		t.Fatalf("the workers did not stop: %v", err)
	}
	cancel()

	var ran atomic.Int32
	if err := pool.Submit(context.Background(), func() { ran.Add(1) }); !errors.Is(err, context.Canceled) {
		t.Errorf("submit after the pool stopped = %v, want the pool's stopped error", err)
	}
	if err := pool.SubmitContinuation(context.Background(), func() { ran.Add(1) }); !errors.Is(err, context.Canceled) {
		t.Errorf("continuation after the pool stopped = %v, want the pool's stopped error", err)
	}
	time.Sleep(50 * time.Millisecond)
	if got := ran.Load(); got != 0 {
		t.Errorf("%d tasks ran after the pool was stopped", got)
	}
}

// A stop can land while a task is already queued. take() asks the queue before
// it asks base.Done(), so the task may still be taken and run once; the pool
// hands a task no context, so seeing the stop is the work's own job (a caller
// does that by deriving its budget from the same base). What must hold is that
// no task runs as if the pool were open, and that the workers still report
// through Wait.
func TestAQueuedTaskTakenAtTheStopLeavesNothingRunning(t *testing.T) {
	for round := 0; round < 100; round++ {
		base, stop := context.WithCancel(context.Background())
		pool := New(Options{Base: base, Limit: 1, Backlog: 1})

		running := make(chan struct{})
		release := make(chan struct{})
		if err := pool.Submit(context.Background(), func() {
			close(running)
			<-release
		}); err != nil {
			t.Fatalf("round %d: the worker did not take the blocking task: %v", round, err)
		}
		<-running

		var ranOpen atomic.Bool
		if err := pool.Submit(context.Background(), func() {
			if base.Err() == nil {
				ranOpen.Store(true)
			}
		}); err != nil {
			t.Fatalf("round %d: the queued task was refused: %v", round, err)
		}

		// The stop lands while the task is still queued. Releasing the worker then
		// leaves it facing a ready queue and a closed pool at once, which is the
		// order take() has to handle: the queue first, the stop only when both
		// queues are empty.
		stop()
		close(release)

		waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := pool.Wait(waitCtx)
		cancel()
		if err != nil {
			t.Fatalf("round %d: the workers did not stop: %v", round, err)
		}
		if ranOpen.Load() {
			t.Fatalf("round %d: a queued task ran with the pool still open", round)
		}
	}
}

// Submit checks the stop and then offers the task, which is two steps: a stop
// landing between them can still admit work, and the pool does not promise
// otherwise. It does promise that such a submit answers with admission,
// fullness or the stop - never with anything else - and that every worker still
// leaves.
func TestASubmitRacingAStopIsEitherRefusedOrAdmitted(t *testing.T) {
	for round := 0; round < 100; round++ {
		base, stop := context.WithCancel(context.Background())
		pool := New(Options{Base: base, Limit: 1, Backlog: 8})

		var unexpected atomic.Bool
		start := make(chan struct{})
		submitted := make(chan struct{})
		go func() {
			defer close(submitted)
			<-start
			for i := 0; i < 8; i++ {
				err := pool.Submit(context.Background(), func() {})
				if err != nil && !errors.Is(err, ErrFull) && !errors.Is(err, context.Canceled) {
					unexpected.Store(true)
				}
			}
		}()
		go stop()
		close(start)
		<-submitted

		waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := pool.Wait(waitCtx)
		cancel()
		if err != nil {
			t.Fatalf("round %d: the workers did not stop: %v", round, err)
		}
		if unexpected.Load() {
			t.Fatalf("round %d: a submit answered with neither admission, fullness nor the stop", round)
		}
	}
}

func TestThePoolWaitGivesUpWhenTheBudgetDoes(t *testing.T) {
	pool, stop := newTestPool(t, 1, 1)

	running := make(chan struct{})
	release := make(chan struct{})
	if err := pool.Submit(context.Background(), func() {
		close(running)
		<-release
	}); err != nil {
		t.Fatalf("the one worker did not take the task: %v", err)
	}
	<-running

	shortCtx, cancelShort := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelShort()
	if err := pool.Wait(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("wait = %v, want the spent budget", err)
	}

	close(release)
	stop()
	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := pool.Wait(waitCtx); err != nil {
		t.Errorf("wait after the release = %v, want the workers to have stopped", err)
	}
}

func TestTheZeroValueIsOneWorkerWithNoQueue(t *testing.T) {
	// A zero Options is the most conservative pool: one worker and no queue, so
	// a task is taken only while the worker is parked and refused otherwise.
	base, stop := context.WithCancel(context.Background())
	pool := New(Options{Base: base})
	defer func() {
		stop()
		waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := pool.Wait(waitCtx); err != nil {
			t.Errorf("the pool did not stop: %v", err)
		}
	}()

	started := make(chan string, 2)
	release := make(chan struct{})
	// With no queue, a task is taken only while a worker is parked on it; the
	// next worker to become free takes the offering.
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := pool.Submit(context.Background(), func() {
			started <- "first"
			<-release
		})
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no worker ever took the first task: %v", err)
		}
	}
	if got := <-started; got != "first" {
		t.Fatalf("started %q first", got)
	}

	if err := pool.Submit(context.Background(), func() { started <- "second" }); !errors.Is(err, ErrFull) {
		t.Errorf("submit while the only worker was busy = %v, want ErrFull", err)
	}

	close(release)
	deadline = time.Now().Add(2 * time.Second)
	for {
		err := pool.Submit(context.Background(), func() { started <- "second" })
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the worker never took the second task: %v", err)
		}
	}
	select {
	case got := <-started:
		if got != "second" {
			t.Errorf("started %q after the release", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the worker never ran the second task")
	}
}

func TestTheRefusalNamesThePoolAndNotTheTask(t *testing.T) {
	// The line a stopped pool writes identifies the pool, because the pool does
	// not know what the task was about and must not pretend to.
	base, stop := context.WithCancel(context.Background())
	stop()
	var logs bytes.Buffer
	pool := New(Options{
		Base:   base,
		Name:   "reprocess",
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	})

	if err := pool.Submit(context.Background(), func() {
		panic("the stopped pool ran the task")
	}); err == nil {
		t.Error("the stopped pool reported the task as queued")
	}

	text := logs.String()
	if !strings.Contains(text, `"pool":"reprocess"`) {
		t.Errorf("the refusal did not name the pool: %s", text)
	}
	if !strings.Contains(text, "was not queued") {
		t.Errorf("the refusal did not say what happened: %s", text)
	}
}
