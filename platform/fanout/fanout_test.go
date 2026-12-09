package fanout

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/emmansun/svcbase/platform/safecall"
)

// Results are index-aligned no matter which item finishes first.
func TestMapPreservesInputOrder(t *testing.T) {
	items := []int{0, 1, 2, 3, 4, 5}
	results, errs := Map(context.Background(), nil, "test", items, Policy{Workers: 3}, func(_ context.Context, index int, item int) (int, error) {
		if index == 0 {
			// Finishes last; the slowest item still owns slot 0.
			time.Sleep(20 * time.Millisecond)
		}
		return item * 10, nil
	})
	for index, err := range errs {
		if err != nil {
			t.Fatalf("errs[%d] = %v, want nil", index, err)
		}
	}
	for index, item := range items {
		if results[index] != item*10 {
			t.Fatalf("results = %v, want %d at slot %d", results, item*10, index)
		}
	}
}

// Continue is the per-item result array: one failed entry does not stop the rest.
func TestMapContinueAttemptsEveryItem(t *testing.T) {
	var calls atomic.Int32
	failure := errors.New("provider refused")
	items := []int{0, 1, 2, 3}
	results, errs := Map(context.Background(), nil, "test", items, Policy{Workers: 2, Mode: Continue}, func(_ context.Context, index int, item int) (int, error) {
		calls.Add(1)
		if index == 1 {
			return 0, failure
		}
		return item, nil
	})
	if calls.Load() != int32(len(items)) {
		t.Fatalf("calls = %d, want %d", calls.Load(), len(items))
	}
	if !errors.Is(errs[1], failure) {
		t.Fatalf("errs[1] = %v, want the item's failure", errs[1])
	}
	if errs[0] != nil || errs[2] != nil || errs[3] != nil {
		t.Fatalf("errs = %v, want only the failing slot set", errs)
	}
	if results[0] != 0 || results[2] != 2 || results[3] != 3 {
		t.Fatalf("results = %v, want the siblings' values kept", results)
	}
}

// StopOnFailure starts nothing after the first failure, and a slot that never
// ran keeps its zero value with a nil error.
func TestMapStopOnFailureStartsNothingAfterFailure(t *testing.T) {
	var calls atomic.Int32
	failure := errors.New("provider refused")
	results, errs := Map(context.Background(), nil, "test", []int{0, 1, 2, 3, 4, 5}, Policy{Workers: 1, Mode: StopOnFailure}, func(_ context.Context, index int, _ int) (int, error) {
		calls.Add(1)
		if index == 2 {
			return 0, failure
		}
		return index, nil
	})
	if calls.Load() != 3 {
		t.Fatalf("calls = %d, want dispatching to stop after item 2", calls.Load())
	}
	if !errors.Is(errs[2], failure) {
		t.Fatalf("errs[2] = %v, want the failure", errs[2])
	}
	if errs[3] != nil || errs[4] != nil || errs[5] != nil {
		t.Fatalf("errs = %v, want the unstarted slots untouched", errs)
	}
	if results[3] != 0 || results[4] != 0 || results[5] != 0 {
		t.Fatalf("results = %v, want zero values for the unstarted slots", results)
	}
}

// A panic on a worker fails that item instead of terminating the process, and
// carries the caller's label and a stack into the log.
func TestMapConvertsPanicToError(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))

	_, errs := Map(context.Background(), logger, "test fan-out", []int{0, 1}, Policy{Workers: 2}, func(_ context.Context, index int, item int) (int, error) {
		if index == 0 {
			panic("provider connection is nil")
		}
		return item, nil
	})
	if !errors.Is(errs[0], safecall.ErrPanic) {
		t.Fatalf("errs[0] = %v, want ErrPanic", errs[0])
	}
	logs := buf.String()
	if !strings.Contains(logs, "test fan-out") || !strings.Contains(logs, "provider connection is nil") || !strings.Contains(logs, `"stack"`) {
		t.Fatalf("panic not reported with the label and stack: %s", logs)
	}
}

// StopOnFailure is the settle-then-report policy: a cancelled fan-out starts no
// new item.
func TestMapStopOnFailureStopsClaimingOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int32
	_, _ = Map(ctx, nil, "test", []int{0, 1, 2, 3, 4, 5}, Policy{Workers: 2, Mode: StopOnFailure}, func(context.Context, int, int) (int, error) {
		calls.Add(1)
		cancel()
		return 0, nil
	})
	if calls.Load() > 2 {
		t.Fatalf("calls = %d, want dispatching to stop at the worker limit", calls.Load())
	}
}

// StopOnCancel is the result-mode policy: a cancellation ends the batch, a
// failed item does not.
func TestMapStopOnCancel(t *testing.T) {
	t.Run("cancellation skips the rest", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var calls atomic.Int32
		_, _ = Map(ctx, nil, "test", []int{0, 1, 2, 3}, Policy{Workers: 1, Mode: StopOnCancel}, func(context.Context, int, int) (int, error) {
			calls.Add(1)
			cancel()
			return 0, nil
		})
		if calls.Load() != 1 {
			t.Fatalf("calls = %d, want the batch to end with the cancellation", calls.Load())
		}
	})
	t.Run("a failure does not", func(t *testing.T) {
		var calls atomic.Int32
		failure := errors.New("refused")
		_, errs := Map(context.Background(), nil, "test", []int{0, 1, 2, 3}, Policy{Workers: 1, Mode: StopOnCancel}, func(_ context.Context, index int, item int) (int, error) {
			calls.Add(1)
			if index == 0 {
				return 0, failure
			}
			return item, nil
		})
		if calls.Load() != 4 {
			t.Fatalf("calls = %d, want every item attempted", calls.Load())
		}
		if !errors.Is(errs[0], failure) || errs[3] != nil {
			t.Fatalf("errs = %v, want only the failing slot set", errs)
		}
	})
}

// Continue keeps asking for items after the caller gave up: its callers judge a
// peer they never asked differently from one that failed.
func TestMapContinueAsksEveryItemAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int32
	_, _ = Map(ctx, nil, "test", []int{0, 1, 2, 3}, Policy{Workers: 2, Mode: Continue}, func(context.Context, int, int) (int, error) {
		calls.Add(1)
		cancel()
		return 0, nil
	})
	if calls.Load() != 4 {
		t.Fatalf("calls = %d, want every item attempted", calls.Load())
	}
}

// An empty fan-out is a non-nil empty result, so a caller can serialize [].
func TestMapEmpty(t *testing.T) {
	results, errs := Map[string, int](context.Background(), nil, "test", nil, Policy{Workers: 4}, func(context.Context, int, string) (int, error) {
		t.Fatal("fn must not run for an empty fan-out")
		return 0, nil
	})
	if results == nil || len(results) != 0 || errs == nil || len(errs) != 0 {
		t.Fatalf("results = %v errs = %v, want non-nil empty slices", results, errs)
	}
}

// Abandon returns at the first failure while its siblings are still running.
func TestAbandonReturnsBeforeSiblingsFinish(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	var started atomic.Int32
	failure := errors.New("first failure")
	returned := make(chan error, 1)
	go func() {
		_, err := Abandon(context.Background(), nil, "test", []int{0, 1, 2, 3, 4, 5}, 4, func(_ context.Context, index int, _ int) (int, error) {
			started.Add(1)
			if index == 0 {
				return 0, failure
			}
			// An operation already handed to a peer cannot be unsent: the sibling
			// finishes after the caller has already been answered.
			<-release
			return index, nil
		})
		returned <- err
	}()

	select {
	case err := <-returned:
		if !errors.Is(err, failure) {
			t.Fatalf("err = %v, want the first failure", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Abandon waited for the blocked siblings")
	}

	// Dispatching stopped before the caller was answered, so the pool cannot
	// still start the items behind the blocked siblings.
	releaseOnce.Do(func() { close(release) })
	if got := started.Load(); got > 4 {
		t.Fatalf("started = %d after the early return, want at most the worker count", got)
	}
}

// A leftover sibling is bounded by the caller's deadline, and by nothing the
// failure decided: disarming the parent's cancellation is what lets an already
// submitted operation be recorded after the response is written.
func TestAbandonLeavesSiblingsBoundedByTheCallersDeadline(t *testing.T) {
	deadline := time.Now().Add(10 * time.Second)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()

	failure := errors.New("first failure")
	started := make(chan struct{})
	release := make(chan struct{})
	// Sent by value: the sibling keeps running after the caller has been
	// answered, so the test must not share memory with it.
	type sibling struct {
		keptDeadline bool
		err          error
	}
	settled := make(chan sibling, 1)

	_, err := Abandon(ctx, nil, "test", []int{0, 1}, 2, func(workCtx context.Context, index int, _ int) (int, error) {
		if index == 0 {
			<-started
			return 0, failure
		}
		close(started)
		<-release
		got, ok := workCtx.Deadline()
		settled <- sibling{keptDeadline: ok && got.Equal(deadline), err: workCtx.Err()}
		return 1, nil
	})
	if !errors.Is(err, failure) {
		t.Fatalf("err = %v, want the first failure", err)
	}

	close(release)
	select {
	case out := <-settled:
		if !out.keptDeadline {
			t.Fatal("the leftover sibling lost the caller's deadline")
		}
		if out.err != nil {
			t.Fatalf("leftover sibling's context = %v, want the deadline to be its only bound", out.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the leftover sibling never settled")
	}
}

// The success path of Abandon waits for every item and returns ordered results.
func TestAbandonWaitsForAllOnSuccess(t *testing.T) {
	results, err := Abandon(context.Background(), nil, "test", []int{0, 1, 2, 3}, 2, func(_ context.Context, index int, item int) (int, error) {
		if index == 0 {
			time.Sleep(10 * time.Millisecond)
		}
		return item * 2, nil
	})
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	for index, item := range []int{0, 1, 2, 3} {
		if results[index] != item*2 {
			t.Fatalf("results = %v, want %d at slot %d", results, item*2, index)
		}
	}
}

// A cancelled caller is reported as cancellation, never as a finished batch.
func TestAbandonReportsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Abandon(ctx, nil, "test", []int{0, 1}, 2, func(context.Context, int, int) (int, error) {
		return 0, nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}
