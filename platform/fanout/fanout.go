// Package fanout runs an ordered, bounded fan-out of one call over a slice.
//
// The shape is one every concurrent fan-out converges on: at most N calls in
// flight, results in input order, and a first failure that stops new work while
// the calls already running are left to settle. Copies of that loop accumulate
// because each one has to remember the same three things: the workers run on
// their own goroutines outside whatever panic boundary serves the caller, so
// each call goes through safecall; the join order decides which error the caller
// sees; and what a cancelled context means, which a result array that records
// per-item failures cannot answer the same way a fail-fast batch does.
//
// The loop lives here once. What stays at a call site is its policy — what a
// failure or a cancellation does to the remaining items, and what a
// never-attempted slot means to it — plus the work itself.
package fanout

import (
	"context"
	"log/slog"
	"sync"

	"github.com/emmansun/svcbase/platform/safecall"
)

// Mode is what a failure or a cancellation does to the remaining items.
type Mode int

const (
	// Continue attempts every item. The result array carries successes and
	// failures side by side, and one failed entry does not stop the next. A
	// cancelled context does not stop the dispatch either: this mode's callers
	// judge the outcomes themselves, and a peer that was never asked is not the
	// same answer as a peer that failed — an unqueried node would be reported
	// down, an unsent proposal as a missing response.
	Continue Mode = iota

	// StopOnCancel starts no new item once the context is cancelled, but a
	// failed item does not stop the rest: the batch reports per-item outcomes,
	// and only a request that is gone ends it.
	StopOnCancel

	// StopOnFailure starts no new item after the first failure or cancellation
	// and waits for the calls already running. The fan-out can no longer succeed
	// as a whole, but an item that has started is never abandoned half-done.
	StopOnFailure
)

// Policy is the concurrency shape of one fan-out.
type Policy struct {
	// Workers is the concurrency limit: the maximum number of item calls in
	// flight. Zero or less means one; it is clamped to len(items).
	Workers int

	// Mode is what a failure or a cancellation does to the remaining items.
	Mode Mode
}

// Map runs fn over items with at most policy.Workers concurrent calls and waits
// for every item it dispatched. Results and errors are index-aligned with items:
// a slot that never ran keeps its zero value and a nil error, so a caller that
// stops dispatching has to decide itself what a never-attempted slot means.
// Both slices are non-nil even for no items, so a caller can serialize an empty
// batch as [] rather than null.
//
// Which error the caller reports is left to the caller: the per-item slice
// carries all of them, so a batch that keeps partial results and one that drops
// everything on failure read the same way.
func Map[T, R any](ctx context.Context, logger *slog.Logger, label string, items []T, policy Policy, fn func(context.Context, int, T) (R, error)) ([]R, []error) {
	results := make([]R, len(items))
	errs := make([]error, len(items))
	if len(items) == 0 {
		return results, errs
	}

	q := newQueue(items)
	stopOnCancel := policy.Mode != Continue
	var wg sync.WaitGroup
	for range workerCount(policy.Workers, len(items)) {
		wg.Go(func() {
			for {
				index, item, ok := q.claim(ctx, stopOnCancel)
				if !ok {
					return
				}
				results[index], errs[index] = callItem(ctx, logger, label, index, item, fn)
				if errs[index] != nil && policy.Mode == StopOnFailure {
					q.stop()
				}
			}
		})
	}
	wg.Wait()
	return results, errs
}

// Abandon runs fn over items with the same pool and ends the call at the first
// failure: no further item starts, the call returns that error immediately, and
// the items already running are left to finish on a context detached from the
// caller's — an operation already handed to a peer cannot be unsent, so its
// outcome is recorded and then dropped.
//
// What bounds those leftovers, in this order: the caller's deadline (the detach
// keeps it); the caller's own cancellation, propagated until the outcome is
// decided — once it is a failure the hook is disarmed, because that cancellation
// fires the moment the response is written, which is exactly when a sibling must
// be left alone; and then each callee's own phase timeouts. The settlement
// goroutine outlives the call by at most that long, and a caller whose context
// has neither a deadline nor an owner (context.Background) gets no bound from
// this function at all.
//
// A worker can still hold an element of items after the call has returned, so
// the caller hands over ownership of the batch: a value copy is not enough when
// an item holds slices or pointers.
//
// Results are returned only when every item succeeded; on a failure the caller
// gets no partial results, matching a fail-fast batch.
func Abandon[T, R any](ctx context.Context, logger *slog.Logger, label string, items []T, workers int, fn func(context.Context, int, T) (R, error)) ([]R, error) {
	results := make([]R, len(items))
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return results, nil
	}

	// WithoutCancel keeps the fail-fast response from aborting a sibling; the
	// deadline, or the parent's cancellation reinstated below, still bounds it.
	workCtx := context.WithoutCancel(ctx)
	cancel := func() {}
	if deadline, ok := ctx.Deadline(); ok {
		workCtx, cancel = context.WithDeadline(workCtx, deadline)
	} else {
		workCtx, cancel = context.WithCancel(workCtx)
	}
	stopParent := context.AfterFunc(ctx, cancel)

	q := newQueue(items)
	var (
		mu       sync.Mutex
		firstErr error
		once     sync.Once
		wg       sync.WaitGroup
		settled  = make(chan struct{})
		failed   = make(chan struct{})
	)
	fail := func(err error) {
		once.Do(func() {
			mu.Lock()
			firstErr = err
			mu.Unlock()
			q.stop()
			// The outcome is decided: the in-flight items are now bounded by the
			// deadline alone, not by a response that has already been written.
			stopParent()
			close(failed)
		})
	}
	for range workerCount(workers, len(items)) {
		wg.Go(func() {
			for {
				index, item, ok := q.claim(workCtx, true)
				if !ok {
					return
				}
				value, err := callItem(workCtx, logger, label, index, item, fn)
				if err != nil {
					fail(err)
					return
				}
				results[index] = value
			}
		})
	}
	// Plain go, not wg.Go: a task that waits for its own group would deadlock.
	go func() {
		wg.Wait()
		stopParent()
		cancel()
		close(settled)
	}()

	select {
	case <-failed:
		return nil, firstErr
	case <-settled:
	}
	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		// Every item settled, but the request is gone: a cancelled batch never
		// reports results the caller cannot receive.
		return nil, err
	}
	return results, nil
}

// callItem is the one place a fan-out touches user work: the worker goroutine is
// outside whatever panic boundary wraps the caller, so a panicking item fails
// that item instead of terminating the process.
func callItem[T, R any](ctx context.Context, logger *slog.Logger, label string, index int, item T, fn func(context.Context, int, T) (R, error)) (R, error) {
	return safecall.Do(logger, label, func() (R, error) {
		return fn(ctx, index, item)
	})
}

// workerCount clamps the configured limit to the work available.
func workerCount(limit, total int) int {
	if limit < 1 {
		limit = 1
	}
	if limit > total {
		limit = total
	}
	return limit
}

// queue hands out the items one at a time. One lock instead of a job channel: a
// claim is a constant number of operations, and the same lock carries the stop
// flag, so a failure is visible to the very next claim on any worker. The
// element is read inside that same section, so a worker parked on a claim when
// the caller is answered never touches a slice the caller may have released.
type queue[T any] struct {
	mu      sync.Mutex
	items   []T
	next    int
	stopped bool
}

func newQueue[T any](items []T) *queue[T] {
	return &queue[T]{items: items}
}

// claim returns the next item under the lock, or false when the work is done,
// stopped, or (for a mode that stops on cancellation) cancelled.
func (q *queue[T]) claim(ctx context.Context, stopOnCancel bool) (int, T, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var zero T
	if q.stopped || q.next >= len(q.items) || (stopOnCancel && ctx.Err() != nil) {
		return 0, zero, false
	}
	index := q.next
	q.next++
	return index, q.items[index], true
}

func (q *queue[T]) stop() {
	q.mu.Lock()
	q.stopped = true
	q.mu.Unlock()
}
