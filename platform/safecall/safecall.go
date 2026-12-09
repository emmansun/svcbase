// Package safecall contains the two panic boundaries the runtime owns: Do for a
// call made on the current goroutine, and Await for a read that cannot honour
// context cancellation.
//
// Fan-out workers and long-lived loops run on goroutines of their own. An HTTP
// recover middleware only covers the handler goroutine and net/http only
// recovers the connection goroutine, so an unrecovered panic on a worker
// terminates the whole process instead of failing one unit of work.
//
// The contract is about what a caller does *after* a recovered panic: a
// recovered call reports ErrPanic, which means "the outcome is unknown", never
// "the call failed and can be tried again". A retry of an unknown outcome is a
// duplicate write or a duplicate publish, so callers must not retry; they
// settle, stop the flow, or leave the broker outcome unacknowledged according to
// their own rules.
package safecall

import (
	"context"
	"errors"
	"log/slog"
	"runtime/debug"
)

// ErrPanic is the fixed, secret-free result of a recovered panic. It names no
// value, no identifier and no credential: the panic value and stack go to the
// structured log, where the shared contract puts them, and never into an error
// that could reach a probe body or a caller's message.
var ErrPanic = errors.New("safecall: the call panicked; its outcome is unknown")

// maxLabelLength bounds the worker label a log line carries. The label is meant
// to be a constant that names the worker ("event-listener", "plan-refresh"), not
// a message identifier, so a longer value is truncated rather than trusted.
const maxLabelLength = 64

// Do runs fn on the calling goroutine and converts a panic into ErrPanic. It
// does not start a goroutine and does not change call ordering, so it is the
// boundary for background workers that have no outer recovery.
//
// The panic value and stack are logged under worker (a bounded label naming the
// call site); a nil logger reports through slog.Default so a panic is never
// silent. The zero result is returned together with ErrPanic: a caller that
// ignores the error sees an empty value rather than a half-filled one.
func Do[T any](logger *slog.Logger, worker string, fn func() (T, error)) (result T, err error) {
	defer func() {
		recovered := recover()
		if recovered == nil {
			return
		}
		var zero T
		result, err = zero, ErrPanic
		logPanic(logger, worker, recovered)
	}()
	return fn()
}

// Await runs fn on its own goroutine and stops waiting when ctx ends. It exists
// for remote or read operations whose API cannot honour a context: the wait is
// bounded, but the goroutine is not stopped, which is exactly why it must never
// wrap event processing, persistence, publishing, settlement or any other unit
// of work with an effect. Prefer a context-aware API wherever one exists.
//
// A call that has not started when ctx dies never starts. A call that finished
// before the deadline returns its value and error; a call still running at the
// deadline returns the context error and its eventual result is discarded. The
// panic containment of Do applies, because the goroutine is the same kind of
// unowned work.
func Await[T any](ctx context.Context, logger *slog.Logger, worker string, fn func() (T, error)) (T, error) {
	done := make(chan outcome[T], 1)
	go func() {
		if err := ctx.Err(); err != nil {
			done <- outcome[T]{err: err}
			return
		}
		value, err := Do(logger, worker, fn)
		done <- outcome[T]{value: value, err: err}
	}()

	select {
	case finished := <-done:
		return finished.value, finished.err
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	}
}

type outcome[T any] struct {
	value T
	err   error
}

// logPanic writes the one record the shared contract allows to carry the panic
// value and stack. A nil logger falls back to slog.Default: the caller may
// choose where the record goes, but not to lose it.
func logPanic(logger *slog.Logger, worker string, recovered any) {
	if logger == nil {
		logger = slog.Default()
	}
	logger.Error("recovered panic on a background worker",
		slog.String("worker", boundedLabel(worker)),
		slog.Any("panic", recovered),
		slog.String("stack", string(debug.Stack())),
		slog.String("outcome", "unknown"),
	)
}

// boundedLabel truncates a label that is longer than a worker name should be.
func boundedLabel(label string) string {
	if len(label) <= maxLabelLength {
		return label
	}
	return label[:maxLabelLength]
}
