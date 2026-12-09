package safecall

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

func testLogger(buf *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(buf, nil))
}

func TestDoPassesResultThrough(t *testing.T) {
	var buf bytes.Buffer
	got, err := Do(testLogger(&buf), "test", func() (int, error) { return 42, nil })
	if err != nil || got != 42 {
		t.Fatalf("Do = (%d, %v), want (42, nil)", got, err)
	}
	if buf.Len() != 0 {
		t.Fatalf("a successful call must not log: %s", buf.String())
	}
}

func TestDoPassesErrorThrough(t *testing.T) {
	sentinel := errors.New("provider failed")
	if _, err := Do(testLogger(&bytes.Buffer{}), "test", func() (int, error) { return 0, sentinel }); !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want the worker error unchanged", err)
	}
}

// A call that succeeds partially reports both; Do does not second-guess a call
// that did not panic.
func TestDoPassesResultAndErrorThrough(t *testing.T) {
	refused := errors.New("partially refused")
	value, err := Do(nil, "unit", func() (int, error) { return 42, refused })
	if !errors.Is(err, refused) || value != 42 {
		t.Fatalf("Do = %d/%v, want 42/the call's own error", value, err)
	}
}

func TestDoConvertsPanicToError(t *testing.T) {
	var buf bytes.Buffer
	got, err := Do(testLogger(&buf), "reload loop", func() (string, error) {
		panic("snapshot is nil")
	})
	if !errors.Is(err, ErrPanic) {
		t.Fatalf("err = %v, want ErrPanic", err)
	}
	if got != "" {
		t.Fatalf("result = %q, want the zero value", got)
	}
	logs := buf.String()
	for _, want := range []string{"recovered panic on a background worker", "reload loop", "snapshot is nil", `"stack"`, "unknown"} {
		if !strings.Contains(logs, want) {
			t.Fatalf("log missing %q: %s", want, logs)
		}
	}
}

// The error text may be rendered into a response envelope or a probe body, so
// the panic value only ever reaches the log.
func TestErrPanicHidesThePanicValue(t *testing.T) {
	_, err := Do(testLogger(&bytes.Buffer{}), "test", func() (int, error) {
		panic("token=super-secret")
	})
	if err == nil || strings.Contains(err.Error(), "super-secret") {
		t.Fatalf("error message leaked the panic value: %v", err)
	}
}

// A nil logger must not swallow the report.
func TestDoNilLoggerFallsBackToDefault(t *testing.T) {
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	if _, err := Do(nil, "test", func() (int, error) { panic("default logger boom") }); !errors.Is(err, ErrPanic) {
		t.Fatalf("err = %v, want ErrPanic", err)
	}
	if !strings.Contains(buf.String(), "default logger boom") {
		t.Fatalf("panic not reported through slog.Default: %s", buf.String())
	}
}

func TestBoundedLabelTruncates(t *testing.T) {
	label := strings.Repeat("x", maxLabelLength+10)
	if got := boundedLabel(label); len(got) != maxLabelLength {
		t.Fatalf("label length = %d, want %d", len(got), maxLabelLength)
	}
	if got := boundedLabel("event-listener"); got != "event-listener" {
		t.Fatalf("a short label must be unchanged, got %q", got)
	}
}

// A long worker label is bounded in the record, so a label that accidentally
// carries a message cannot grow the log line without limit.
func TestDoBoundsTheWorkerLabel(t *testing.T) {
	var buf bytes.Buffer
	long := strings.Repeat("y", maxLabelLength+10)
	_, _ = Do(testLogger(&buf), long, func() (int, error) { panic("boom") })
	if strings.Contains(buf.String(), long) {
		t.Fatalf("the record must carry the bounded label, got %s", buf.String())
	}
}

func TestAwaitPassesResultThrough(t *testing.T) {
	got, err := Await(context.Background(), nil, "test", func() (int, error) { return 42, nil })
	if err != nil || got != 42 {
		t.Fatalf("Await = (%d, %v), want (42, nil)", got, err)
	}
}

// The call is abandoned at the deadline: the caller is released, the goroutine
// is not.
func TestAwaitReturnsAtTheDeadline(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	got, err := Await(ctx, nil, "test", func() (int, error) {
		<-release
		return 7, nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want the deadline", err)
	}
	if got != 0 {
		t.Fatalf("result = %d, want the zero value", got)
	}
}

// A call that has not started when the context dies never starts.
func TestAwaitDoesNotStartAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var ran atomic.Bool
	if _, err := Await(ctx, nil, "test", func() (int, error) {
		ran.Store(true)
		return 1, nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	time.Sleep(20 * time.Millisecond)
	if ran.Load() {
		t.Fatal("the abandoned call was started after cancellation")
	}
}

func TestAwaitConvertsPanicToError(t *testing.T) {
	var buf bytes.Buffer
	if _, err := Await(context.Background(), testLogger(&buf), "provider call", func() (int, error) {
		panic("sdk is nil")
	}); !errors.Is(err, ErrPanic) {
		t.Fatalf("err = %v, want ErrPanic", err)
	}
	if !strings.Contains(buf.String(), "provider call") {
		t.Fatalf("panic not reported with the worker label: %s", buf.String())
	}
}
