// Package lifecycle owns the process state the probes report and the ordered,
// bounded shutdown the termination path runs. It deliberately knows nothing
// about dependencies: liveness is "this process is running", readiness is
// "startup finished and shutdown has not begun".
//
// Two values carry the two halves. Manager is the probe state plus the bounded
// drain sequence a runtime that owns its own HTTP server runs; Steps is the
// ordered list of resources a composition root closes, in reverse registration
// order. A runtime uses whichever it needs - a probe-only host uses Manager
// alone, a host that composes adapters registers them in Steps and lets its own
// termination path decide the exit status.
package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// NotifySignals returns a context cancelled by SIGINT or SIGTERM, which is how
// the platform asks a replica to stop and how a developer stops a local run.
// Both take the same path; the caller's stop function must be called to release
// the signal handler.
func NotifySignals(parent context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
}

// The reasons a probe body can carry. They are state descriptions: nothing
// configured, redacted or derived from a dependency ever reaches them, because
// the probe body is read by the platform and by anyone who can reach the port.
const (
	reasonNotStarted = "startup has not completed"
	reasonStarting   = "startup is still in progress"
	reasonReady      = "ready"
	reasonDraining   = "shutdown has begun"
)

// Manager is the probe state plus the bounded shutdown sequence. It is safe for
// concurrent use: the probes read it while the runtime writes it.
type Manager struct {
	drainTimeout time.Duration
	gracePeriod  time.Duration

	mu        sync.RWMutex
	started   bool
	ready     bool
	withdrawn bool
	reason    string
	hooks     []hook

	draining atomic.Bool

	done     chan struct{}
	doneOnce sync.Once
}

// hook is one registered resource close, kept in registration order.
type hook struct {
	name string
	fn   func(context.Context) error
}

// NewManager builds a manager. drainTimeout must be shorter than gracePeriod,
// which configuration validates: the drain budget bounds in-flight work
// completion, the grace period bounds the whole sequence including hooks.
func NewManager(drainTimeout, gracePeriod time.Duration) *Manager {
	return &Manager{
		drainTimeout: drainTimeout,
		gracePeriod:  gracePeriod,
		reason:       reasonNotStarted,
		done:         make(chan struct{}),
	}
}

// MarkStarted records that the startup work which must precede traffic is done
// and the listener is bound. Readiness is not claimed: the runtime calls MarkReady
// once the graph actually consumes, and the startup probe reports the difference.
func (m *Manager) MarkStarted() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.started = true
	if !m.withdrawn {
		m.reason = reasonStarting
	}
}

// MarkReady signals that initialization completed and the service accepts work.
// It is a no-op for readiness after the withdrawal, which is permanent: a
// process that has begun terminating must not report ready again, even if the
// platform keeps probing it.
func (m *Manager) MarkReady() {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Initialization is a fact whether or not readiness may still be claimed.
	m.started = true
	if m.withdrawn {
		return
	}
	m.ready = true
	m.reason = reasonReady
}

// WithdrawReady makes readiness false and is permanent. The reason is a state
// description the readiness probe publishes, so it names what stopped rather
// than carrying a dependency's error text.
func (m *Manager) WithdrawReady(reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.withdrawn = true
	m.ready = false
	m.reason = reason
}

// Started reports whether initialization completed. Unlike Ready it stays true
// during draining, so a startup probe reflects initialization only.
func (m *Manager) Started() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.started
}

// Ready reports whether the replica accepts work. It turns false the moment
// draining begins, before admission stops, so the load balancer withdraws the
// replica ahead of connection closure.
func (m *Manager) Ready() bool {
	ready, _ := m.Status()
	return ready
}

// Status reports readiness and the reason, which is a state description and
// never carries a configured value. A ready process reports reasonReady, so a
// caller that logs it sees the state rather than an empty string.
func (m *Manager) Status() (bool, string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.ready && !m.draining.Load(), m.reason
}

// Draining reports whether termination has begun.
func (m *Manager) Draining() bool { return m.draining.Load() }

// Done is closed when the shutdown sequence finishes.
func (m *Manager) Done() <-chan struct{} { return m.done }

// RegisterHook adds a resource shutdown step. Hooks run in registration order
// after admission stops, each under the remaining grace budget.
func (m *Manager) RegisterHook(name string, fn func(context.Context) error) {
	if fn == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hooks = append(m.hooks, hook{name: name, fn: fn})
}

// Drain executes the bounded shutdown sequence:
//
//  1. withdraw readiness and stop admission through stopAdmission (typically
//     http.Server.Shutdown), letting in-flight work finish within drainTimeout;
//  2. run the registered hooks under the remaining grace budget;
//  3. close Done.
//
// A drain that exceeds the deadline returns the deadline error so the caller can
// force-close lingering connections; hooks still run best-effort inside the
// grace period. Drain is idempotent: a second call waits for the same sequence
// and reports no error of its own, which is what a second signal is.
func (m *Manager) Drain(ctx context.Context, stopAdmission func(context.Context) error) error {
	if !m.draining.CompareAndSwap(false, true) {
		<-m.done
		return nil
	}
	m.withdrawReadiness()
	defer m.doneOnce.Do(func() { close(m.done) })

	sequenceCtx, cancel := context.WithTimeout(ctx, m.gracePeriod)
	defer cancel()

	var errs []error
	drainCtx, drainCancel := context.WithTimeout(sequenceCtx, m.drainTimeout)
	if stopAdmission != nil {
		if err := stopAdmission(drainCtx); err != nil && !errors.Is(err, context.Canceled) {
			errs = append(errs, fmt.Errorf("drain admission: %w", err))
		}
	}
	drainCancel()

	m.mu.Lock()
	hooks := append([]hook{}, m.hooks...)
	m.mu.Unlock()
	for _, h := range hooks {
		if err := h.fn(sequenceCtx); err != nil {
			errs = append(errs, closeFailure("shutdown "+h.name, sequenceCtx, err))
		}
	}
	return errors.Join(errs...)
}

// withdrawReadiness is what a drain publishes: a host that withdrew readiness
// itself keeps its own reason, and one that did not reports the drain.
func (m *Manager) withdrawReadiness() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.withdrawn {
		m.reason = reasonDraining
	}
	m.withdrawn = true
	m.ready = false
}

// Step is one resource the termination path closes.
type Step struct {
	Name string
	// Close releases the resource. It receives a context bounded by the
	// caller's deadline, so a stuck close cannot extend shutdown.
	Close func(ctx context.Context) error
}

// Steps is an ordered list of resources to close, in reverse registration
// order, so a resource is closed after everything registered on top of it.
// A composition root registers while its goroutines are already running, so the
// list is safe for concurrent use.
type Steps struct {
	mu    sync.Mutex
	steps []Step
}

// Add registers a step. A registration the caller could not fill in is not a
// step: counting it would make a startup diagnostic promise a release that never
// happens.
func (s *Steps) Add(name string, close func(ctx context.Context) error) {
	if close == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.steps = append(s.steps, Step{Name: name, Close: close})
}

// Len reports how many resources are registered, for a startup diagnostic.
func (s *Steps) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.steps)
}

// List returns the registered steps in registration order, so a composition root
// that opened them here can hand them to the process's own shutdown instead of
// registering each one twice. The copy is the caller's: appending to it must not
// change what this value will close.
func (s *Steps) List() []Step {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Step(nil), s.steps...)
}

// Run closes every step. It does not stop at the first failure: one failing close
// must not leave the others open, and the joined error still names every step
// that failed.
func (s *Steps) Run(ctx context.Context) error {
	s.mu.Lock()
	steps := append([]Step(nil), s.steps...)
	s.mu.Unlock()

	var errs []error
	for i := len(steps) - 1; i >= 0; i-- {
		step := steps[i]
		if err := step.Close(ctx); err != nil {
			errs = append(errs, closeFailure(step.Name, ctx, err))
		}
	}
	return errors.Join(errs...)
}

// closeFailure names a step's failure and says when the budget, rather than the
// resource, ended the attempt. Hooks share one budget on purpose (see Drain), so
// every step after the first to exhaust it receives an already-cancelled
// context; reporting that as the step's own failure would send a reader looking
// for a defect in a resource that was never reached on its own terms.
func closeFailure(name string, ctx context.Context, err error) error {
	if budget := ctx.Err(); budget != nil && errors.Is(err, budget) {
		return fmt.Errorf("%s: the budget ran out before it finished closing: %w", name, err)
	}
	return fmt.Errorf("%s: %w", name, err)
}
