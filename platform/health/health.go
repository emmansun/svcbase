// Package health provides the dependency-health composition port: bounded,
// cached checks used by readiness and by a legacy deep-health surface. Liveness
// is deliberately NOT composed here - it reflects process responsiveness only
// and must never fail because an external dependency is unavailable, which is
// what keeps a dependency outage from becoming a restart loop.
//
// The package holds no HTTP surface: a service renders its own probes over this
// vocabulary, which is why /api/ping bodies, path prefixes and response shapes
// stay with the service that froze them.
package health

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/emmansun/svcbase/platform/safecall"
)

// Status is the dependency-check vocabulary.
type Status string

const (
	StatusPass Status = "pass"
	StatusWarn Status = "warn"
	StatusFail Status = "fail"
)

// Result is one dependency-check outcome. Output carries reviewed
// runtime-specific diagnostic fields; it must never contain secrets.
// ComponentType mirrors the legacy CheckResult componentType (datastore for
// MongoDB, component otherwise); empty defaults to component in deep health.
type Result struct {
	Status        Status         `json:"status"`
	ComponentType string         `json:"componentType,omitempty"`
	Output        map[string]any `json:"output,omitempty"`
	CheckedAt     time.Time      `json:"checkedAt"`
	// Elapsed is the measured check duration, mapped to the legacy deep-health
	// observedValue (ms). It is not part of the port snapshot serialization.
	Elapsed time.Duration `json:"-"`
}

// Checker is the dependency-health port. Implementations are owned by the
// adapters that hold the client; each Check must honor the supplied context
// deadline.
type Checker interface {
	Name() string
	Check(ctx context.Context) Result
}

// CheckerFunc adapts a function to the Checker port.
type CheckerFunc struct {
	CheckerName string
	Fn          func(ctx context.Context) Result
}

// Name implements Checker.
func (c CheckerFunc) Name() string { return c.CheckerName }

// Check implements Checker.
func (c CheckerFunc) Check(ctx context.Context) Result { return c.Fn(ctx) }

// ConfigChecker turns a configuration-staleness signal into a check. The
// resolver stays unknown here: it passes its own Health function, so a reload
// that failed shows up as a failing dependency instead of a service that quietly
// serves a snapshot from another hour.
//
// The check reports staleness only. It never empties the view: the caller keeps
// serving the snapshot it has, which is why a stale configuration degrades
// readiness rather than every request.
func ConfigChecker(name string, stale func() error) CheckerFunc {
	return CheckerFunc{
		CheckerName: name,
		Fn: func(context.Context) Result {
			if stale == nil {
				return Result{Status: StatusPass}
			}
			if err := stale(); err != nil {
				// The cause is the resolver's own message, which names keys and
				// endpoints and never carries a value.
				return Result{Status: StatusFail, Output: map[string]any{"error": err.Error()}}
			}
			return Result{Status: StatusPass}
		},
	}
}

// Composer runs the registered checks under a per-check timeout and caches each
// result for a TTL, so a probe never synchronously fans out to every backend on
// every request. Critical marks the dependencies whose failure withdraws
// readiness; a failing non-critical check degrades diagnostics only.
type Composer struct {
	checkTimeout time.Duration
	cacheTTL     time.Duration

	mu     sync.Mutex
	checks []registration
	cache  map[string]cachedResult
}

type registration struct {
	checker  Checker
	critical bool
}

type cachedResult struct {
	result  Result
	expires time.Time
}

// NewComposer builds a composer with a bounded check timeout and cache TTL.
func NewComposer(checkTimeout, cacheTTL time.Duration) *Composer {
	return &Composer{
		checkTimeout: checkTimeout,
		cacheTTL:     cacheTTL,
		cache:        map[string]cachedResult{},
	}
}

// Register adds a check. Nothing is registered until a backend is configured, so
// a deployment without storage is ready rather than permanently degraded.
func (c *Composer) Register(checker Checker, critical bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.checks = append(c.checks, registration{checker: checker, critical: critical})
}

// Snapshot returns the cached-or-fresh result of every registered check. A check
// that overruns its timeout or panics is recorded as failed for that dependency
// and never holds the probe past its bound.
func (c *Composer) Snapshot(ctx context.Context) map[string]Result {
	c.mu.Lock()
	checks := append([]registration{}, c.checks...)
	c.mu.Unlock()

	out := make(map[string]Result, len(checks))
	var wg sync.WaitGroup
	var outMu sync.Mutex
	for _, reg := range checks {
		name := reg.checker.Name()
		if cached, ok := c.cached(name); ok {
			out[name] = cached
			continue
		}
		wg.Add(1)
		go func(reg registration, name string) {
			defer wg.Done()
			result := c.runBounded(ctx, reg.checker)
			c.mu.Lock()
			c.cache[name] = cachedResult{result: result, expires: time.Now().Add(c.cacheTTL)}
			c.mu.Unlock()
			outMu.Lock()
			out[name] = result
			outMu.Unlock()
		}(reg, name)
	}
	wg.Wait()
	return out
}

// cached returns a result that is still inside its TTL.
func (c *Composer) cached(name string) (Result, bool) {
	// A zero TTL means no caching. Comparing timestamps alone would let a
	// cached result live for one clock tick, which is long enough to answer a
	// probe with the outcome of the previous one.
	if c.cacheTTL <= 0 {
		return Result{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.cache[name]
	if !ok || time.Now().After(entry.expires) {
		return Result{}, false
	}
	return entry.result, true
}

// Failing names the critical dependencies that are not passing, in registration
// order so a probe body is stable between requests.
func (c *Composer) Failing(ctx context.Context) []string {
	c.mu.Lock()
	checks := append([]registration{}, c.checks...)
	c.mu.Unlock()

	snapshot := c.Snapshot(ctx)
	var failing []string
	for _, reg := range checks {
		if !reg.critical {
			continue
		}
		if result, ok := snapshot[reg.checker.Name()]; !ok || result.Status == StatusFail {
			failing = append(failing, reg.checker.Name())
		}
	}
	return failing
}

// CriticalReady reports whether every critical dependency is passing. With no
// critical checks registered the service is ready by default: a surface with no
// required external capability has nothing to wait for.
func (c *Composer) CriticalReady(ctx context.Context) bool {
	return len(c.Failing(ctx)) == 0
}

// Aggregate reduces check results to the worst status (fail > warn > pass).
func Aggregate(results map[string]Result) Status {
	overall := StatusPass
	for _, result := range results {
		switch result.Status {
		case StatusFail:
			return StatusFail
		case StatusWarn:
			overall = StatusWarn
		}
	}
	return overall
}

// runBounded runs one check on a goroutine of its own: a Check that ignores its
// context still cannot hold the probe past the bound, and a panicking check
// fails that dependency instead of the process.
func (c *Composer) runBounded(parent context.Context, checker Checker) Result {
	ctx, cancel := context.WithTimeout(parent, c.checkTimeout)
	defer cancel()

	start := time.Now()
	result, err := safecall.Await(ctx, nil, "health check", func() (Result, error) {
		return checker.Check(ctx), nil
	})
	if err != nil {
		return Result{
			Status:    StatusFail,
			Output:    map[string]any{"error": checkFailure(err)},
			CheckedAt: time.Now().UTC(),
			Elapsed:   time.Since(start),
		}
	}
	if result.CheckedAt.IsZero() {
		result.CheckedAt = time.Now().UTC()
	}
	result.Elapsed = time.Since(start)
	return result
}

// checkFailure keeps the legacy output text for a check the composer gave up on,
// and names a panic without carrying its value into the probe body.
func checkFailure(err error) string {
	if errors.Is(err, safecall.ErrPanic) {
		return "dependency check panicked"
	}
	return "dependency check timed out"
}
