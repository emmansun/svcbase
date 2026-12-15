package cmsconfig

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/emmansun/svcbase/platform/safecall"
)

// errNilLoader is returned when a resolver is built without a loader.
var errNilLoader = errors.New("no loader configured")

// Loader produces one snapshot per reload cycle. The generation is supplied by
// the resolver, so a snapshot always carries the number the resolver gave it.
type Loader interface {
	Load(ctx context.Context, generation uint64) (*Snapshot, error)
}

// ReloadPolicy is the optional Loader interface that says whether a reload can
// observe anything new. A loader that does not implement it is reloaded, which
// keeps the behaviour of any Loader written before this check.
type ReloadPolicy interface {
	// Reloadable reports whether a later load could produce a different
	// snapshot. False means the loop would only re-read the same inputs.
	Reloadable() bool
}

// Resolver owns the current snapshot. Readers take the pointer once and keep it
// for the whole request, so a swap can never show them half of one document and
// half of another.
type Resolver struct {
	loader   Loader
	interval time.Duration

	current atomic.Pointer[Snapshot]

	reloading atomic.Bool
	mu        sync.Mutex
	lastErr   error
	reloads   uint64
	failures  uint64
}

// NewResolver builds a resolver around loader. A non-positive interval falls back
// to the default, so a zero value cannot turn reload into a hot loop.
func NewResolver(loader Loader, interval time.Duration) (*Resolver, error) {
	if loader == nil {
		return nil, fail(KindDocument, "resolver", "", errNilLoader)
	}
	if interval <= 0 {
		interval = DefaultUpdateInterval
	}
	return &Resolver{loader: loader, interval: interval}, nil
}

// Interval reports the reload cadence.
func (r *Resolver) Interval() time.Duration { return r.interval }

// Load performs the first load. Its failure is a startup failure: there is no
// previous snapshot to keep serving.
func (r *Resolver) Load(ctx context.Context) error {
	snapshot, err := r.loader.Load(ctx, 1)
	if err != nil {
		r.record(err)
		return err
	}
	r.current.Store(snapshot)
	r.record(nil)
	return nil
}

// Start loads once and then reloads on the interval until ctx ends. The first
// load error is returned, so a caller can decide to abort startup; later errors
// keep the previous snapshot and surface through Health.
func (r *Resolver) Start(ctx context.Context) error {
	if err := r.Load(ctx); err != nil {
		return err
	}
	if !r.reloadable() {
		return nil
	}
	go r.loop(ctx)
	return nil
}

// Run continues the reload loop after a first load that already succeeded. It is
// separate from Start so the composition root can validate the first snapshot
// and abort startup on a bad one before reloads are accepted. A loader that
// reports itself non-reloadable gets no loop, exactly as Start gives it none.
func (r *Resolver) Run(ctx context.Context) {
	if !r.reloadable() {
		return
	}
	go r.loop(ctx)
}

func (r *Resolver) reloadable() bool {
	policy, ok := r.loader.(ReloadPolicy)
	return !ok || policy.Reloadable()
}

func (r *Resolver) loop(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// A reload that overruns the interval skips the tick instead of
			// stacking: the agent does the same ("Active config reload is in
			// progress, wait until next interval").
			//
			// The reload parses a document the agent fetched, so it runs guarded:
			// this goroutine is covered by no other recovery, and a panic here
			// would end the process instead of leaving a stale snapshot behind.
			// A panic counts as a failed reload, so readiness reports the stale
			// configuration the same way it reports a rejected one.
			if _, err := safecall.Do(nil, "cmsconfig reload", func() (struct{}, error) {
				return struct{}{}, r.Reload(ctx)
			}); errors.Is(err, safecall.ErrPanic) {
				r.record(err)
			}
		}
	}
}

// Reload refreshes the snapshot when the server reports a new version. The
// previous snapshot is kept on any failure, because falling back to an empty view
// would silently fail every request.
func (r *Resolver) Reload(ctx context.Context) error {
	if !r.reloading.CompareAndSwap(false, true) {
		return nil
	}
	defer r.reloading.Store(false)

	current := r.current.Load()
	generation := uint64(1)
	if current != nil {
		generation = current.Generation() + 1
	}

	next, err := r.loader.Load(ctx, generation)
	if err != nil {
		r.record(err)
		return err
	}
	if current != nil && next.Version() == current.Version() {
		// Unchanged version: the view is already correct, so the swap (and the
		// generation bump readers would observe) is skipped.
		r.record(nil)
		return nil
	}
	r.current.Store(next)
	r.record(nil)
	return nil
}

func (r *Resolver) record(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reloads++
	if err != nil {
		r.failures++
		r.lastErr = err
		return
	}
	r.lastErr = nil
}

// Snapshot returns the current snapshot. The pointer is stable for the caller:
// a later reload replaces it, it never mutates it.
func (r *Resolver) Snapshot() *Snapshot { return r.current.Load() }

// Value implements a consumer's Source against the current
// snapshot. A resolver that has not loaded yet holds nothing.
func (r *Resolver) Value(key string) (string, bool) {
	return r.Snapshot().Value(key)
}

// FirstNonEmpty reads the fallback chain against the current snapshot.
func (r *Resolver) FirstNonEmpty(keys ...string) (string, bool) {
	return r.Snapshot().FirstNonEmpty(keys...)
}

// Keys lists the materialised keys of the current snapshot. It is what lets
// a consumer read the nested host map of a database instance
// descriptor through a flat Source: the descriptor nests `hosts` as an object, so
// the keys arrive one per host and can only be found by prefix.
func (r *Resolver) Keys() []string { return r.Snapshot().Keys() }

// Instances lists the configuration instances of the current snapshot.
func (r *Resolver) Instances() []string { return r.Snapshot().Instances() }

// Instance reads one instance's credentials, keyed by attribute name, from the
// current snapshot.
func (r *Resolver) Instance(name string) Values { return r.Snapshot().Instance(name) }

// Health reports the last reload outcome: nil while the snapshot is current, and
// the (already redacted) cause while it is stale. Readiness consults it, so a
// stale configuration is visible to the platform instead of only to the log.
func (r *Resolver) Health() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastErr
}

// Stats reports how many reloads ran and how many failed, for the diagnostics
// dump. Neither number is a value.
func (r *Resolver) Stats() (reloads, failures uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reloads, r.failures
}
