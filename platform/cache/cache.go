// Package cache is a bounded in-process cache: capacity and TTL eviction,
// coalesced fetch-through loads, generation-guarded invalidation and
// lease-based ownership of resources that have to be closed. A registry names
// the caches an operator surface may list and clear, and an invalidation can be
// propagated to local subscribers. Metric labels are restricted to registered
// cache names and fixed event values — never keys, identifiers or identity
// material.
package cache

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"
)

// Closer is the resource-value contract: a value that owns a handle and has
// to be closed. Resource values MUST be acquired through Acquire so eviction
// can wait for active ownership; ownership is an explicit lease rather than a
// touch-age guess at whether the value is still in use.
type Closer interface {
	Close() error
}

// ErrInvalidated is returned by Acquire when an invalidation landed while
// the load was in flight: a resource handle must never be handed out from a
// stale generation. Callers retry; plain-data Fetch serves the loaded value
// once instead.
var ErrInvalidated = errors.New("cache: load invalidated before acquisition")

// ErrClosed is returned once the cache is closed (bounded shutdown).
var ErrClosed = errors.New("cache: closed")

// ErrLoadCapacity is returned when every bounded in-flight load slot is in
// use by a different key. Same-key callers still join the existing load.
var ErrLoadCapacity = errors.New("cache: in-flight load capacity reached")

// entry is one cached slot. refs counts active leases; retired marks an
// evicted entry kept alive until its last lease releases; closed pins
// exactly-once Close.
type entry struct {
	value   any
	touch   time.Time
	expire  time.Time // zero: no expiry
	refs    int
	retired bool
	closed  bool
	elem    *list.Element // insertion-order position (nil once removed)
}

// load is one coalesced fetch. Waiters share the leader's result; installed
// records the slot the leader populated so Acquire can take a reference
// under the same mutex that installed it.
type load struct {
	done      chan struct{}
	value     any
	err       error
	installed *entry
}

// Cache is the bounded fetch-through cache. The zero value is not usable;
// construct with New. All state is mutex-guarded; there are no background
// goroutines — TTL is checked on access and under capacity pressure, and a
// resource is closed when its last lease is released.
type Cache struct {
	name    string
	maxSize int
	ttl     time.Duration
	metrics *Metrics
	now     func() time.Time // test clock; nil means time.Now

	mu         sync.Mutex
	generation uint64
	entries    map[string]*entry
	order      *list.List // insertion order of live keys
	loads      map[string]*load
	closed     bool
}

// New builds a cache. maxSize must be positive; zero or less is replaced by
// the default capacity. A ttl of zero or less means no default expiry.
// metrics may be nil (no-op).
func New(name string, maxSize int, ttl time.Duration, metrics *Metrics) *Cache {
	if maxSize <= 0 {
		maxSize = 100 // default capacity
	}
	return &Cache{
		name:    name,
		maxSize: maxSize,
		ttl:     ttl,
		metrics: metrics,
		entries: map[string]*entry{},
		order:   list.New(),
		loads:   map[string]*load{},
	}
}

// Name returns the registered cache name (bounded metric label).
func (c *Cache) Name() string { return c.name }

func (c *Cache) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

// isTruthy reports whether a loaded value is worth caching: nil, false, an
// empty string and zero numbers are not, and everything else is — an empty
// slice, map or struct included.
func isTruthy(v any) bool {
	switch t := v.(type) {
	case nil:
		return false
	case bool:
		return t
	case string:
		return t != ""
	case int:
		return t != 0
	case int64:
		return t != 0
	case float64:
		return t != 0
	case uint64:
		return t != 0
	default:
		return true
	}
}

// Get returns the cached value for key or nil (expired entries are removed
// through the resource-safe eviction path; a hit refreshes touch time).
// Resource values must go through Acquire, not Get.
func (c *Cache) Get(key string) any {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.getLocked(key)
}

func (c *Cache) getLocked(key string) any {
	e, ok := c.entries[key]
	if ok && (e.expire.IsZero() || e.expire.After(c.clock())) {
		e.touch = c.clock()
		c.metrics.Event(c.name, EventHit)
		return e.value
	}
	if ok {
		c.removeLocked(key, e)
	}
	c.metrics.Event(c.name, EventMiss)
	return nil
}

// Set installs value under key with the TTL precedence explicit > default >
// none. Capacity pressure removes expired entries first, then a tenth of the
// capacity plus one entry with the oldest touch time.
func (c *Cache) Set(key string, value any, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setLocked(key, value, ttl)
}

func (c *Cache) setLocked(key string, value any, ttl time.Duration) {
	_, replacing := c.entries[key]
	if !replacing && len(c.entries) >= c.maxSize {
		now := c.clock()
		for k, e := range c.entries {
			if !e.expire.IsZero() && !e.expire.After(now) {
				c.removeLocked(k, e)
			}
		}
	}
	if !replacing && len(c.entries) >= c.maxSize {
		// Oldest-touch eviction: a tenth of the capacity plus one, so a burst
		// is trimmed in one pass.
		count := c.maxSize/10 + 1
		for i := 0; i < count; i++ {
			var oldestKey string
			var oldest *entry
			for k, e := range c.entries {
				if oldest == nil || e.touch.Before(oldest.touch) {
					oldestKey, oldest = k, e
				}
			}
			if oldest == nil {
				break
			}
			c.removeLocked(oldestKey, oldest)
		}
	}
	var prev *list.Element
	existed := false
	if old, ok := c.entries[key]; ok {
		// Overwrite keeps the key's insertion position.
		existed = true
		if old.elem != nil {
			prev = old.elem.Prev()
		}
		c.removeLocked(key, old)
	}
	now := c.clock()
	e := &entry{value: value, touch: now}
	switch {
	case ttl > 0:
		e.expire = now.Add(ttl)
	case c.ttl > 0:
		e.expire = now.Add(c.ttl)
	}
	switch {
	case !existed:
		e.elem = c.order.PushBack(key)
	case prev != nil:
		e.elem = c.order.InsertAfter(key, prev)
	default:
		e.elem = c.order.PushFront(key)
	}
	c.entries[key] = e
}

// removeLocked evicts one slot. A Closer value with active leases is
// retired (kept for its owners, invisible to new acquisitions) and closes
// when the last lease releases; with no active owner it closes immediately.
// Close errors are ignored: a resource that fails to close is not a cache
// failure.
func (c *Cache) removeLocked(key string, e *entry) {
	delete(c.entries, key)
	if e.elem != nil {
		c.order.Remove(e.elem)
		e.elem = nil
	}
	c.metrics.Event(c.name, EventEviction)
	if _, ok := e.value.(Closer); !ok {
		return
	}
	if e.refs > 0 {
		e.retired = true
		return
	}
	e.closed = true
	_ = e.value.(Closer).Close()
}

// Fetch coalesces duplicate loads per key and guards installation with the
// cache generation: a load that began before an invalidation serves its value
// once but never repopulates the cache.
// Falsy results and loader errors are not cached. The loader runs outside
// the mutex; concurrent keys never block each other.
func (c *Cache) Fetch(ctx context.Context, key string, loader func(context.Context) (any, error), ttl time.Duration) (any, error) {
	return c.fetch(ctx, key, loader, ttl, false)
}

// Acquire is Fetch plus resource ownership: the returned Lease keeps an
// evicted resource alive until Release. When an invalidation races the load,
// ErrInvalidated is returned instead of a stale handle (callers retry).
func (c *Cache) Acquire(ctx context.Context, key string, loader func(context.Context) (any, error), ttl time.Duration) (*Lease, error) {
	v, err := c.fetch(ctx, key, loader, ttl, true)
	if err != nil {
		return nil, err
	}
	return v.(*Lease), nil
}

func (c *Cache) fetch(ctx context.Context, key string, loader func(context.Context) (any, error), ttl time.Duration, acquire bool) (any, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	if v := c.getLocked(key); v != nil {
		if acquire {
			e := c.entries[key]
			e.refs++
			c.mu.Unlock()
			return &Lease{cache: c, entry: e, value: e.value}, nil
		}
		c.mu.Unlock()
		return v, nil
	}
	if l, ok := c.loads[key]; ok {
		// Coalesced follower: share the leader's outcome.
		c.mu.Unlock()
		select {
		case <-l.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if l.err != nil {
			return nil, l.err
		}
		if !acquire {
			return l.value, nil
		}
		c.mu.Lock()
		e := l.installed
		if e != nil && !e.closed && !c.closed {
			e.refs++
			c.mu.Unlock()
			return &Lease{cache: c, entry: e, value: e.value}, nil
		}
		c.mu.Unlock()
		// The leader's slot was invalidated/evicted-and-closed before this
		// acquisition: never hand out a stale or closed handle.
		return nil, ErrInvalidated
	}
	if len(c.loads) >= c.maxSize {
		c.mu.Unlock()
		return nil, ErrLoadCapacity
	}
	l := &load{done: make(chan struct{})}
	c.loads[key] = l
	generation := c.generation
	c.mu.Unlock()

	value, err := loader(ctx)

	c.mu.Lock()
	if err == nil && isTruthy(value) && generation == c.generation && !c.closed {
		c.setLocked(key, value, ttl)
		l.installed = c.entries[key]
	}
	l.value, l.err = value, err
	delete(c.loads, key)
	close(l.done)
	if err != nil {
		c.metrics.Event(c.name, EventLoadError)
		c.mu.Unlock()
		return nil, err
	}
	if acquire {
		if l.installed == nil {
			c.mu.Unlock()
			// A racing invalidation/shutdown discarded the loaded resource
			// before installation: close it here so the handle never leaks
			// (the caller only sees ErrInvalidated and retries).
			if closer, ok := value.(Closer); ok {
				_ = closer.Close()
			}
			return nil, ErrInvalidated
		}
		l.installed.refs++
		lease := &Lease{cache: c, entry: l.installed, value: value}
		c.mu.Unlock()
		return lease, nil
	}
	c.mu.Unlock()
	return value, nil
}

// Lease is one resource ownership. Release is idempotent; the final release
// of a retired (evicted) entry closes the resource exactly once.
type Lease struct {
	cache    *Cache
	entry    *entry
	value    any
	released bool
	mu       sync.Mutex
}

// Value returns the leased resource/data.
func (l *Lease) Value() any { return l.value }

// Release drops one ownership. An evicted resource closes here when the
// last active owner finishes — never prematurely while leases remain.
func (l *Lease) Release() {
	l.mu.Lock()
	if l.released {
		l.mu.Unlock()
		return
	}
	l.released = true
	l.mu.Unlock()

	c := l.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	e := l.entry
	if e.refs > 0 {
		e.refs--
	}
	if e.retired && e.refs == 0 && !e.closed {
		e.closed = true
		if closer, ok := e.value.(Closer); ok {
			_ = closer.Close()
		}
	}
}

// Keys lists live keys in insertion order. Expired entries are reported
// until evicted.
func (c *Cache) Keys() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	keys := make([]string, 0, c.order.Len())
	for el := c.order.Front(); el != nil; el = el.Next() {
		keys = append(keys, el.Value.(string))
	}
	return keys
}

// Size returns the number of live slots.
func (c *Cache) Size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

// Clear removes one key (Entry contract). It bumps the generation so an
// in-flight old load cannot repopulate the slot. Idempotent.
func (c *Cache) Clear(key string) {
	if key == "" {
		c.ClearAll()
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	if e, ok := c.entries[key]; ok {
		c.removeLocked(key, e)
	}
	c.metrics.Event(c.name, EventInvalidation)
}

// ClearAll drops every entry and bumps the generation (whole-cache
// invalidation / conservative gap flush). Idempotent.
func (c *Cache) ClearAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	for k, e := range c.entries {
		c.removeLocked(k, e)
	}
	c.metrics.Event(c.name, EventInvalidation)
}

// Close stops new acquisitions and closes all idle resources. Retired
// entries with active leases close on their final Release (bounded
// shutdown never closes an in-use handle). Idempotent.
func (c *Cache) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.closed = true
	c.generation++
	for k, e := range c.entries {
		c.removeLocked(k, e)
	}
}
