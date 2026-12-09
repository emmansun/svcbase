package cache

import (
	"fmt"
	"sync"
	"time"
)

// Entry is the registered-cache contract: a cache that can be listed and
// cleared from whatever surface an operator uses. Clear with an empty key
// clears the whole cache; implementations must be idempotent so duplicate
// notifications are safe.
type Entry interface {
	Keys() []string
	Clear(key string)
}

// Funcs adapts plain functions to Entry, so a store whose package must not
// import this one can still be registered by the composition root.
type Funcs struct {
	KeysFunc  func() []string
	ClearFunc func(key string)
}

func (f Funcs) Keys() []string {
	if f.KeysFunc == nil {
		return []string{}
	}
	return f.KeysFunc()
}

func (f Funcs) Clear(key string) {
	if f.ClearFunc != nil {
		f.ClearFunc(key)
	}
}

// Registry holds the caches an operator surface lists and clears: explicit
// names in registration order, a suffix on a name collision, list/keys/clear
// and the OnClear local-subscriber seam. It holds no persistence state.
type Registry struct {
	mu      sync.Mutex
	names   []string
	entries map[string]Entry

	subMu       sync.Mutex
	subscribers []func(cacheName, cacheKey string)
}

// NewRegistry builds an empty registry.
func NewRegistry() *Registry {
	return &Registry{entries: map[string]Entry{}}
}

// Register adds a cache under name and returns the effective name. A name
// collision appends a millisecond timestamp suffix; the caller must use the
// returned name.
func (r *Registry) Register(name string, e Entry) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.entries[name]; exists {
		base := name
		suffix := time.Now().UnixMilli()
		for {
			name = fmt.Sprintf("%s_%d", base, suffix)
			if _, exists := r.entries[name]; !exists {
				break
			}
			suffix++
		}
	}
	r.names = append(r.names, name)
	r.entries[name] = e
	return name
}

// List returns the registered names in registration order.
func (r *Registry) List() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string{}, r.names...)
}

// Keys returns the live keys of one cache; an unknown name yields an empty
// list.
func (r *Registry) Keys(name string) []string {
	r.mu.Lock()
	e, ok := r.entries[name]
	r.mu.Unlock()
	if !ok {
		return []string{}
	}
	keys := e.Keys()
	if keys == nil {
		return []string{}
	}
	return keys
}

// Clear invalidates one cache (empty key: whole cache) and reports whether
// the name is registered. Local subscribers are notified after the state
// change.
func (r *Registry) Clear(name, key string) bool {
	r.mu.Lock()
	e, ok := r.entries[name]
	r.mu.Unlock()
	if !ok {
		return false
	}
	e.Clear(key)
	r.notify(name, key)
	return true
}

// ClearAll conservatively invalidates every registered cache (a wildcard
// clear, or the flush a subscription gap asks for). It never publishes —
// publication is the caller's concern.
func (r *Registry) ClearAll() {
	for _, name := range r.List() {
		r.Clear(name, "")
	}
}

// OnClear registers a local invalidation subscriber: a component that caches
// handles of its own subscribes here to release them when an invalidation
// lands, without this package knowing any of its types. Callbacks run after
// the state change, never during a read; an empty cacheKey means the whole
// cache.
func (r *Registry) OnClear(fn func(cacheName, cacheKey string)) {
	if fn == nil {
		return
	}
	r.subMu.Lock()
	r.subscribers = append(r.subscribers, fn)
	r.subMu.Unlock()
}

func (r *Registry) notify(name, key string) {
	r.subMu.Lock()
	subs := append([]func(string, string){}, r.subscribers...)
	r.subMu.Unlock()
	for _, fn := range subs {
		fn(name, key)
	}
}
