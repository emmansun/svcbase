package cache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// closableValue is a synthetic resource handle (a value with a close
// function, e.g. a shared gRPC client connection).
type closableValue struct {
	id     string
	closed atomic.Int32
}

func (v *closableValue) Close() error {
	v.closed.Add(1)
	return nil
}

func TestGetSetHitMiss(t *testing.T) {
	c := New("TEST_CACHE", 4, 0, nil)
	if got := c.Get("absent"); got != nil {
		t.Fatalf("miss = %v, want nil", got)
	}
	c.Set("k", "v", 0)
	if got := c.Get("k"); got != "v" {
		t.Fatalf("hit = %v, want v", got)
	}
}

func TestFalsyValuesNeverCached(t *testing.T) {
	c := New("TEST_CACHE", 4, 0, nil)
	for _, falsy := range []any{nil, false, "", 0, int64(0), float64(0)} {
		var loads atomic.Int32
		loader := func(context.Context) (any, error) {
			loads.Add(1)
			return falsy, nil
		}
		for i := 0; i < 2; i++ {
			v, err := c.Fetch(context.Background(), "k", loader, 0)
			if err != nil || isTruthy(v) {
				t.Fatalf("falsy fetch = (%v, %v)", v, err)
			}
		}
		if loads.Load() != 2 {
			t.Fatalf("falsy value was cached: loads = %d", loads.Load())
		}
	}
	// Empty maps and slices stay truthy.
	c.Set("obj", map[string]any{}, 0)
	if c.Get("obj") == nil {
		t.Fatal("empty object must be truthy")
	}
}

func TestTTLExpiry(t *testing.T) {
	c := New("TEST_CACHE", 8, time.Hour, nil)
	now := time.Now()
	c.now = func() time.Time { return now }

	c.Set("default", "v", 0) // default TTL
	c.Set("explicit", "v", time.Minute)
	c.Set("none", "v", -1) // a non-positive explicit ttl falls to the default
	c.Set("forever", "v", 0)
	c.ttl = 0
	c.Set("noexpiry", "v", 0)

	now = now.Add(30 * time.Second)
	if c.Get("explicit") != "v" || c.Get("default") != "v" {
		t.Fatal("entries must live before TTL")
	}
	now = now.Add(2 * time.Minute)
	if c.Get("explicit") != nil {
		t.Fatal("explicit TTL entry must expire")
	}
	if c.Get("noexpiry") != "v" {
		t.Fatal("no-expiry entry must survive")
	}
	now = now.Add(2 * time.Hour)
	if c.Get("default") != nil {
		t.Fatal("default TTL entry must expire")
	}
}

func TestCapacityEvictionExpiredFirstThenOldestTenth(t *testing.T) {
	c := New("TEST_CACHE", 10, 0, nil)
	now := time.Now()
	c.now = func() time.Time { return now }

	// Fill to capacity; key0..key2 expire early.
	for i := 0; i < 10; i++ {
		ttl := time.Duration(0)
		if i < 3 {
			ttl = time.Minute
		}
		c.Set(key(i), i, ttl)
		now = now.Add(time.Second)
	}
	// Touch key3 so it is not the oldest anymore.
	if c.Get(key(3)) != 3 {
		t.Fatal("key3 must hit")
	}
	now = now.Add(2 * time.Minute) // key0..2 expired

	c.Set("new", "v", 0)
	// Expired entries removed first: key0..2 gone.
	for i := 0; i < 3; i++ {
		if c.Get(key(i)) != nil {
			t.Fatalf("expired %s must be evicted", key(i))
		}
	}
	// Capacity was restored by expiry removals; no oldest-touch eviction.
	if c.Get(key(4)) != 4 || c.Get("new") != "v" {
		t.Fatal("live entries must survive expiry-only pressure")
	}

	// Refill to capacity with no expiry, then overflow: floor(10/10)+1 = 2
	// oldest-touch entries evicted.
	c2 := New("TEST_CACHE", 10, 0, nil)
	c2.now = func() time.Time { return now }
	for i := 0; i < 10; i++ {
		c2.Set(key(i), i, 0)
		now = now.Add(time.Second)
	}
	_ = c2.Get(key(0)) // refresh oldest so key1/key2 become oldest
	now = now.Add(time.Second)
	c2.Set("overflow", "v", 0)
	if c2.Get(key(1)) != nil || c2.Get(key(2)) != nil {
		t.Fatal("two oldest-touch entries must be evicted")
	}
	if c2.Get(key(0)) != 0 || c2.Get(key(9)) != 9 || c2.Get("overflow") != "v" {
		t.Fatal("touched/newest entries must survive")
	}
	if c2.Size() > 10 {
		t.Fatalf("size %d exceeds capacity", c2.Size())
	}
}

func TestOverwriteAtCapacityDoesNotEvictOtherEntries(t *testing.T) {
	c := New("TEST_CACHE", 4, 0, nil)
	for _, k := range []string{"a", "b", "c", "d"} {
		c.Set(k, k, 0)
	}

	c.Set("b", "updated", 0)

	if c.Size() != 4 {
		t.Fatalf("size after overwrite = %d, want 4", c.Size())
	}
	if got := c.Get("b"); got != "updated" {
		t.Fatalf("overwritten value = %v, want updated", got)
	}
	for _, k := range []string{"a", "c", "d"} {
		if got := c.Get(k); got != k {
			t.Fatalf("unrelated key %q was evicted: %v", k, got)
		}
	}
}

func key(i int) string { return "key" + string(rune('0'+i)) }

func TestFetchCoalescesDuplicateLoads(t *testing.T) {
	c := New("TEST_CACHE", 4, 0, nil)
	var loads atomic.Int32
	release := make(chan struct{})
	loader := func(context.Context) (any, error) {
		loads.Add(1)
		<-release
		return "value", nil
	}

	const n = 16
	var wg sync.WaitGroup
	results := make([]any, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			v, err := c.Fetch(context.Background(), "k", loader, 0)
			if err != nil {
				t.Errorf("fetch: %v", err)
			}
			results[i] = v
		}(i)
	}
	// Wait until the leader is in flight, then let followers pile up.
	for loads.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(10 * time.Millisecond)
	close(release)
	wg.Wait()
	if loads.Load() != 1 {
		t.Fatalf("duplicate loads not coalesced: %d", loads.Load())
	}
	for i, v := range results {
		if v != "value" {
			t.Fatalf("result[%d] = %v", i, v)
		}
	}
}

func TestFetchLoaderErrorNotCached(t *testing.T) {
	c := New("TEST_CACHE", 4, 0, nil)
	wantErr := errors.New("load failed")
	var loads atomic.Int32
	loader := func(context.Context) (any, error) {
		loads.Add(1)
		return nil, wantErr
	}
	for i := 0; i < 2; i++ {
		if _, err := c.Fetch(context.Background(), "k", loader, 0); !errors.Is(err, wantErr) {
			t.Fatalf("err = %v", err)
		}
	}
	if loads.Load() != 2 {
		t.Fatal("errors must not be cached")
	}
}

func TestFetchBoundsDistinctInFlightLoads(t *testing.T) {
	c := New("TEST_CACHE", 1, 0, nil)
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)

	go func() {
		_, err := c.Fetch(context.Background(), "first", func(context.Context) (any, error) {
			close(started)
			<-release
			return "value", nil
		}, 0)
		done <- err
	}()
	<-started

	if _, err := c.Fetch(context.Background(), "second", func(context.Context) (any, error) {
		t.Fatal("loader must not start when the bounded load set is full")
		return nil, nil
	}, 0); !errors.Is(err, ErrLoadCapacity) {
		t.Fatalf("second load err = %v, want ErrLoadCapacity", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("first load: %v", err)
	}
}

func TestInvalidationDuringLoadDoesNotRepopulate(t *testing.T) {
	c := New("TEST_CACHE", 4, 0, nil)
	started := make(chan struct{})
	release := make(chan struct{})
	loader := func(context.Context) (any, error) {
		close(started)
		<-release
		return "stale", nil
	}

	type outcome struct {
		v   any
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		v, err := c.Fetch(context.Background(), "k", loader, 0)
		done <- outcome{v, err}
	}()
	<-started
	c.Clear("k") // invalidation lands while the old load is in flight
	close(release)

	got := <-done
	if got.err != nil || got.v != "stale" {
		t.Fatalf("in-flight load must serve once: %+v", got)
	}
	if c.Size() != 0 {
		t.Fatal("obsolete value repopulated the invalidated cache")
	}
	// The next load re-fetches.
	v, err := c.Fetch(context.Background(), "k", func(context.Context) (any, error) { return "fresh", nil }, 0)
	if err != nil || v != "fresh" {
		t.Fatalf("reload = (%v, %v)", v, err)
	}
	if c.Get("k") != "fresh" {
		t.Fatal("fresh value must be installed")
	}
}

func TestClearAllInvalidatesEveryKey(t *testing.T) {
	c := New("TEST_CACHE", 8, 0, nil)
	c.Set("a", 1, 0)
	c.Set("b", 2, 0)
	c.ClearAll()
	c.ClearAll() // idempotent
	if c.Size() != 0 || len(c.Keys()) != 0 {
		t.Fatal("ClearAll must drop every entry")
	}
}

func TestKeysInsertionOrder(t *testing.T) {
	c := New("TEST_CACHE", 8, 0, nil)
	c.Set("b", 1, 0)
	c.Set("a", 2, 0)
	c.Set("c", 3, 0)
	c.Set("b", 4, 0) // overwrite keeps position
	want := []string{"b", "a", "c"}
	got := c.Keys()
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("keys = %v, want %v", got, want)
		}
	}
}

func TestLeaseEvictionWaitsForActiveUsers(t *testing.T) {
	c := New("TEST_CACHE", 4, 0, nil)
	resource := &closableValue{id: "conn"}
	lease, err := c.Acquire(context.Background(), "k", func(context.Context) (any, error) { return resource, nil }, 0)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if lease.Value() != resource {
		t.Fatal("lease must expose the resource")
	}

	// Eviction with an active user: retired, NOT closed.
	c.Clear("k")
	if resource.closed.Load() != 0 {
		t.Fatal("in-use resource closed prematurely")
	}
	// New acquisitions load fresh, never the retired handle.
	fresh := &closableValue{id: "conn2"}
	lease2, err := c.Acquire(context.Background(), "k", func(context.Context) (any, error) { return fresh, nil }, 0)
	if err != nil || lease2.Value() != fresh {
		t.Fatalf("new acquisition must load fresh: %v", err)
	}

	// Duplicate release is safe; final release closes exactly once.
	lease.Release()
	lease.Release()
	if resource.closed.Load() != 1 {
		t.Fatalf("closed = %d, want 1", resource.closed.Load())
	}
	// The fresh resource is still cached after its lease releases: it must
	// stay open until evicted, then close exactly once.
	lease2.Release()
	if fresh.closed.Load() != 0 {
		t.Fatal("cached resource must stay open after lease release")
	}
	c.Clear("k")
	if fresh.closed.Load() != 1 {
		t.Fatal("second resource must close on its own eviction")
	}
}

func TestLeaseSharedResourceClosesOnceAfterAllReleases(t *testing.T) {
	c := New("TEST_CACHE", 4, 0, nil)
	resource := &closableValue{}
	loader := func(context.Context) (any, error) { return resource, nil }
	l1, err := c.Acquire(context.Background(), "k", loader, 0)
	if err != nil {
		t.Fatal(err)
	}
	l2, err := c.Acquire(context.Background(), "k", loader, 0)
	if err != nil {
		t.Fatal(err)
	}
	c.ClearAll()
	l1.Release()
	if resource.closed.Load() != 0 {
		t.Fatal("resource closed while a second lease is active")
	}
	l2.Release()
	if resource.closed.Load() != 1 {
		t.Fatalf("closed = %d, want exactly 1", resource.closed.Load())
	}
}

func TestIdleResourceClosesImmediatelyOnEviction(t *testing.T) {
	c := New("TEST_CACHE", 4, 0, nil)
	resource := &closableValue{}
	c.Set("k", resource, 0)
	c.Clear("k")
	if resource.closed.Load() != 1 {
		t.Fatal("idle resource must close on eviction (lease ownership replaces the 20s heuristic)")
	}
}

func TestAcquireInvalidatedLoadReturnsErrInvalidated(t *testing.T) {
	c := New("TEST_CACHE", 4, 0, nil)
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	resource := &closableValue{}
	go func() {
		_, err := c.Acquire(context.Background(), "k", func(context.Context) (any, error) {
			close(started)
			<-release
			return resource, nil
		}, 0)
		done <- err
	}()
	<-started
	c.Clear("k")
	close(release)
	if err := <-done; !errors.Is(err, ErrInvalidated) {
		t.Fatalf("err = %v, want ErrInvalidated (no stale handle handed out)", err)
	}
	if resource.closed.Load() != 1 {
		t.Fatal("discarded loaded resource must close exactly once (no handle leak)")
	}
}

// A shutdown racing the load discards the resource the same way: the loaded
// handle closes exactly once and the caller sees ErrInvalidated.
func TestAcquireClosedDuringLoadClosesResource(t *testing.T) {
	c := New("TEST_CACHE", 4, 0, nil)
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	resource := &closableValue{}
	go func() {
		_, err := c.Acquire(context.Background(), "k", func(context.Context) (any, error) {
			close(started)
			<-release
			return resource, nil
		}, 0)
		done <- err
	}()
	<-started
	c.Close()
	close(release)
	if err := <-done; !errors.Is(err, ErrInvalidated) {
		t.Fatalf("err = %v, want ErrInvalidated", err)
	}
	if resource.closed.Load() != 1 {
		t.Fatal("resource loaded during shutdown must close exactly once")
	}
}

func TestCloseRejectsNewAcquisitionsAndClosesIdle(t *testing.T) {
	c := New("TEST_CACHE", 4, 0, nil)
	idle := &closableValue{}
	c.Set("idle", idle, 0)
	active := &closableValue{}
	lease, err := c.Acquire(context.Background(), "active", func(context.Context) (any, error) { return active, nil }, 0)
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	c.Close() // idempotent
	if idle.closed.Load() != 1 {
		t.Fatal("idle resource must close on Close")
	}
	if active.closed.Load() != 0 {
		t.Fatal("in-use resource must survive bounded shutdown")
	}
	if _, err := c.Fetch(context.Background(), "x", func(context.Context) (any, error) { return 1, nil }, 0); !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
	lease.Release()
	if active.closed.Load() != 1 {
		t.Fatal("active resource must close on final release after Close")
	}
}

func TestFetchContextCancellationWhileWaiting(t *testing.T) {
	c := New("TEST_CACHE", 4, 0, nil)
	release := make(chan struct{})
	defer close(release)
	loader := func(context.Context) (any, error) {
		<-release
		return "v", nil
	}
	go func() { _, _ = c.Fetch(context.Background(), "k", loader, 0) }()
	// Give the leader a moment to register the load.
	time.Sleep(10 * time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Fetch(ctx, "k", loader, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

func TestConcurrentFetchInvalidateStress(t *testing.T) {
	c := New("TEST_CACHE", 8, 0, nil)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				if j%7 == 0 {
					c.Clear(key(i % 8))
				}
				_, _ = c.Fetch(context.Background(), key(i%8), func(context.Context) (any, error) {
					return j + 1, nil
				}, 0)
			}
		}(i)
	}
	wg.Wait()
	if c.Size() > 8 {
		t.Fatalf("size %d exceeds capacity under stress", c.Size())
	}
}
