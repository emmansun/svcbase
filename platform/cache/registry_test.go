package cache

import (
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRegistryListOrderAndKeys(t *testing.T) {
	r := NewRegistry()
	a := New("A_CACHE", 4, 0, nil)
	b := New("B_CACHE", 4, 0, nil)
	r.Register("A_CACHE", a)
	r.Register("B_CACHE", b)
	a.Set("k1", 1, 0)
	a.Set("k2", 2, 0)

	if got := r.List(); !reflect.DeepEqual(got, []string{"A_CACHE", "B_CACHE"}) {
		t.Fatalf("list = %v (registration order)", got)
	}
	if got := r.Keys("A_CACHE"); !reflect.DeepEqual(got, []string{"k1", "k2"}) {
		t.Fatalf("keys = %v", got)
	}
	if got := r.Keys("UNKNOWN"); len(got) != 0 {
		t.Fatalf("unknown keys = %v, want []", got)
	}
}

func TestRegistryCollisionSuffix(t *testing.T) {
	r := NewRegistry()
	r.Register("DUP_CACHE", New("DUP_CACHE", 4, 0, nil))
	first := r.Register("DUP_CACHE", New("DUP_CACHE", 4, 0, nil))
	second := r.Register("DUP_CACHE", New("DUP_CACHE", 4, 0, nil))
	if !strings.HasPrefix(first, "DUP_CACHE_") || first == "DUP_CACHE" {
		t.Fatalf("collision name = %q, want timestamp suffix", first)
	}
	if second == first {
		t.Fatalf("same-millisecond collision reused name %q", second)
	}
	if got := r.List(); len(got) != 3 || got[0] != "DUP_CACHE" || got[1] != first || got[2] != second {
		t.Fatalf("list = %v", got)
	}
}

func TestRegistryClearSemantics(t *testing.T) {
	r := NewRegistry()
	c := New("C_CACHE", 4, 0, nil)
	r.Register("C_CACHE", c)
	c.Set("a", 1, 0)
	c.Set("b", 2, 0)

	if r.Clear("UNKNOWN", "") {
		t.Fatal("unknown name must report false")
	}
	if !r.Clear("C_CACHE", "a") {
		t.Fatal("registered clear must report true")
	}
	if c.Get("a") != nil || c.Get("b") != 2 {
		t.Fatal("keyed clear must drop only the target")
	}
	if !r.Clear("C_CACHE", "") {
		t.Fatal("whole-cache clear must report true")
	}
	if c.Size() != 0 {
		t.Fatal("empty key must clear the whole cache")
	}
	// Duplicate delivery is idempotent.
	r.Clear("C_CACHE", "")
	r.Clear("C_CACHE", "a")
}

func TestRegistryOnClearNotifiesAfterStateChange(t *testing.T) {
	r := NewRegistry()
	c := New("C_CACHE", 4, 0, nil)
	r.Register("C_CACHE", c)
	c.Set("a", 1, 0)

	type event struct{ name, key string }
	var mu sync.Mutex
	var events []event
	r.OnClear(func(name, key string) {
		mu.Lock()
		defer mu.Unlock()
		// The state change must already be visible to subscribers (a
		// subscriber releases its own handles after invalidation).
		if c.Size() != 0 {
			t.Error("subscriber ran before the state change")
		}
		events = append(events, event{name, key})
	})
	r.OnClear(nil) // nil is a safe no-op

	r.Clear("C_CACHE", "a")
	r.Clear("UNKNOWN", "x") // unknown names never notify
	mu.Lock()
	defer mu.Unlock()
	want := []event{{"C_CACHE", "a"}}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events = %+v, want %+v", events, want)
	}
}

func TestRegistryClearAllFlushesEveryCache(t *testing.T) {
	r := NewRegistry()
	a := New("A_CACHE", 4, 0, nil)
	b := New("B_CACHE", 4, 0, nil)
	r.Register("A_CACHE", a)
	r.Register("B_CACHE", b)
	a.Set("k", 1, 0)
	b.Set("k", 2, 0)

	var cleared []string
	r.OnClear(func(name, key string) { cleared = append(cleared, name+":"+key) })
	r.ClearAll()
	if a.Size() != 0 || b.Size() != 0 {
		t.Fatal("conservative flush must invalidate every registered cache")
	}
	want := []string{"A_CACHE:", "B_CACHE:"}
	if !reflect.DeepEqual(cleared, want) {
		t.Fatalf("cleared = %v, want %v", cleared, want)
	}
}

func TestFuncsEntryAdapter(t *testing.T) {
	var cleared []string
	keys := []string{"x"}
	e := Funcs{
		KeysFunc:  func() []string { return keys },
		ClearFunc: func(key string) { cleared = append(cleared, key) },
	}
	r := NewRegistry()
	r.Register("F_CACHE", e)
	if got := r.Keys("F_CACHE"); !reflect.DeepEqual(got, keys) {
		t.Fatalf("keys = %v", got)
	}
	r.Clear("F_CACHE", "x")
	r.Clear("F_CACHE", "")
	if !reflect.DeepEqual(cleared, []string{"x", ""}) {
		t.Fatalf("cleared = %v", cleared)
	}
	// Nil functions are safe no-ops.
	var empty Funcs
	if got := empty.Keys(); len(got) != 0 {
		t.Fatalf("nil KeysFunc = %v", got)
	}
	empty.Clear("k")
}

func TestRegistryConcurrentClearAndRegister(t *testing.T) {
	r := NewRegistry()
	c := New("C_CACHE", 8, time.Hour, nil)
	r.Register("C_CACHE", c)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				c.Set("k", j+1, 0)
				r.Clear("C_CACHE", "k")
				r.Keys("C_CACHE")
				r.List()
			}
		}(i)
	}
	wg.Wait()
}
