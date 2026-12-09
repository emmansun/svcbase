package cache

import (
	"context"
	"errors"
	"testing"
)

// Local benchmark evidence for the cache hot paths (port-cache-coherence
// task 3.1): hit serve, miss probe, fetch-through hit, capacity eviction and
// invalidation. No MongoDB and no telemetry wiring — the measured paths are
// the lock/lookup/install primitives every consumer shares.

func BenchmarkCacheGetHit(b *testing.B) {
	c := New("BENCH_CACHE", 64, 0, nil)
	c.Set("k", "value", 0)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if c.Get("k") == nil {
			b.Fatal("hit path returned nil")
		}
	}
}

func BenchmarkCacheGetMiss(b *testing.B) {
	c := New("BENCH_CACHE", 64, 0, nil)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if c.Get("absent") != nil {
			b.Fatal("miss path returned a value")
		}
	}
}

func BenchmarkCacheFetchHit(b *testing.B) {
	c := New("BENCH_CACHE", 64, 0, nil)
	if _, err := c.Fetch(context.Background(), "k", func(context.Context) (any, error) {
		return "value", nil
	}, 0); err != nil {
		b.Fatalf("preload: %v", err)
	}
	loader := func(context.Context) (any, error) {
		return nil, errors.New("loader must not run on a hit")
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := c.Fetch(ctx, "k", loader, 0); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCacheSetEviction(b *testing.B) {
	// Capacity 64 with distinct keys: every install past warm-up runs the
	// expired-first/oldest-tenth eviction scan (the bounded-memory path).
	c := New("BENCH_CACHE", 64, 0, nil)
	keys := make([]string, 256)
	for i := range keys {
		keys[i] = "k" + string(rune('a'+i%26)) + string(rune('a'+i/26))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Set(keys[i%len(keys)], i, 0)
	}
}

func BenchmarkCacheInvalidation(b *testing.B) {
	c := New("BENCH_CACHE", 64, 0, nil)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Set("k", i, 0)
		c.Clear("k")
	}
}

func BenchmarkCacheAcquireRelease(b *testing.B) {
	c := New("BENCH_CACHE", 64, 0, nil)
	loader := func(context.Context) (any, error) { return "resource", nil }
	ctx := context.Background()
	if _, err := c.Acquire(ctx, "k", loader, 0); err != nil {
		b.Fatalf("preload: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lease, err := c.Acquire(ctx, "k", loader, 0)
		if err != nil {
			b.Fatal(err)
		}
		lease.Release()
	}
}
