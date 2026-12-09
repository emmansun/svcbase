package cmsconfig

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// counterLoader produces a snapshot per cycle whose two keys must always agree:
// a reader that saw a half-swapped view would see generation N next to pair N-1.
type counterLoader struct {
	calls  atomic.Int64
	loaded chan struct{}
}

func (l *counterLoader) Load(_ context.Context, generation uint64) (*Snapshot, error) {
	l.calls.Add(1)
	snapshot, err := Build(Inputs{
		CMS: Values{
			"generation": formatNumber(float64(generation)),
			"pair":       formatNumber(float64(generation)),
		},
		Version:    formatNumber(float64(generation)),
		Generation: generation,
	})
	if err != nil {
		return nil, err
	}
	select {
	case l.loaded <- struct{}{}:
	default:
	}
	return snapshot, nil
}

func TestSnapshotSwapIsAtomicForReaders(t *testing.T) {
	loader := &counterLoader{loaded: make(chan struct{}, 1)}
	resolver, err := NewResolver(loader, time.Hour)
	if err != nil {
		t.Fatalf("NewResolver: %v", err)
	}
	if err := resolver.Load(context.Background()); err != nil {
		t.Fatalf("Load: %v", err)
	}

	var wg sync.WaitGroup
	var mismatches atomic.Int64
	stop := make(chan struct{})

	// Readers only ever see the snapshot they picked up, which is the invariant
	// that makes a reload safe for in-flight requests.
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				snapshot := resolver.Snapshot()
				generation, _ := snapshot.Value("generation")
				pair, _ := snapshot.Value("pair")
				if generation != pair {
					mismatches.Add(1)
					return
				}
			}
		}()
	}

	for i := 0; i < 50; i++ {
		if err := resolver.Reload(context.Background()); err != nil {
			t.Fatalf("Reload: %v", err)
		}
	}
	close(stop)
	wg.Wait()

	if got := mismatches.Load(); got != 0 {
		t.Errorf("readers saw %d inconsistent snapshots", got)
	}
	if final := resolver.Snapshot().Generation(); final != 51 {
		t.Errorf("generation = %d, want 51 (one per load)", final)
	}
}

func TestSnapshotReplaceLeavesTheOldViewIntact(t *testing.T) {
	first, err := Build(Inputs{CMS: Values{"k": "one"}, Generation: 1})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	second, err := Build(Inputs{CMS: Values{"k": "two"}, Generation: 2})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if got, _ := first.Value("k"); got != "one" {
		t.Fatalf("first = %q", got)
	}
	if got, _ := second.Value("k"); got != "two" {
		t.Fatalf("second = %q", got)
	}
	if got, _ := first.Value("k"); got != "one" {
		t.Errorf("building a newer snapshot must not mutate the older one, got %q", got)
	}
}
