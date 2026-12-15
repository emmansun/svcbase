package cmsconfig

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/emmansun/svcbase/platform/safecall"
)

// versionLoader answers a scripted sequence of documents, so a reload test can
// say "same version twice, then a new one, then a failure".
type versionLoader struct {
	mu     sync.Mutex
	script []string // version per call; "err" fails the call
	calls  int
	failAt int
}

func (l *versionLoader) Load(_ context.Context, generation uint64) (*Snapshot, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls++
	if l.failAt != 0 && l.calls == l.failAt {
		return nil, fail(KindUnavailable, "fetch config", "cms.example.com", errors.New("connection refused"))
	}
	version := "1"
	if l.calls <= len(l.script) {
		version = l.script[l.calls-1]
	}
	return Build(Inputs{
		CMS:        Values{"version-key": version},
		Version:    version,
		Generation: generation,
	})
}

func (l *versionLoader) callCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.calls
}

func TestReloadSwapsOnlyOnVersionChange(t *testing.T) {
	loader := &versionLoader{script: []string{"1", "1", "2"}}
	resolver, err := NewResolver(loader, time.Hour)
	if err != nil {
		t.Fatalf("NewResolver: %v", err)
	}
	if err := resolver.Load(context.Background()); err != nil {
		t.Fatalf("Load: %v", err)
	}
	first := resolver.Snapshot()
	if first.Version() != "1" || first.Generation() != 1 {
		t.Fatalf("first snapshot = %s/%d", first.Version(), first.Generation())
	}

	if err := resolver.Reload(context.Background()); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	if resolver.Snapshot() != first {
		t.Error("an unchanged version must not replace the snapshot")
	}

	if err := resolver.Reload(context.Background()); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	second := resolver.Snapshot()
	if second.Version() != "2" {
		t.Fatalf("version = %s, want 2", second.Version())
	}
	if second.Generation() != 2 {
		t.Errorf("generation = %d, want 2", second.Generation())
	}
	if got, _ := second.Value("version-key"); got != "2" {
		t.Errorf("value = %q, want the new document", got)
	}
}

func TestReloadFailureKeepsTheSnapshotAndRaisesHealth(t *testing.T) {
	loader := &versionLoader{script: []string{"1"}, failAt: 2}
	resolver, err := NewResolver(loader, time.Hour)
	if err != nil {
		t.Fatalf("NewResolver: %v", err)
	}
	if err := resolver.Load(context.Background()); err != nil {
		t.Fatalf("Load: %v", err)
	}
	before := resolver.Snapshot()
	if err := resolver.Health(); err != nil {
		t.Fatalf("healthy after the first load: %v", err)
	}

	if err := resolver.Reload(context.Background()); err == nil {
		t.Fatal("want a reload error")
	}
	if resolver.Snapshot() != before {
		t.Error("a failed reload must keep the previous snapshot, not degrade to empty")
	}
	health := resolver.Health()
	if health == nil {
		t.Fatal("a failed reload must be visible as a health signal")
	}
	if kindOf(t, health) != KindUnavailable {
		t.Errorf("health = %v", health)
	}

	// Recovery clears the signal.
	loader.failAt = 0
	if err := resolver.Reload(context.Background()); err != nil {
		t.Fatalf("Reload after recovery: %v", err)
	}
	if err := resolver.Health(); err != nil {
		t.Errorf("health after recovery = %v", err)
	}
	reloads, failures := resolver.Stats()
	if reloads != 3 || failures != 1 {
		t.Errorf("stats = %d/%d, want 3 reloads and 1 failure", reloads, failures)
	}
}

func TestFirstLoadFailureIsStartupFailure(t *testing.T) {
	loader := &versionLoader{failAt: 1}
	resolver, err := NewResolver(loader, time.Hour)
	if err != nil {
		t.Fatalf("NewResolver: %v", err)
	}
	if err := resolver.Start(context.Background()); err == nil {
		t.Fatal("a failed first load must be returned, not hidden")
	}
	if resolver.Snapshot() != nil {
		t.Error("nothing may be served after a failed first load")
	}
}

func TestReloadLoopStopsOnContextCancel(t *testing.T) {
	loader := &versionLoader{}
	resolver, err := NewResolver(loader, 5*time.Millisecond)
	if err != nil {
		t.Fatalf("NewResolver: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := resolver.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for loader.callCount() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if loader.callCount() < 3 {
		t.Fatalf("calls = %d, want the loop to reload", loader.callCount())
	}

	cancel()
	after := loader.callCount()
	time.Sleep(50 * time.Millisecond)
	if loader.callCount() > after+1 {
		t.Errorf("calls kept growing after cancel: %d -> %d", after, loader.callCount())
	}
}

func TestSourceReloadableFollowsTheMode(t *testing.T) {
	cluster := NewSource(Options{Env: envOf(map[string]string{"KUBERNETES_SERVICE_HOST": "10.0.0.1"})})
	if !cluster.Reloadable() {
		t.Error("cluster mode fetches a versioned document and must be reloadable")
	}
	local := NewSource(Options{Env: envOf(map[string]string{"CONFIG_AGENT_IS_LOCAL_MODE": "true"})})
	if local.Reloadable() {
		t.Error("local mode reads files with no version and must not be reloadable")
	}
}

// Local files carry no version, so the loop can only re-read the same snapshot:
// like the Java agent, no loop is started at all.
func TestLocalSourceSkipsTheReloadLoop(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "services.json")
	writeFile(t, path, `{"services":[{"name":"app-config","credentials":{"aes_key":"passphrase"}}]}`)
	source := NewSource(Options{
		Env:        envOf(map[string]string{"CONFIG_AGENT_IS_LOCAL_MODE": "true"}),
		LocalPaths: &LocalPaths{Services: path},
	})
	resolver, err := NewResolver(source, 5*time.Millisecond)
	if err != nil {
		t.Fatalf("NewResolver: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := resolver.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	resolver.Run(ctx)
	time.Sleep(100 * time.Millisecond)
	if reloads, failures := resolver.Stats(); reloads != 1 || failures != 0 {
		t.Errorf("stats = %d/%d, want exactly the first load", reloads, failures)
	}
	if got, ok := resolver.Value("app-config.aes_key"); !ok || got != "passphrase" {
		t.Errorf("value = %q (present %t)", got, ok)
	}
}

func TestReloadSkipsOverlappingCycles(t *testing.T) {
	blocking := &blockingLoader{release: make(chan struct{})}
	resolver, err := NewResolver(blocking, time.Hour)
	if err != nil {
		t.Fatalf("NewResolver: %v", err)
	}
	go func() { _ = resolver.Reload(context.Background()) }()
	time.Sleep(20 * time.Millisecond)

	// The second cycle must not queue behind the first; the tick is skipped.
	done := make(chan struct{})
	go func() {
		_ = resolver.Reload(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("an overlapping reload must return immediately")
	}
	close(blocking.release)
}

// blockingLoader holds one Load call until released.
type blockingLoader struct {
	once    sync.Once
	release chan struct{}
}

func (l *blockingLoader) Load(ctx context.Context, generation uint64) (*Snapshot, error) {
	select {
	case <-l.release:
	case <-ctx.Done():
	}
	return Build(Inputs{CMS: Values{"k": strconv.FormatUint(generation, 10)}, Generation: generation})
}

func TestResolverValueReadsTheCurrentSnapshot(t *testing.T) {
	loader := &versionLoader{}
	resolver, err := NewResolver(loader, time.Hour)
	if err != nil {
		t.Fatalf("NewResolver: %v", err)
	}
	if _, ok := resolver.Value("version-key"); ok {
		t.Error("an unloaded resolver holds nothing")
	}
	if err := resolver.Load(context.Background()); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got, ok := resolver.Value("version-key"); !ok || got != "1" {
		t.Errorf("value = %q (present %t)", got, ok)
	}
	if _, err := NewResolver(nil, time.Hour); err == nil {
		t.Error("a nil loader must be refused")
	}
	if resolver.Interval() <= 0 {
		t.Error("interval must be positive")
	}
}

// panickingLoader fails every call from panicFrom on: the reload loop has to
// survive it, because this goroutine is covered by no other recovery.
type panickingLoader struct {
	mu        sync.Mutex
	calls     int
	panicFrom int
}

func (l *panickingLoader) Load(_ context.Context, generation uint64) (*Snapshot, error) {
	l.mu.Lock()
	l.calls++
	call := l.calls
	l.mu.Unlock()
	if call >= l.panicFrom {
		panic("snapshot build hit a nil map")
	}
	return Build(Inputs{CMS: Values{"version-key": "1"}, Version: "1", Generation: generation})
}

func (l *panickingLoader) callCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.calls
}

func TestReloadLoopSurvivesAPanic(t *testing.T) {
	var logs syncBuffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	loader := &panickingLoader{panicFrom: 2}
	resolver, err := NewResolver(loader, 5*time.Millisecond)
	if err != nil {
		t.Fatalf("NewResolver: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := resolver.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	first := resolver.Snapshot()

	deadline := time.Now().Add(2 * time.Second)
	for loader.callCount() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if loader.callCount() < 3 {
		t.Fatalf("calls = %d: the loop stopped after the panic", loader.callCount())
	}

	if got := resolver.Snapshot(); got != first {
		t.Error("a panicking reload must keep the previous snapshot")
	}
	if health := resolver.Health(); !errors.Is(health, safecall.ErrPanic) {
		t.Errorf("health = %v, want safecall.ErrPanic", health)
	}
	if !strings.Contains(logs.String(), "cmsconfig reload") {
		t.Errorf("the panic was not logged under the worker label: %s", logs.String())
	}
}

// syncBuffer is read by the test while the reload loop keeps writing to it: the
// loop has not stopped when the assertions run, and the handler's own mutex
// serialises writers only, not a reader. Without this the check races the next
// panic the loop logs.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
