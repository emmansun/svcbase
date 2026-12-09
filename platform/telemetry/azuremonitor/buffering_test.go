package azuremonitor

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// TestExporterBufferingBoundedUnderSustainedOutage proves the export buffer is
// bounded and enqueue never blocks the caller: while the transmitter is stuck
// on a sustained outage, a large burst fills the fixed-size queue and the
// overflow is dropped (counted), never accumulated without bound.
func TestExporterBufferingBoundedUnderSustainedOutage(t *testing.T) {
	const queueSize = 4
	const burst = 100

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release // sustain the outage: hold the transmitter inside transmit()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	cfg := Config{InstrumentationKey: "k", IngestionEndpoint: srv.URL + "/"}
	e := New(cfg, Options{QueueSize: queueSize, BatchSize: 1, FlushInterval: time.Hour, Timeout: 2 * time.Second})
	defer func() {
		close(release)
		_ = e.Shutdown(context.Background())
	}()

	// Consume one envelope so the transmitter blocks inside transmit().
	e.enqueue(Envelope{Name: "first"})
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("transmitter did not start")
	}

	// A sustained burst must not block: only queueSize can buffer, the rest drop.
	begin := time.Now()
	for i := 0; i < burst; i++ {
		e.enqueue(Envelope{Name: "burst"})
	}
	if elapsed := time.Since(begin); elapsed > 500*time.Millisecond {
		t.Fatalf("enqueue blocked under outage: %v for %d envelopes", elapsed, burst)
	}
	if got := e.Dropped(); got < burst-queueSize {
		t.Fatalf("expected >= %d drops (bounded buffer), got %d", burst-queueSize, got)
	}
	if n := len(e.queue); n > queueSize {
		t.Fatalf("queue grew beyond its bound: %d > %d", n, queueSize)
	}
}
