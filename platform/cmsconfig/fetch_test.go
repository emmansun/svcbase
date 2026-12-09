package cmsconfig

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// staticToken is a TokenSource that always answers the same value.
type staticToken string

func (s staticToken) Token(context.Context) (string, error) { return string(s), nil }

// noSleep records the requested waits instead of waiting.
func noSleep(waits *[]time.Duration) func(context.Context, time.Duration) error {
	return func(_ context.Context, d time.Duration) error {
		*waits = append(*waits, d)
		return nil
	}
}

// The pod identity the application segment is derived from. It is a replica
// name, so the segment is everything before `-deployment-`, and it is passed as
// an explicit Env so no test reads the process environment.
const (
	testPodName     = "svc-service-20211210031119484-deployment-cdc54bdgrn75"
	testApplication = "svc-service-20211210031119484"
)

func podEnv() Env {
	return envOf(map[string]string{"cms_pod_name": testPodName})
}

func TestFetchReadsTheDocument(t *testing.T) {
	var authorization, userAgent, path string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authorization = r.Header.Get("Authorization")
		userAgent = r.Header.Get("User-Agent")
		path = r.URL.Path
		_, _ = w.Write([]byte(`{
			"static": {
				"version": "42",
				"config": [
					{"name": "app-config_aes_key", "content": "passphrase"},
					{"name": "app.properties", "content": "a=b"}
				]
			},
			"tokens": {}
		}`))
	}))
	defer server.Close()

	fetcher := Fetcher{
		Client: server.Client(),
		Token:  staticToken("token-value"),
		Retry:  Retry{Count: 1, Interval: time.Millisecond},
		Env:    podEnv(),
	}
	document, err := fetcher.Fetch(context.Background(), server.URL+"/config")
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if document.Version != "42" {
		t.Errorf("version = %q, want 42", document.Version)
	}
	if len(document.Files) != 2 || document.Files[0].Name != "app-config_aes_key" {
		t.Fatalf("files = %+v", document.Files)
	}
	if document.Files[0].Content != "passphrase" {
		t.Error("content must be kept verbatim, not parsed")
	}
	if authorization != "Bearer token-value" {
		t.Errorf("authorization = %q", authorization)
	}
	// The config server is keyed by application: a request for `config_uri` alone
	// answers 404. Both agents append the application name, so this one must too.
	if want := "/config/" + testApplication; path != want {
		t.Errorf("path = %q, want %q", path, want)
	}
	if !strings.HasPrefix(userAgent, "Config Agent,") {
		t.Errorf("user agent = %q, want the agent prefix", userAgent)
	}
}

func TestFetchRetriesTransportFailuresThenSucceeds(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&attempts, 1) < 3 {
			// A half-closed connection is the transport failure the agent
			// retries.
			hijacker, _ := w.(http.Hijacker)
			conn, _, err := hijacker.Hijack()
			if err == nil {
				_ = conn.Close()
			}
			return
		}
		_, _ = w.Write([]byte(`{"static":{"version":"7","config":[{"name":"n","content":"c"}]}}`))
	}))
	defer server.Close()

	var waits []time.Duration
	fetcher := Fetcher{
		Client: server.Client(),
		Retry:  Retry{Count: 5, Interval: 2 * time.Second},
		Sleep:  noSleep(&waits),
		Env:    podEnv(),
	}
	document, err := fetcher.Fetch(context.Background(), server.URL)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if document.Version != "7" {
		t.Errorf("version = %q", document.Version)
	}
	if got := atomic.LoadInt32(&attempts); got != 3 {
		t.Errorf("attempts = %d, want 3", got)
	}
	if len(waits) != 2 {
		t.Errorf("waits = %d, want 2 (one per retry)", len(waits))
	}
}

func TestFetchExhaustsTheRetryBudget(t *testing.T) {
	var attempts int32
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	address := listener.Addr().String()
	_ = listener.Close() // nothing listens there any more: connection refused

	var waits []time.Duration
	fetcher := Fetcher{
		Client: &http.Client{Timeout: time.Second},
		Retry:  Retry{Count: 2, Interval: time.Second},
		Sleep:  noSleep(&waits),
		Env:    podEnv(),
	}
	_, err = fetcher.Fetch(context.Background(), "http://"+address+"/config")
	if err == nil {
		t.Fatal("want an error")
	}
	if kind := kindOf(t, err); kind != KindUnavailable {
		t.Errorf("kind = %s, want %s", kind, KindUnavailable)
	}
	if !strings.Contains(err.Error(), "3 attempt") {
		t.Errorf("error %q must report the exhausted budget", err)
	}
	if len(waits) != 2 {
		t.Errorf("retries = %d, want the configured 2", len(waits))
	}
	if atomic.LoadInt32(&attempts) != 0 {
		t.Error("no server should have answered")
	}
}

func TestFetchDoesNotRetryNon2xx(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":"forbidden"}`))
	}))
	defer server.Close()

	var waits []time.Duration
	fetcher := Fetcher{Client: server.Client(), Retry: Retry{Count: 3, Interval: time.Second}, Sleep: noSleep(&waits), Env: podEnv()}
	_, err := fetcher.Fetch(context.Background(), server.URL)
	if kind := kindOf(t, err); kind != KindDocument {
		t.Fatalf("kind = %s, want %s", kind, KindDocument)
	}
	if got := atomic.LoadInt32(&attempts); got != 1 {
		t.Errorf("attempts = %d, want 1 (a status code does not heal)", got)
	}
	if !strings.Contains(err.Error(), "403") {
		t.Errorf("error %q must name the status", err)
	}
}

// The agents accept `statusCode >= 200 && statusCode <= 300`, and a 300 with no
// Location is answered, not followed; this port's first cut rejected it.
func TestFetchAcceptsTheAgentsStatusBound(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		w.WriteHeader(http.StatusMultipleChoices)
		_, _ = w.Write([]byte(`{"static":{"version":"9","config":[{"name":"n","content":"c"}]}}`))
	}))
	defer server.Close()

	fetcher := Fetcher{Client: server.Client(), Retry: Retry{Count: 2, Interval: time.Second}, Env: podEnv()}
	document, err := fetcher.Fetch(context.Background(), server.URL)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if document.Version != "9" {
		t.Errorf("version = %q, want 9", document.Version)
	}
	if got := atomic.LoadInt32(&attempts); got != 1 {
		t.Errorf("attempts = %d, want 1", got)
	}
}

// `json.Decoder` stops at the end of the value it decoded, so without an EOF check
// a document followed by anything else was accepted as that prefix.
func TestFetchRejectsContentAfterTheDocument(t *testing.T) {
	tests := map[string]string{
		"garbage":           `{"tokens":{"t":"x"}} trailing`,
		"a second document": `{"tokens":{"t":"x"}}{"tokens":{}}`,
	}
	for name, body := range tests {
		t.Run(name, func(t *testing.T) {
			var attempts int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&attempts, 1)
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()

			var waits []time.Duration
			fetcher := Fetcher{Client: server.Client(), Retry: Retry{Count: 2, Interval: time.Second}, Sleep: noSleep(&waits), Env: podEnv()}
			_, err := fetcher.Fetch(context.Background(), server.URL)
			if kind := kindOf(t, err); kind != KindDocument {
				t.Fatalf("kind = %s, want %s", kind, KindDocument)
			}
			if got := atomic.LoadInt32(&attempts); got != 1 {
				t.Errorf("attempts = %d, want 1 (a body does not heal)", got)
			}
		})
	}
}

// A truncated read of a huge answer used to surface as a JSON syntax error, which
// sent an operator looking for a malformed document instead of a wrong endpoint.
func TestFetchRejectsAnOversizedAnswer(t *testing.T) {
	oversized := bytes.Repeat([]byte(" "), int(maxDocumentBytes)+1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(oversized)
	}))
	defer server.Close()

	fetcher := Fetcher{Client: server.Client(), Retry: Retry{Count: 3, Interval: time.Second}, Env: podEnv()}
	_, err := fetcher.Fetch(context.Background(), server.URL)
	if kind := kindOf(t, err); kind != KindDocument {
		t.Fatalf("kind = %s, want %s", kind, KindDocument)
	}
	if !strings.Contains(err.Error(), "larger than") {
		t.Errorf("error %q must name the size limit", err)
	}
}

// Every client failure arrives wrapped in `*url.Error`, so the wrapper is not
// evidence of a transient fault: a rejected redirect or a malformed header would
// repeat verbatim and must not be reported as the service being unavailable.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func TestFetchDoesNotRetryDeterministicClientErrors(t *testing.T) {
	var calls int32
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt32(&calls, 1)
		return nil, errors.New("redirect policy rejected")
	})}

	var waits []time.Duration
	fetcher := Fetcher{Client: client, Retry: Retry{Count: 3, Interval: time.Second}, Sleep: noSleep(&waits), Env: podEnv()}
	_, err := fetcher.Fetch(context.Background(), "https://config.example")
	if kind := kindOf(t, err); kind != KindDocument {
		t.Fatalf("kind = %s, want %s (a deterministic failure is not availability)", kind, KindDocument)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Errorf("calls = %d, want 1", got)
	}
	if len(waits) != 0 {
		t.Errorf("waits = %v, want none", waits)
	}
}

// A service that accepts the connection and then answers nothing used to hold the
// attempt forever, so the retry budget never got a turn. The per-request deadline
// turns that into a timeout, which is retried.
func TestFetchSpendsTheBudgetOnAStalledAttempt(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		time.Sleep(200 * time.Millisecond)
		_, _ = w.Write([]byte(`{"tokens":{"t":"x"}}`))
	}))
	defer server.Close()

	var waits []time.Duration
	fetcher := Fetcher{
		Client: &http.Client{Timeout: 20 * time.Millisecond},
		Retry:  Retry{Count: 1, Interval: time.Second},
		Sleep:  noSleep(&waits),
		Env:    podEnv(),
	}
	_, err := fetcher.Fetch(context.Background(), server.URL)
	if kind := kindOf(t, err); kind != KindUnavailable {
		t.Fatalf("kind = %s, want %s (a stall is an availability failure)", kind, KindUnavailable)
	}
	if got := atomic.LoadInt32(&attempts); got != 2 {
		t.Errorf("attempts = %d, want 2 (the budget is spent)", got)
	}
	if len(waits) != 1 {
		t.Errorf("waits = %v, want one", waits)
	}
}

// A *net.OpError wraps every socket failure, permanent ones included. Permission
// denied on the socket does not heal, so retrying it would spend the whole budget
// and report an environment fault as the service being unavailable.
func TestFetchDoesNotRetryPermanentSocketErrors(t *testing.T) {
	var calls int32
	permanent := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.EACCES)}
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt32(&calls, 1)
		return nil, permanent
	})}

	var waits []time.Duration
	fetcher := Fetcher{Client: client, Retry: Retry{Count: 3, Interval: time.Second}, Sleep: noSleep(&waits), Env: podEnv()}
	_, err := fetcher.Fetch(context.Background(), "https://config.example")
	if kind := kindOf(t, err); kind != KindDocument {
		t.Fatalf("kind = %s, want %s (permission denied is not availability)", kind, KindDocument)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Errorf("calls = %d, want 1 (nothing about it heals)", got)
	}
	if len(waits) != 0 {
		t.Errorf("waits = %v, want none", waits)
	}
}

// The transient half of the same wrapper still retries, which is the case a
// refused connection exercises on both platforms.
func TestFetchRetriesATransientSocketError(t *testing.T) {
	var calls int32
	transient := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNRESET)}
	client := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if atomic.AddInt32(&calls, 1) == 1 {
			return nil, transient
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader(`{"tokens":{"t":{"k":"v"}}}`)),
			Header:     make(http.Header),
			Request:    request,
		}, nil
	})}

	var waits []time.Duration
	fetcher := Fetcher{Client: client, Retry: Retry{Count: 2, Interval: time.Second}, Sleep: noSleep(&waits), Env: podEnv()}
	document, err := fetcher.Fetch(context.Background(), "https://config.example")
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if len(document.Tokens) != 1 {
		t.Errorf("tokens = %v, want the answer from the second attempt", document.Tokens)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Errorf("calls = %d, want 2", got)
	}
}

// Neither agent bounds its requests; this port does, so no path can inherit the
// unbounded http.DefaultClient by omission.
func TestDefaultClientIsBounded(t *testing.T) {
	if got := defaultClient().Timeout; got != DefaultRequestTimeout {
		t.Errorf("DefaultClient timeout = %s, want %s", got, DefaultRequestTimeout)
	}
	if DefaultRequestTimeout <= 0 {
		t.Errorf("DefaultRequestTimeout = %s, want a positive deadline", DefaultRequestTimeout)
	}
}

func TestFetchRetriesServiceUnavailable(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&attempts, 1) == 1 {
			// A gateway in front of the config service answers 503 while it
			// rolls: the agent retries it (`loadAndRetryConfig`).
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte(`{"static":{"version":"8","config":[{"name":"n","content":"c"}]}}`))
	}))
	defer server.Close()

	var waits []time.Duration
	fetcher := Fetcher{
		Client: server.Client(),
		Retry:  Retry{Count: 2, Interval: time.Second},
		Sleep:  noSleep(&waits),
		Env:    podEnv(),
	}
	document, err := fetcher.Fetch(context.Background(), server.URL)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if document.Version != "8" {
		t.Errorf("version = %q, want the retried answer", document.Version)
	}
	if got := atomic.LoadInt32(&attempts); got != 2 {
		t.Errorf("attempts = %d, want 2", got)
	}
	if len(waits) != 1 {
		t.Errorf("waits = %d, want 1", len(waits))
	}
}

func TestFetchGivesUpOnAPersistentServiceUnavailable(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	var waits []time.Duration
	fetcher := Fetcher{
		Client: server.Client(),
		Retry:  Retry{Count: 2, Interval: time.Second},
		Sleep:  noSleep(&waits),
		Env:    podEnv(),
	}
	_, err := fetcher.Fetch(context.Background(), server.URL)
	// The service being down is an availability failure, not a document this
	// resolver cannot read: the two take different exit paths at startup.
	if kind := kindOf(t, err); kind != KindUnavailable {
		t.Fatalf("kind = %s, want %s", kind, KindUnavailable)
	}
	if got := atomic.LoadInt32(&attempts); got != 3 {
		t.Errorf("attempts = %d, want the whole budget of 3", got)
	}
	if len(waits) != 2 {
		t.Errorf("waits = %d, want 2", len(waits))
	}
}

func TestFetchRejectsUnusableAnswers(t *testing.T) {
	tests := map[string]string{
		// Neither half of the envelope: a misaddressed request, not a document.
		"no content":     `{"static":{"version":"1"}}`,
		"unnamed entry":  `{"static":{"version":"1","config":[{"content":"c"}]}}`,
		"not a document": `[]`,
		"not json":       `not json at all`,
	}
	for name, body := range tests {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()
			fetcher := Fetcher{Client: server.Client(), Retry: Retry{}, Env: podEnv()}
			_, err := fetcher.Fetch(context.Background(), server.URL)
			if kind := kindOf(t, err); kind != KindDocument {
				t.Errorf("kind = %s, want %s", kind, KindDocument)
			}
		})
	}
}

// Either half of the envelope is usable on its own: `processConfig` stores what
// the answer holds, so a credentials-only document (no static entries, no
// version) must load instead of ending startup.
func TestFetchAcceptsACredentialsOnlyAnswer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"tokens":{"mongo-token":{"hosts":{"a":"mongo-a"}}}}`))
	}))
	defer server.Close()

	fetcher := Fetcher{Client: server.Client(), Retry: Retry{}, Env: podEnv()}
	document, err := fetcher.Fetch(context.Background(), server.URL)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if len(document.Files) != 0 {
		t.Errorf("files = %+v, want none", document.Files)
	}
	if document.Tokens["mongo-token"] == nil {
		t.Errorf("tokens = %+v", document.Tokens)
	}
}

// The application name is half of the address, so a fetch without one must fail
// before a request is made rather than answer 404 from the config server.
func TestFetchNeedsTheApplicationName(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		_, _ = w.Write([]byte(`{"static":{"version":"1","config":[{"name":"n","content":"c"}]}}`))
	}))
	defer server.Close()

	fetcher := Fetcher{
		Client: server.Client(),
		Retry:  Retry{},
		Env:    envOf(map[string]string{"cms_pod_name": "  ", "HOSTNAME": ""}),
	}
	_, err := fetcher.Fetch(context.Background(), server.URL)
	if kind := kindOf(t, err); kind != KindDocument {
		t.Fatalf("kind = %s, want %s", kind, KindDocument)
	}
	if got := atomic.LoadInt32(&attempts); got != 0 {
		t.Errorf("attempts = %d, want 0 (the address is incomplete)", got)
	}
}

func TestFetchHonoursCancellationDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	fetcher := Fetcher{
		Retry: Retry{Count: 5, Interval: time.Hour},
		Sleep: func(ctx context.Context, _ time.Duration) error { cancel(); return ctx.Err() },
		Env:   podEnv(),
	}
	_, err := fetcher.Fetch(ctx, "http://127.0.0.1:1/config")
	if err == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want a cancellation", err)
	}
}

func TestRetryBudgetFromEnv(t *testing.T) {
	budget := RetryFromEnv(envOf(map[string]string{
		"CONFIG_SERVER_RETRY_COUNT":  "4",
		"CONFIG_SERVER_RETRY_SECOND": "2",
	}))
	if budget.Count != 4 || budget.Interval != 2*time.Second {
		t.Errorf("budget = %+v", budget)
	}

	// A value that does not parse keeps the default instead of becoming
	// unbounded.
	def := RetryFromEnv(envOf(map[string]string{
		"CONFIG_SERVER_RETRY_COUNT":  "many",
		"CONFIG_SERVER_RETRY_SECOND": "0",
	}))
	if def.Count != DefaultRetryCount || def.Interval != DefaultRetryInterval {
		t.Errorf("default budget = %+v", def)
	}
	if got := UpdateIntervalFromEnv(envOf(map[string]string{"CONFIG_SERVER_UPDATE_INTERVAL_SECOND": "15"})); got != 15*time.Second {
		t.Errorf("update interval = %s", got)
	}
}

func TestHostOfDropsPathAndQuery(t *testing.T) {
	if got, want := hostOf("https://cms.example.com/config?token=secret-value"), "https://cms.example.com"; got != want {
		t.Errorf("host = %q, want %q", got, want)
	}
	if got := hostOf("://broken"); got != "config service" {
		t.Errorf("host = %q", got)
	}
}
