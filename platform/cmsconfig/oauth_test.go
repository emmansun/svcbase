package cmsconfig

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTokenSourceKeycloak(t *testing.T) {
	var calls int32
	var seen url.Values
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		if want := "/auth/realms/cms/protocol/openid-connect/token"; r.URL.Path != want {
			t.Errorf("path = %s, want %s", r.URL.Path, want)
		}
		if err := r.ParseForm(); err != nil {
			t.Errorf("parse form: %v", err)
		}
		seen = r.PostForm
		_, _ = w.Write([]byte(`{"access_token":"keycloak-token-value","expires_in":3600}`))
	}))
	defer server.Close()

	descriptor := Descriptor{Name: "config-service", Fields: map[string]any{
		"oauth_type":         "keycloak",
		"authentication_uri": server.URL,
		"realm":              "cms",
		"client_id":          "svc-client",
		"client_password":    "keycloak-client-secret",
	}}

	source, err := NewTokenSource(descriptor, server.Client(), nil)
	if err != nil {
		t.Fatalf("NewTokenSource: %v", err)
	}
	token, err := source.Token(context.Background())
	if err != nil {
		t.Fatalf("Token: %v", err)
	}
	if token != "keycloak-token-value" {
		t.Fatalf("token = %q", token)
	}
	for key, want := range map[string]string{
		"grant_type":    "client_credentials",
		"client_id":     "svc-client",
		"client_secret": "keycloak-client-secret",
	} {
		if got := seen.Get(key); got != want {
			t.Errorf("form %s = %q, want %q", key, got, want)
		}
	}

	// A second call within the lifetime must reuse the token: the config service
	// is polled by reload, and every poll must not become an OAuth round trip.
	if _, err := source.Token(context.Background()); err != nil {
		t.Fatalf("second Token: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Errorf("oauth calls = %d, want 1 (token reuse)", got)
	}
}

func TestTokenSourceAzureAD(t *testing.T) {
	var seen url.Values
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if want := "/tenant/oauth2/v2.0/token"; r.URL.Path != want {
			t.Errorf("path = %s, want %s", r.URL.Path, want)
		}
		if err := r.ParseForm(); err != nil {
			t.Errorf("parse form: %v", err)
		}
		seen = r.PostForm
		_, _ = w.Write([]byte(`{"access_token":"azure-token-value","expires_in":3600}`))
	}))
	defer server.Close()

	descriptor := Descriptor{Name: "config-service", Fields: map[string]any{
		"oauth_type":         "azure-ad",
		"authentication_uri": server.URL + "/tenant",
		"client_id":          "app-id",
		"client_secret":      "azure-client-secret",
	}}

	source, err := NewTokenSource(descriptor, server.Client(), nil)
	if err != nil {
		t.Fatalf("NewTokenSource: %v", err)
	}
	if _, err := source.Token(context.Background()); err != nil {
		t.Fatalf("Token: %v", err)
	}
	// MSAL scopes the resource to the client registration itself
	// (`<clientId>/.default`), not to the authority it talks to.
	if got, want := seen.Get("scope"), "app-id/.default"; got != want {
		t.Errorf("scope = %q, want %q", got, want)
	}
}

// An absent oauth_type is not a defect: OAuthUtil registers KeycloakHandler under
// `default` as well as under `keycloak`, and a descriptor that names no type gets
// that fallback.
func TestTokenSourceWithoutOAuthTypeFallsBackToKeycloak(t *testing.T) {
	var path string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		_, _ = w.Write([]byte(`{"access_token":"fallback-token","expires_in":3600}`))
	}))
	defer server.Close()

	descriptor := Descriptor{Name: "config-service", Fields: map[string]any{
		"authentication_uri": server.URL,
		"realm":              "cms",
		"client_id":          "svc-client",
		"client_password":    "client-secret-value",
	}}
	source, err := NewTokenSource(descriptor, server.Client(), nil)
	if err != nil {
		t.Fatalf("NewTokenSource: %v", err)
	}
	token, err := source.Token(context.Background())
	if err != nil {
		t.Fatalf("Token: %v", err)
	}
	if token != "fallback-token" {
		t.Errorf("token = %q", token)
	}
	if want := "/auth/realms/cms/protocol/openid-connect/token"; path != want {
		t.Errorf("path = %q, want %q", path, want)
	}
}

func TestTokenSourceRenewsAfterExpiry(t *testing.T) {
	var calls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		_, _ = w.Write([]byte(`{"access_token":"short-lived-token","expires_in":120}`))
	}))
	defer server.Close()

	now := time.Unix(1_700_000_000, 0)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}

	descriptor := Descriptor{Name: "config-service", Fields: map[string]any{
		"oauth_type":         "keycloak",
		"authentication_uri": server.URL,
		"realm":              "cms",
		"client_id":          "svc-client",
		"client_password":    "keycloak-client-secret",
	}}
	source, err := NewTokenSource(descriptor, server.Client(), clock)
	if err != nil {
		t.Fatalf("NewTokenSource: %v", err)
	}
	if _, err := source.Token(context.Background()); err != nil {
		t.Fatalf("Token: %v", err)
	}

	// expires_in 120 s minus the 60 s skew leaves a 60 s window.
	mu.Lock()
	now = now.Add(61 * time.Second)
	mu.Unlock()
	if _, err := source.Token(context.Background()); err != nil {
		t.Fatalf("Token after expiry: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Errorf("oauth calls = %d, want 2 (one renewal)", got)
	}
}

func TestTokenSourceFailuresCarryNoSecret(t *testing.T) {
	const secret = "rejected-client-secret"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"invalid_client","echo":"` + secret + `"}`))
	}))
	defer server.Close()

	descriptor := Descriptor{Name: "config-service", Fields: map[string]any{
		"oauth_type":         "keycloak",
		"authentication_uri": server.URL,
		"realm":              "cms",
		"client_id":          "svc-client",
		"client_password":    secret,
	}}
	source, err := NewTokenSource(descriptor, server.Client(), nil)
	if err != nil {
		t.Fatalf("NewTokenSource: %v", err)
	}
	_, err = source.Token(context.Background())
	if err == nil {
		t.Fatal("want an error for a rejected credential")
	}
	if kind := kindOf(t, err); kind != KindCredentials {
		t.Errorf("kind = %s, want %s", kind, KindCredentials)
	}
	if strings.Contains(err.Error(), secret) {
		t.Errorf("error %q discloses the client secret", err)
	}
}

// A token service that is briefly unavailable must not be reported as a
// credential failure. The fetch's retry gate retries only KindUnavailable, so
// the other classification ends the budget on a condition that says nothing
// about the client - and sends an operator looking for a password that was
// never wrong.
func TestTokenSourceSeparatesAnUnavailableServerFromABadCredential(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   Kind
	}{
		{http.StatusServiceUnavailable, KindUnavailable},
		{http.StatusBadGateway, KindUnavailable},
		{http.StatusGatewayTimeout, KindUnavailable},
		{http.StatusTooManyRequests, KindUnavailable},
		{http.StatusUnauthorized, KindCredentials},
		{http.StatusForbidden, KindCredentials},
		{http.StatusBadRequest, KindCredentials},
	} {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
			}))
			defer server.Close()

			descriptor := Descriptor{Name: "config-service", Fields: map[string]any{
				"oauth_type":         "keycloak",
				"authentication_uri": server.URL,
				"realm":              "cms",
				"client_id":          "svc-client",
				"client_password":    "client-secret-value",
			}}
			source, err := NewTokenSource(descriptor, server.Client(), nil)
			if err != nil {
				t.Fatalf("NewTokenSource: %v", err)
			}
			_, err = source.Token(context.Background())
			if kind := kindOf(t, err); kind != tc.want {
				t.Errorf("status %d: kind = %s, want %s", tc.status, kind, tc.want)
			}
		})
	}
}

// A body that breaks mid-read arrives after the server accepted the request -
// the status line and headers are already in - so it describes a transport
// fault, not a rejected client. It takes the same kind as a 5xx, which is what
// fetchOnce gives its own body read.
func TestTokenSourceTreatsABrokenBodyAsUnavailable(t *testing.T) {
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(brokenReader{}),
		}, nil
	})}
	descriptor := Descriptor{Name: "config-service", Fields: map[string]any{
		"oauth_type":         "keycloak",
		"authentication_uri": "https://auth.example",
		"realm":              "cms",
		"client_id":          "svc-client",
		"client_password":    "client-secret-value",
	}}
	source, err := NewTokenSource(descriptor, client, nil)
	if err != nil {
		t.Fatalf("NewTokenSource: %v", err)
	}
	_, err = source.Token(context.Background())
	if kind := kindOf(t, err); kind != KindUnavailable {
		t.Errorf("kind = %s, want %s", kind, KindUnavailable)
	}
}

// brokenReader fails every read, which is what a connection dropped mid-body
// looks like to io.ReadAll.
type brokenReader struct{}

func (brokenReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestTokenSourceRejectsUnknownOAuthType(t *testing.T) {
	descriptor := Descriptor{Name: "config-service", Fields: map[string]any{
		"oauth_type":         "saml",
		"authentication_uri": "https://example.invalid",
		"client_id":          "id",
		"client_password":    "password-value",
	}}
	if _, err := NewTokenSource(descriptor, nil, nil); kindOf(t, err) != KindCredentials {
		t.Errorf("want a credentials failure, got %v", err)
	}
}

// A token request is bounded like a fetch. Neither agent sets a timeout, and a
// token service that answers nothing held startup until the platform killed the
// pod, because no attempt ever failed and the retry budget never got a turn.
func TestTokenSourceBoundsItsRequests(t *testing.T) {
	descriptor := Descriptor{Name: "config-service", Fields: map[string]any{
		"oauth_type":         "keycloak",
		"authentication_uri": "https://auth.example",
		"realm":              "cms",
		"client_id":          "svc-client",
		"client_password":    "client-secret-value",
	}}
	source, err := NewTokenSource(descriptor, nil, nil)
	if err != nil {
		t.Fatalf("NewTokenSource: %v", err)
	}
	credentials, ok := source.(*clientCredentials)
	if !ok {
		t.Fatalf("source = %T, want *clientCredentials", source)
	}
	if got := credentials.client.Timeout; got != DefaultRequestTimeout {
		t.Errorf("timeout = %s, want %s", got, DefaultRequestTimeout)
	}
}
