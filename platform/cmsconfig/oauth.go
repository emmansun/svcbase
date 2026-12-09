package cmsconfig

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Descriptor fields the OAuth description uses, taken from the
// AzureADHandler/KeycloakHandler class constants.
const (
	fieldOAuthType         = "oauth_type"
	fieldAuthenticationURI = "authentication_uri"
	fieldClientID          = "client_id"
	fieldClientPassword    = "client_password"
	fieldClientSecret      = "client_secret"
	fieldRealm             = "realm"
	fieldTokenURI          = "token_uri"
	fieldScope             = "scope"
)

// OAuth types the agent implements. Anything else is a credential defect rather
// than something to guess at, while an absent type is not a defect: `OAuthUtil`
// registers KeycloakHandler under `keycloak` **and** under `default`, which is the
// handler it falls back to when the descriptor names no type.
const (
	oauthAzureAD  = "azure-ad"
	oauthKeycloak = "keycloak"
)

// expirySkew renews a token a little before it expires, so a fetch never fails
// on a token that expired in flight.
const expirySkew = time.Minute

// defaultTokenTTL applies when the token endpoint reports no usable lifetime.
const defaultTokenTTL = 5 * time.Minute

// TokenSource yields a bearer token for the config service.
type TokenSource interface {
	// Token returns a usable token, acquiring a new one only when the cached
	// token is absent or about to expire.
	Token(ctx context.Context) (string, error)
}

// clientCredentials is the descriptor-driven token source. The token is held in
// memory and never rendered: there is deliberately no String method.
type clientCredentials struct {
	endpoint     string
	form         url.Values
	client       *http.Client
	now          func() time.Time
	scrubber     *Scrubber
	instanceName string

	mu     sync.Mutex
	token  string
	expiry time.Time
}

// NewTokenSource builds the token source described by the config-service
// descriptor. `oauth_type` selects the flow; both flows are a client-credential
// grant, they differ only in the endpoint shape and the form fields.
func NewTokenSource(descriptor Descriptor, client *http.Client, now func() time.Time) (TokenSource, error) {
	if now == nil {
		now = time.Now
	}
	if client == nil {
		client = defaultClient()
	}
	oauthType, _ := descriptor.Field(fieldOAuthType)
	if strings.TrimSpace(oauthType) == "" {
		oauthType = oauthKeycloak
	}
	authURI, err := descriptor.RequiredField(fieldAuthenticationURI)
	if err != nil {
		return nil, err
	}
	clientID, err := descriptor.RequiredField(fieldClientID)
	if err != nil {
		return nil, err
	}
	secret, ok := descriptor.Field(fieldClientPassword)
	if !ok {
		secret, ok = descriptor.Field(fieldClientSecret)
	}
	if !ok {
		return nil, fail(KindCredentials, "descriptor", descriptor.Name+"."+fieldClientPassword, nil)
	}

	source := &clientCredentials{
		client:       client,
		now:          now,
		instanceName: descriptor.Name,
		scrubber:     NewScrubber(secret),
		form: url.Values{
			"grant_type":    {"client_credentials"},
			"client_id":     {clientID},
			"client_secret": {secret},
		},
	}

	switch strings.ToLower(strings.TrimSpace(oauthType)) {
	case oauthAzureAD:
		source.endpoint = tokenEndpoint(descriptor, authURI, "/oauth2/v2.0/token")
		if _, ok := descriptor.Field(fieldScope); !ok {
			// MSAL asks for `<clientId>/.default`: the resource is the client
			// registration, which is what both agents concatenate.
			source.form.Set("scope", clientID+"/.default")
		}
	case oauthKeycloak:
		endpoint, err := keycloakEndpoint(descriptor, authURI)
		if err != nil {
			return nil, err
		}
		source.endpoint = endpoint
	default:
		return nil, fail(KindCredentials, "descriptor", descriptor.Name+"."+fieldOAuthType,
			fmt.Errorf("unsupported oauth_type"))
	}

	if _, err := url.Parse(source.endpoint); err != nil {
		return nil, fail(KindCredentials, "descriptor", descriptor.Name+"."+fieldAuthenticationURI, err)
	}
	return source, nil
}

// keycloakEndpoint builds the token endpoint the way `KeycloakHandler` does: the
// scheme and authority of `authentication_uri` with the whole path replaced by
// `/auth/realms/<realm>/protocol/openid-connect/token`. Replacing rather than
// appending is what keeps an `authentication_uri` that already ends in `/auth`
// from producing `/auth/auth/realms/...`. An explicit `token_uri` wins.
func keycloakEndpoint(descriptor Descriptor, authURI string) (string, error) {
	if explicit, ok := descriptor.Field(fieldTokenURI); ok {
		return explicit, nil
	}
	realm, ok := descriptor.Field(fieldRealm)
	if !ok {
		return "", fail(KindCredentials, "descriptor", descriptor.Name+"."+fieldRealm, nil)
	}
	parsed, err := url.Parse(authURI)
	if err != nil {
		return "", fail(KindCredentials, "descriptor", descriptor.Name+"."+fieldAuthenticationURI, err)
	}
	parsed.Path = "/auth/realms/" + realm + "/protocol/openid-connect/token"
	parsed.RawQuery, parsed.Fragment = "", ""
	return parsed.String(), nil
}

// tokenEndpoint prefers an explicit `token_uri`, then the authentication URI,
// appending suffix only when the URI does not already name a token endpoint.
func tokenEndpoint(descriptor Descriptor, authURI, suffix string) string {
	if explicit, ok := descriptor.Field(fieldTokenURI); ok {
		return explicit
	}
	trimmed := strings.TrimSuffix(authURI, "/")
	if suffix == "" || strings.HasSuffix(trimmed, suffix) {
		return trimmed
	}
	return trimmed + suffix
}

// Token implements TokenSource.
func (c *clientCredentials) Token(ctx context.Context) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.token != "" && c.now().Before(c.expiry) {
		return c.token, nil
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, strings.NewReader(c.form.Encode()))
	if err != nil {
		return "", fail(KindCredentials, "token request", c.instanceName, c.scrubber.Error(err))
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	request.Header.Set("Accept", "application/json")

	response, err := c.client.Do(request)
	if err != nil {
		return "", fail(KindUnavailable, "token request", c.instanceName, c.scrubber.Error(err))
	}
	defer func() { _ = response.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		// The server answered, so the request itself was accepted; a body that
		// breaks mid-read is a dropped connection. Reporting it as a credential
		// failure would spend the retry budget on a transport fault, which is
		// what fetchOnce does for its own body read.
		return "", fail(KindUnavailable, "token response", c.instanceName, c.scrubber.Error(err))
	}
	if response.StatusCode != http.StatusOK {
		// The status is diagnostic; the body may echo a credential, so it is
		// not included.
		status := fmt.Errorf("oauth server answered %d", response.StatusCode)
		// A token service that answers 5xx or 429 is briefly unavailable - a
		// rolling restart, a load balancer with no backend, a rate limiter -
		// and says nothing about the credential. It is classified as
		// unavailable for the same reason fetchOnce retries a 503 from the
		// config endpoint: the fetch's retry gate retries only that kind, so
		// the other classification would spend the budget on a condition that
		// clears by itself and would send an operator looking for a password
		// that was never wrong. The remaining non-200 statuses answer about
		// the request itself: 400 for a grant the server refused, 401 and 403
		// for a client it did not accept.
		if response.StatusCode >= 500 || response.StatusCode == http.StatusTooManyRequests {
			return "", fail(KindUnavailable, "token response", c.instanceName, status)
		}
		return "", fail(KindCredentials, "token response", c.instanceName, status)
	}

	var payload struct {
		AccessToken string      `json:"access_token"`
		ExpiresIn   json.Number `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", fail(KindCredentials, "token response", c.instanceName, c.scrubber.Error(err))
	}
	if payload.AccessToken == "" {
		return "", fail(KindCredentials, "token response", c.instanceName, fmt.Errorf("no access_token in the answer"))
	}

	ttl := defaultTokenTTL
	if seconds, err := strconv.Atoi(payload.ExpiresIn.String()); err == nil && seconds > 0 {
		ttl = time.Duration(seconds) * time.Second
	}
	if ttl > expirySkew {
		ttl -= expirySkew
	}

	c.token = payload.AccessToken
	c.expiry = c.now().Add(ttl)
	return c.token, nil
}
