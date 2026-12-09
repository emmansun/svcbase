package cmsconfig

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Environment variables the agent reads for the fetch budget and the endpoint.
const (
	envRetryCount    = "CONFIG_SERVER_RETRY_COUNT"
	envRetrySecond   = "CONFIG_SERVER_RETRY_SECOND"
	envOverridePort  = "CONFIG_SERVER_OVERRIDE_PORT"
	envUpdateSeconds = "CONFIG_SERVER_UPDATE_INTERVAL_SECOND"
)

// Defaults applied when the deployment sets nothing. The retry budget is small
// on purpose: a startup that cannot reach the config service must fail inside
// the platform's startup probe window, not hang until the pod is killed.
const (
	DefaultRetryCount           = 3
	DefaultRetryInterval        = 5 * time.Second
	DefaultUpdateInterval       = 60 * time.Second
	maxDocumentBytes      int64 = 16 << 20
)

// DefaultRequestTimeout bounds one request: one token acquisition or one fetch
// attempt. Neither agent sets one — axios and the Java client both wait forever —
// so a config service that accepts the connection and then answers nothing held
// the process until the platform killed it, and the retry budget never got its
// turn because no attempt ever failed. Ten seconds keeps the worst case
// (token + four attempts + three intervals) inside the manifest's 180-second app
// timeout, and a stalled attempt is now a retryable timeout rather than a hang.
const DefaultRequestTimeout = 10 * time.Second

// defaultClient is the client used when a caller passes none. It is bounded, so
// no path can reach an unbounded http.DefaultClient by omission.
func defaultClient() *http.Client { return &http.Client{Timeout: DefaultRequestTimeout} }

// userAgent names this client to the config service. Both agents send one
// (`Config Agent,<artifact>:<version>,Java:<version>` / `...,Node.js:<version>`),
// so a request log on the platform side can tell the port from them.
const userAgent = "Config Agent," + ProtocolVersion + ",Go"

// Retry is the bounded fetch budget.
type Retry struct {
	Count    int
	Interval time.Duration
}

// RetryFromEnv reads the agent's retry variables, falling back to the defaults.
// A value that does not parse keeps the default rather than becoming zero: an
// unbounded loop is the failure this budget exists to prevent.
func RetryFromEnv(env Env) Retry {
	if env == nil {
		env = OSEnv
	}
	budget := Retry{Count: DefaultRetryCount, Interval: DefaultRetryInterval}
	if raw, ok := env(envRetryCount); ok {
		if count, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil && count >= 0 {
			budget.Count = count
		}
	}
	if raw, ok := env(envRetrySecond); ok {
		if seconds, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil && seconds > 0 {
			budget.Interval = time.Duration(seconds) * time.Second
		}
	}
	return budget
}

// UpdateIntervalFromEnv reads the reload interval.
func UpdateIntervalFromEnv(env Env) time.Duration {
	if env == nil {
		env = OSEnv
	}
	if raw, ok := env(envUpdateSeconds); ok {
		if seconds, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil && seconds > 0 {
			return time.Duration(seconds) * time.Second
		}
	}
	return DefaultUpdateInterval
}

// File is one entry of the configuration document: a name and its content
// verbatim. The agent stores the content as the property value for that name;
// it does not parse it, and neither does this resolver, because parsing it would
// change what a key resolves to.
type File struct {
	Name    string
	Content string
}

// Document is one answer from the config service. `Files` is the static-config
// half and `Tokens` the credential half: an instance descriptor that carries a
// `token` names an entry of `Tokens` instead of carrying credentials itself.
type Document struct {
	Version string
	Files   []File
	Tokens  map[string]any
}

// rawDocument is the wire shape: the static configuration files under `static`
// (`version` plus a `config` array of `{name, content}`) and the credentials
// under `tokens`.
//
// The envelope is nested, and both agents read it that way:
// `AbstractCloudConfigHandler.processConfig` in the Java jar calls
// `response.getAsJsonObject("static").getAsJsonArray("config")` and takes the
// version from the same object, and the Node handler assigns
// `static.config` / `static.version`. There is no top-level `config`.
type rawDocument struct {
	Static rawStatic      `json:"static"`
	Tokens map[string]any `json:"tokens"`
}

// rawStatic is the `static` object of the envelope.
type rawStatic struct {
	Version string    `json:"version"`
	Config  []rawFile `json:"config"`
}

// rawFile is one static configuration entry: a file name and its content, which
// is stored verbatim.
type rawFile struct {
	Name    string `json:"name"`
	Content string `json:"content"`
}

// Fetcher reads the configuration document. TLS verification is on: the Java
// agent trusts every certificate (TrustAllStrategy + NoopHostnameVerifier), which
// this port does not reproduce — see design.md.
type Fetcher struct {
	Client   *http.Client
	Retry    Retry
	Token    TokenSource
	Sleep    func(ctx context.Context, d time.Duration) error
	Scrubber *Scrubber
	// Env reads the port override; nil means the process environment.
	Env Env
}

// Fetch retrieves configURI, retrying only failures that can heal on their own.
// A non-2xx answer is not retried: the same request against the same endpoint
// returns the same status, so retrying only delays a credential or routing fault.
func (f Fetcher) Fetch(ctx context.Context, configURI string) (Document, error) {
	if f.Retry.Count < 0 {
		f.Retry.Count = 0
	}
	if f.Sleep == nil {
		f.Sleep = sleepContext
	}
	client := f.Client
	if client == nil {
		client = defaultClient()
	}

	attempts := f.Retry.Count + 1
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		document, err := f.fetchOnce(ctx, client, configURI)
		if err == nil {
			return document, nil
		}
		var failure *Error
		if errors.As(err, &failure) && failure.Kind != KindUnavailable {
			return Document{}, err
		}
		lastErr = err
		if attempt == attempts {
			break
		}
		if err := f.Sleep(ctx, f.Retry.Interval); err != nil {
			return Document{}, fail(KindUnavailable, "fetch config", hostOf(configURI), err)
		}
	}
	return Document{}, fail(KindUnavailable, "fetch config", hostOf(configURI),
		fmt.Errorf("gave up after %d attempt(s): %w", attempts, lastErr))
}

func (f Fetcher) fetchOnce(ctx context.Context, client *http.Client, configURI string) (Document, error) {
	endpoint, err := configEndpoint(configURI, f.Env)
	if err != nil {
		return Document{}, fail(KindDocument, "config_uri", hostOf(configURI), err)
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return Document{}, fail(KindDocument, "config_uri", hostOf(configURI), f.Scrubber.Error(err))
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", userAgent)
	if f.Token != nil {
		token, err := f.Token.Token(ctx)
		if err != nil {
			return Document{}, err
		}
		request.Header.Set("Authorization", "Bearer "+token)
	}

	response, err := client.Do(request)
	if err != nil {
		if isRetryable(err) {
			return Document{}, fail(KindUnavailable, "fetch config", hostOf(configURI), f.Scrubber.Error(err))
		}
		return Document{}, fail(KindDocument, "fetch config", hostOf(configURI), f.Scrubber.Error(err))
	}
	defer func() { _ = response.Body.Close() }()

	// The agents accept 200 through 300 inclusive (`statusCode >= 200 &&
	// statusCode <= 300`), and neither reads the body of a 300. A 503 is the one
	// status they retry — `K8sConfigHandler.loadAndRetryConfig` lists it beside
	// ECONNREFUSED/ECONNRESET/ENOTFOUND — so it is classified as unavailable and
	// spends the retry budget; every other status is a request the next attempt
	// would repeat verbatim. The status is settled before the body is read, so a
	// refusal is reported as itself and not as whatever its body looks like.
	switch {
	case response.StatusCode == http.StatusServiceUnavailable:
		return Document{}, fail(KindUnavailable, "fetch config", hostOf(configURI),
			fmt.Errorf("config service answered %d", response.StatusCode))
	case response.StatusCode < 200 || response.StatusCode > 300:
		return Document{}, fail(KindDocument, "fetch config", hostOf(configURI),
			fmt.Errorf("config service answered %d", response.StatusCode))
	}

	body, err := io.ReadAll(io.LimitReader(response.Body, maxDocumentBytes+1))
	if err != nil {
		return Document{}, fail(KindUnavailable, "read config", hostOf(configURI), f.Scrubber.Error(err))
	}
	// One byte past the limit is read so an oversized answer is named as such
	// instead of surfacing as a truncated, and therefore mystifying, JSON error.
	if int64(len(body)) > maxDocumentBytes {
		return Document{}, fail(KindDocument, "read config", hostOf(configURI),
			fmt.Errorf("answer larger than %d bytes", maxDocumentBytes))
	}

	var raw rawDocument
	decoder := json.NewDecoder(bytes.NewReader(body))
	// Numbers stay json.Number, so a token payload that carries a port is not
	// rendered in scientific notation.
	decoder.UseNumber()
	if err := decoder.Decode(&raw); err != nil {
		return Document{}, fail(KindDocument, "parse config", hostOf(configURI), f.Scrubber.Error(err))
	}
	// One value, and the body must end there: accepting the first value and
	// ignoring the rest would hide a misaddressed answer behind its own prefix.
	if err := requireEOF(decoder); err != nil {
		return Document{}, fail(KindDocument, "parse config", hostOf(configURI), err)
	}
	// Either half may be absent: `processConfig` stores whatever the answer holds,
	// so a credentials-only answer (no static entries, no version) is usable, and
	// so is a static-only one. An answer with neither half is a misaddressed
	// request rather than a configuration, and it is the case a silent empty view
	// would hide.
	if len(raw.Static.Config) == 0 && len(raw.Tokens) == 0 {
		return Document{}, fail(KindDocument, "parse config", hostOf(configURI),
			fmt.Errorf("the answer carries neither static config entries nor token credentials"))
	}

	document := Document{Version: raw.Static.Version, Files: make([]File, 0, len(raw.Static.Config)), Tokens: raw.Tokens}
	for _, entry := range raw.Static.Config {
		name := strings.TrimSpace(entry.Name)
		if name == "" {
			return Document{}, fail(KindDocument, "parse config", hostOf(configURI), fmt.Errorf("config entry without a name"))
		}
		document.Files = append(document.Files, File{Name: name, Content: entry.Content})
	}
	return document, nil
}

// applyOverridePort rewrites the port the agent lets a deployment force. It is
// applied after the application name is appended, in the order the handler uses.
func applyOverridePort(parsed *url.URL, env Env) (string, error) {
	if env == nil {
		env = OSEnv
	}
	override, ok := env(envOverridePort)
	if !ok || strings.TrimSpace(override) == "" {
		return parsed.String(), nil
	}
	if _, err := strconv.Atoi(strings.TrimSpace(override)); err != nil {
		return "", fmt.Errorf("%s is not a port number", envOverridePort)
	}
	parsed.Host = net.JoinHostPort(strings.TrimSpace(parsed.Hostname()), strings.TrimSpace(override))
	return parsed.String(), nil
}

// requireEOF rejects a body that holds anything after the first JSON value.
// `json.Decoder` stops at the end of the value it decoded, so without this check
// a document followed by garbage, or by a second document, would be accepted.
func requireEOF(decoder *json.Decoder) error {
	var extra json.RawMessage
	switch err := decoder.Decode(&extra); {
	case errors.Is(err, io.EOF):
		return nil
	case err != nil:
		return fmt.Errorf("trailing data after the document: %v", err)
	default:
		return fmt.Errorf("the answer carries more than one JSON value")
	}
}

// Windows reports socket failures as `WSA*` codes, and the POSIX names in
// `syscall` there are invented values that never equal them: a refused connect
// surfaces as errno 10061, which `errors.Is(err, syscall.ECONNREFUSED)` does not
// match. The numeric codes are therefore listed beside the portable comparison,
// so one rule covers both platforms without build tags.
const (
	wsaECONNREFUSED = 10061
	wsaECONNRESET   = 10054
	wsaETIMEDOUT    = 10060
	wsaENETUNREACH  = 10051
	wsaEHOSTUNREACH = 10065
)

// isTransientSocketError reports whether the socket-level failure is one that can
// heal: a refused or reset connection, a broken pipe, a timeout the socket layer
// reported, or an unreachable network. A permanent one — permission denied on the
// socket, an unsupported address family — is a configuration or environment
// fault, and repeating it would spend the whole budget only to report the config
// service as unavailable.
func isTransientSocketError(err error) bool {
	if errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ETIMEDOUT) {
		return true
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		switch int(errno) {
		case wsaECONNREFUSED, wsaECONNRESET, wsaETIMEDOUT, wsaENETUNREACH, wsaEHOSTUNREACH:
			return true
		}
	}
	return false
}

// isRetryable reports whether the transport failure is one the agent retries:
// name resolution, connection establishment/reset, a timeout, or EOF where an
// answer was promised — `loadAndRetryConfig`'s ECONNREFUSED/ECONNRESET/ENOTFOUND
// list, plus the deadline this client adds. Anything else is a configuration
// defect. `*url.Error` is not evidence on its own: every client error is wrapped
// in one, including a redirect policy rejection or a malformed header, which the
// next attempt would repeat verbatim and which must not be reported as an
// availability failure. Neither is `*net.OpError` evidence on its own: it wraps
// every socket failure, including the permanent ones.
func isRetryable(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	// A connection closed mid-answer: the peer spoke and then stopped, which is
	// the Node client's ECONNRESET.
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	return isTransientSocketError(err)
}

// sleepContext waits, and gives up when the request context ends so shutdown is
// never delayed by the retry budget.
func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// hostOf renders the endpoint for a diagnostic: scheme and host only, never a
// path or a query that could carry a token.
func hostOf(rawURI string) string {
	parsed, err := url.Parse(rawURI)
	if err != nil || parsed.Host == "" {
		return "config service"
	}
	return parsed.Scheme + "://" + parsed.Host
}
