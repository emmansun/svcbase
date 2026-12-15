// Package cmsconfig reads the configuration a service is bound to from the CMS
// config-agent, without the Java agent.
//
// It reproduces the protocol of `config-agent` 3.0.5 (core) and 3.1.4
// (autoconfigure): detect the runtime mode, read the bound service instance
// descriptors, obtain a client-credential token, fetch the configuration
// document from `<config_uri>/<application>`, flatten the instance credentials to
// `<instance>.<key>`, expand `${...}` references, and keep the result in an
// immutable snapshot that a version check can swap. A local mode reads the same
// view from files instead of the network.
//
// The Java agent inserts that view as the first Spring property source named
// `service-instances`; here the snapshot is offered through Value, so
// the consuming service keeps ownership of types, defaults and fail-fast
// validation. Values live in memory only: the Java agent writes the document to
// /etc, this package deliberately does not.
package cmsconfig

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"
)

// FieldConfigURI is the config-service descriptor field that names the document
// endpoint.
const FieldConfigURI = "config_uri"

// ProtocolVersion names the agent release whose protocol this package
// reproduces. It is recorded in the parity diagnostic so a fixture states which
// agent produced the shape it was captured from.
const ProtocolVersion = "config-agent-3.0.5"

// Env looks up an environment variable; os.LookupEnv satisfies it. Tests pass a
// map-backed function so no process environment is touched.
type Env func(key string) (string, bool)

// OSEnv reads the process environment.
func OSEnv(key string) (string, bool) { return os.LookupEnv(key) }

// Values is a resolved property view keyed by dotted property name.
type Values map[string]string

// Kind classifies a resolution failure so a startup log can distinguish "the
// descriptor mount is missing" from "the credentials were rejected" without
// unpacking wrapped errors.
type Kind string

const (
	// KindDescriptor means the instance descriptors could not be read or parsed.
	KindDescriptor Kind = "descriptor"
	// KindCredentials means a descriptor is incomplete or the OAuth server
	// rejected the client credentials.
	KindCredentials Kind = "credentials"
	// KindUnavailable means the config service could not be reached within the
	// retry budget.
	KindUnavailable Kind = "unavailable"
	// KindDocument means the config service answered with something this
	// resolver cannot use.
	KindDocument Kind = "document"
	// KindMissing means a value references a key that resolved to nothing.
	KindMissing Kind = "missing-key"
	// KindLocal means the local-file source could not be read or parsed.
	KindLocal Kind = "local"
	// KindDiagnostic means a parity diagnostic file could not be read or is of
	// an unknown schema version.
	KindDiagnostic Kind = "diagnostic"
)

// Error is a resolution failure. It names the operation and, where there is one,
// the property or instance at fault — never a value, which is why it can be
// logged as it is.
type Error struct {
	Kind Kind
	Op   string
	Key  string
	Err  error
}

// Error implements error, and renders no value by construction.
func (e *Error) Error() string {
	target := e.Op
	if e.Key != "" {
		target += " " + e.Key
	}
	if e.Err == nil {
		return fmt.Sprintf("cmsconfig: %s: %s", e.Kind, target)
	}
	return fmt.Sprintf("cmsconfig: %s: %s: %v", e.Kind, target, e.Err)
}

// Unwrap exposes the cause to errors.Is and errors.As.
func (e *Error) Unwrap() error { return e.Err }

// ErrorKind satisfies the classifier a consuming config package looks for, so a
// startup failure can be reported by kind without importing this package.
func (e *Error) ErrorKind() Kind { return e.Kind }

// KindName is the same classification as text, which is what lets a consumer's
// config package map a failure to an exit path through an interface
// instead of an import.
func (e *Error) KindName() string { return string(e.Kind) }

// fail builds an Error. It is the only constructor used in this package, so
// every error carries a kind.
func fail(kind Kind, op, key string, err error) *Error {
	return &Error{Kind: kind, Op: op, Key: key, Err: err}
}

// Options configures one resolution. Every field has a usable zero value, so a
// caller can pass Options{} and get the deployed behaviour.
type Options struct {
	// Env reads the environment; nil means the process environment.
	Env Env
	// DescriptorDir overrides the mount point, for tests.
	DescriptorDir string
	// Client overrides the HTTP client, for tests. The default verifies TLS.
	Client *http.Client
	// Packaged is the application's own property layer, which CMS overrides.
	Packaged Values
	// LocalPaths declares the local-mode inputs. Nil in local mode resolves
	// nothing, which keeps a local run free of CMS and of invented values.
	LocalPaths *LocalPaths
	// Now overrides the clock, for token expiry tests.
	Now func() time.Time
	// Sleep overrides the backoff, for retry tests.
	Sleep func(ctx context.Context, d time.Duration) error
}

// LoadOnce resolves the configuration once. In cluster mode it reads the instance
// descriptors, obtains a token, fetches the document and flattens both; a failure
// of any step is returned as a classified error, never as an empty view.
func LoadOnce(ctx context.Context, opts Options) (*Snapshot, error) {
	env := opts.Env
	if env == nil {
		env = OSEnv
	}
	mode := DetectMode(env)
	if mode.Platform == PlatformLocal {
		cmsValues := Values{}
		var instances []string
		if opts.LocalPaths != nil {
			resolved, names, err := loadLocalValues(*opts.LocalPaths, env)
			if err != nil {
				return nil, err
			}
			cmsValues = resolved
			instances = names
		}
		return Build(Inputs{CMS: cmsValues, Packaged: opts.Packaged, Env: env, Instances: instances})
	}
	return loadCluster(ctx, opts, env)
}

// loadCluster is the cluster-mode protocol: descriptors, token, document, flatten.
func loadCluster(ctx context.Context, opts Options, env Env) (*Snapshot, error) {
	dir := strings.TrimSpace(opts.DescriptorDir)
	if dir == "" {
		dir = DefaultDescriptorDir
	}
	descriptors, err := LoadDescriptors(dir)
	if err != nil {
		return nil, err
	}
	configService, err := descriptors.ConfigService(env)
	if err != nil {
		return nil, err
	}
	configURI, err := configService.RequiredField(FieldConfigURI)
	if err != nil {
		return nil, err
	}
	token, err := NewTokenSource(configService, opts.Client, opts.Now)
	if err != nil {
		return nil, err
	}

	fetcher := Fetcher{
		Client: opts.Client,
		Retry:  RetryFromEnv(env),
		Token:  token,
		Sleep:  opts.Sleep,
		Env:    env,
	}
	document, err := fetcher.Fetch(ctx, configURI)
	if err != nil {
		return nil, err
	}

	return Build(Inputs{
		CMS:       CredentialValues(descriptors, document, env),
		Packaged:  opts.Packaged,
		Env:       env,
		Version:   document.Version,
		Instances: descriptors.InstanceNames(env),
	})
}

// Source is the Loader the reload loop drives: every cycle re-runs the same
// resolution, so a rotated credential or a new document version is picked up
// without restarting the process.
type Source struct {
	opts Options
}

// NewSource builds a reloadable source from the same options LoadOnce takes.
func NewSource(opts Options) *Source { return &Source{opts: opts} }

// Reloadable implements ReloadPolicy. Cluster mode fetches a versioned document
// the loop can see change; local mode reads files that carry no version, so the
// loop would only re-read them - the Java agent registers no refresh listener in
// local mode either, and the resolver skips the loop for the same reason.
func (s *Source) Reloadable() bool {
	env := s.opts.Env
	if env == nil {
		env = OSEnv
	}
	return DetectMode(env).Platform == PlatformCluster
}

// Load implements Loader.
func (s *Source) Load(ctx context.Context, generation uint64) (*Snapshot, error) {
	snapshot, err := LoadOnce(ctx, s.opts)
	if err != nil {
		return nil, err
	}
	snapshot.generation = generation
	return snapshot, nil
}
