package cmsconfig

import (
	"fmt"
	"sort"
	"strings"
)

// maxReferenceDepth bounds `${...}` nesting. Spring has no published bound; a
// fixed bound turns a pathological document into a named failure instead of a
// runaway recursion.
const maxReferenceDepth = 16

// Snapshot is one immutable resolved view. Readers only ever see a complete
// generation: the map is never mutated after Build returns, and a reload swaps
// the pointer to a new snapshot.
type Snapshot struct {
	version     string
	generation  uint64
	values      map[string]string
	keys        []string
	instances   []string
	credentials []string
	relaxed     []RelaxedMatch
}

// Value returns the resolved value of a dotted property name, and whether the
// snapshot holds that key at all. It is a consumer's Source.
func (s *Snapshot) Value(key string) (string, bool) {
	if s == nil {
		return "", false
	}
	value, ok := s.values[key]
	return value, ok
}

// Version is the config-service version the snapshot was built from, which is
// what a reload compares.
func (s *Snapshot) Version() string {
	if s == nil {
		return ""
	}
	return s.version
}

// Generation increases with every swap, so a test can prove a reader saw one
// consistent snapshot rather than two halves of two.
func (s *Snapshot) Generation() uint64 {
	if s == nil {
		return 0
	}
	return s.generation
}

// Keys lists every materialised key, sorted, for diagnostics and the parity
// dump.
func (s *Snapshot) Keys() []string {
	if s == nil {
		return nil
	}
	return append([]string{}, s.keys...)
}

// Len reports how many keys the snapshot holds.
func (s *Snapshot) Len() int {
	if s == nil {
		return 0
	}
	return len(s.keys)
}

// Instances lists the configuration instances the snapshot was built from,
// sorted: the names whose credentials were flattened into the snapshot, with the
// transport instance left out. It is empty for a snapshot built without
// instance names.
func (s *Snapshot) Instances() []string {
	if s == nil {
		return nil
	}
	return append([]string{}, s.instances...)
}

// Instance returns one published instance's credentials keyed by attribute
// name: the CMS credential keys with the `<instance>.` prefix removed, resolved
// as the snapshot resolved them. The result is a copy, so a caller can hold it
// without a later reload leaking into it. Unknown instances, the transport
// instance, and a packaged property whose prefix happens to spell a published
// instance name all stay out: the view is built from the credential layer only.
//
// Flat keys keep an array's index in the attribute name (`hosts.0`, `hosts.1`),
// drop empty strings and null, and do not preserve object order — the same shape
// every reader of the flat snapshot already sees.
func (s *Snapshot) Instance(name string) Values {
	out := Values{}
	if s == nil {
		return out
	}
	name = strings.TrimSpace(name)
	if name == "" || !s.publishedInstance(name) {
		return out
	}
	prefix := name + "."
	for _, key := range s.credentials {
		if strings.HasPrefix(key, prefix) {
			out[strings.TrimPrefix(key, prefix)] = s.values[key]
		}
	}
	return out
}

// publishedInstance reports whether name is one of the instances the snapshot
// was built from. A package-only property whose dotted prefix happens to spell a
// name is not an instance, so the prefix check alone would hand it back.
func (s *Snapshot) publishedInstance(name string) bool {
	for _, instance := range s.instances {
		if instance == name {
			return true
		}
	}
	return false
}

// String renders a redacted summary: a snapshot formatted into a log line must
// not print a single value.
func (s *Snapshot) String() string {
	if s == nil {
		return "cmsconfig.Snapshot<nil>"
	}
	return fmt.Sprintf("cmsconfig.Snapshot{version=%s generation=%d keys=%d}",
		s.version, s.generation, len(s.keys))
}

// Inputs are the layers a snapshot is built from.
type Inputs struct {
	// CMS is the highest-priority layer: the flattened instance credentials,
	// which is the whole of the `service-instances` property source the Java
	// agent inserts first. The document's static files are not part of it (see
	// CredentialValues).
	CMS Values
	// Packaged is the application's own properties, which CMS overrides.
	Packaged Values
	// Env resolves `${NAME}` references that no layer defines, the way the
	// Spring Environment falls back to the process environment.
	Env Env
	// Version is the config-service version, empty in local mode.
	Version string
	// Generation is the snapshot number, assigned by the reload loop.
	Generation uint64
	// Instances names the configuration instances CMS was flattened from, the
	// transport instance excluded. The snapshot reports them sorted so callers
	// can discover instances without scanning flat keys for a prefix.
	Instances []string
}

// Build resolves every key of every layer and returns an immutable snapshot.
//
// Resolution order reproduces the Java property sources: CMS first, packaged
// properties second, the process environment last as a lookup-only fallback.
// Environment values are never materialised into the snapshot — the resolver
// must not end up holding the whole process environment as configuration.
//
// One step sits between the layers and the environment: a reference that no
// layer defines exactly is folded against the credential layer (see
// relaxedIndex). That is where Spring's relaxed binding lived — an exact-match
// resolver inherits nothing from it — but it is applied here rather than in
// every service's property file, so a platform that publishes `accessKeyId`
// resolves a reference to `access-key-id` without a second spelling in the
// chain. Exact spellings always win, in every layer, so this service's own
// properties stay exact and a typo in them remains a failure.
func Build(in Inputs) (*Snapshot, error) {
	resolver := &resolver{
		layers:  nonEmpty(in.CMS, in.Packaged),
		env:     in.Env,
		memo:    make(map[string]string, len(in.CMS)+len(in.Packaged)),
		cms:     in.CMS,
		relaxed: relaxedIndex(in.CMS),
	}
	if resolver.env == nil {
		resolver.env = OSEnv
	}

	keys := make(map[string]struct{}, len(in.CMS)+len(in.Packaged))
	for _, layer := range resolver.layers {
		for key := range layer {
			keys[key] = struct{}{}
		}
	}

	snapshot := &Snapshot{
		version:     in.Version,
		generation:  in.Generation,
		values:      make(map[string]string, len(keys)),
		keys:        make([]string, 0, len(keys)),
		instances:   sortedInstances(in.Instances),
		credentials: credentialKeys(in.CMS),
	}
	for _, key := range sortedKeys(keys) {
		value, ok, err := resolver.value(key, nil)
		if err != nil {
			return nil, fail(KindMissing, "resolve", key, err)
		}
		if !ok {
			continue
		}
		snapshot.values[key] = value
		snapshot.keys = append(snapshot.keys, key)
	}
	snapshot.relaxed = resolver.relaxedMatches()
	return snapshot, nil
}

func nonEmpty(layers ...Values) []Values {
	out := make([]Values, 0, len(layers))
	for _, layer := range layers {
		if len(layer) > 0 {
			out = append(out, layer)
		}
	}
	return out
}

func sortedKeys(set map[string]struct{}) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// sortedInstances copies instance names into a stable, duplicate-free order and
// drops blank entries, so a caller ordering them differently still reads the
// same list from the snapshot.
func sortedInstances(names []string) []string {
	out := make([]string, 0, len(names))
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name != "" {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	unique := out[:0]
	for _, name := range out {
		if len(unique) == 0 || unique[len(unique)-1] != name {
			unique = append(unique, name)
		}
	}
	return unique
}

// credentialKeys lists the keys the credential layer defines with a non-blank
// value — the only keys an instance view may read. A blank CMS value is treated
// the same way raw treats it, as no definition, so a packaged property is not
// mistaken for a credential either.
func credentialKeys(cms Values) []string {
	out := make([]string, 0, len(cms))
	for key, value := range cms {
		if strings.TrimSpace(value) != "" {
			out = append(out, key)
		}
	}
	sort.Strings(out)
	return out
}

// resolver expands references across the layers. It memoises resolved values, so
// a key referenced by many others is expanded once.
type resolver struct {
	layers []Values
	env    Env
	memo   map[string]string
	// cms is the credential layer on its own, and relaxed its folded index: a
	// reference the platform spells differently is answered there and nowhere
	// else. published records which lookups needed it, for diagnostics.
	cms       Values
	relaxed   map[string][]string
	published map[string]string
}

// raw finds the highest-priority layer that defines key.
func (r *resolver) raw(key string) (string, bool) {
	for _, layer := range r.layers {
		if value, ok := layer[key]; ok && strings.TrimSpace(value) != "" {
			return value, true
		}
	}
	return "", false
}

// rawRelaxed finds key in the credential layer under another spelling of the
// same name, and records which payload key answered.
//
// Exact-first is deliberate, and is the one place this resolver does not follow
// property-source precedence: a relaxed credential match never shadows a key
// this service defines itself, so a packaged typo stays a failure instead of
// being silently satisfied by a credential that happens to fold the same way.
func (r *resolver) rawRelaxed(key string) (string, bool, error) {
	if len(r.relaxed) == 0 {
		return "", false, nil
	}
	keys := r.relaxed[foldedName(key)]
	if len(keys) == 0 {
		return "", false, nil
	}
	if len(keys) > 1 {
		// Two payload keys that fold together make the reference a coin toss;
		// naming both is the only answer a deployment can act on.
		return "", false, fmt.Errorf("%q is ambiguous: the credential layer publishes %s",
			key, strings.Join(keys, " and "))
	}
	value := r.cms[keys[0]]
	if strings.TrimSpace(value) == "" {
		return "", false, nil
	}
	if r.published == nil {
		r.published = map[string]string{}
	}
	r.published[key] = keys[0]
	return value, true, nil
}

// value resolves one key, following references and refusing cycles.
func (r *resolver) value(key string, stack []string) (string, bool, error) {
	if len(stack) > maxReferenceDepth {
		return "", false, fmt.Errorf("reference deeper than %d levels", maxReferenceDepth)
	}
	for _, seen := range stack {
		if seen == key {
			return "", false, fmt.Errorf("cyclic reference via %s", strings.Join(append(stack, key), " -> "))
		}
	}
	if resolved, ok := r.memo[key]; ok {
		return resolved, true, nil
	}
	raw, ok := r.raw(key)
	if !ok {
		relaxed, found, err := r.rawRelaxed(key)
		if err != nil {
			return "", false, err
		}
		if !found {
			return "", false, nil
		}
		raw = relaxed
	}
	expanded, err := r.expandText(raw, append(stack, key), 0)
	if err != nil {
		return "", false, err
	}
	r.memo[key] = expanded
	return expanded, true, nil
}

// expandText replaces every `${...}` in text.
func (r *resolver) expandText(text string, stack []string, depth int) (string, error) {
	if depth > maxReferenceDepth {
		return "", fmt.Errorf("reference deeper than %d levels", maxReferenceDepth)
	}
	if !strings.Contains(text, "${") {
		return text, nil
	}
	var out strings.Builder
	out.Grow(len(text))
	for i := 0; i < len(text); {
		if strings.HasPrefix(text[i:], "${") {
			end, err := closingBrace(text, i+2)
			if err != nil {
				return "", err
			}
			replacement, err := r.expandPlaceholder(text[i+2:end], stack, depth)
			if err != nil {
				return "", err
			}
			out.WriteString(replacement)
			i = end + 1
			continue
		}
		out.WriteByte(text[i])
		i++
	}
	return out.String(), nil
}

// expandPlaceholder resolves the body of a `${...}`: a name, optionally with a
// default after the first top-level colon.
func (r *resolver) expandPlaceholder(body string, stack []string, depth int) (string, error) {
	name, fallback, hasFallback := splitDefault(body)
	if strings.Contains(name, "${") {
		expanded, err := r.expandText(name, stack, depth+1)
		if err != nil {
			return "", err
		}
		name = expanded
	}
	name = strings.TrimSpace(name)

	if resolved, ok, err := r.value(name, stack); err != nil {
		return "", err
	} else if ok {
		return resolved, nil
	}
	// The environment is a lookup-only fallback: a deployment that sets
	// DEPLOY_ENVIRONMENT resolves `spring.profiles.active=${DEPLOY_ENVIRONMENT}`
	// without the environment becoming part of the snapshot.
	//
	// A variable that is set to an empty string is still set: Spring's property
	// source answers "" and never consults the placeholder default. Deployments
	// clear defaulted endpoints that way (`URL=`), so treating a blank value as
	// unset would resolve such a key back to its defaulted endpoint.
	if r.env != nil {
		if value, ok := r.env(name); ok {
			return r.expandText(value, stack, depth+1)
		}
	}
	if hasFallback {
		// A SpEL fallback such as `${key:#{null}}` is the Spring way to write
		// "absent when the key is missing": `#{null}` evaluates to null, which
		// this resolver has no representation for, so it resolves to the empty
		// default `${key:}` resolves to. Any other expression asks for SpEL
		// evaluation the resolver does not perform; refusing beats handing a
		// literal `#{...}` string to a consumer as if it were a value.
		trimmed := strings.TrimSpace(fallback)
		if trimmed == "#{null}" {
			return "", nil
		}
		if strings.HasPrefix(trimmed, "#{") {
			return "", fmt.Errorf("SpEL default is not supported; write ${%s:} for an absent value", name)
		}
		return r.expandText(fallback, stack, depth+1)
	}
	return "", fmt.Errorf("unresolved reference ${%s}", name)
}

// placeholderOpen reports whether the brace at index i opens a nested
// placeholder the way the Java runtime writes them: `${...}` property references
// and `#{...}` SpEL expressions. Counting both keeps `${key:#{null}}` from
// closing at the inner brace, which used to leave the trailing brace in the
// value and hand `#{null` back as a literal fallback.
func placeholderOpen(text string, i int) bool {
	if i == 0 {
		return false
	}
	return text[i-1] == '$' || text[i-1] == '#'
}

// closingBrace finds the `}` that ends a reference starting at from, counting
// nested `${` and `#{` so `${a:${b}}` and `${a:#{null}}` close at the right
// place.
func closingBrace(text string, from int) (int, error) {
	depth := 0
	for i := from; i < len(text); i++ {
		switch text[i] {
		case '{':
			if placeholderOpen(text, i) {
				depth++
			}
		case '}':
			if depth == 0 {
				return i, nil
			}
			depth--
		}
	}
	return 0, fmt.Errorf("unterminated reference")
}

// splitDefault splits `key:default` at the first colon that is not inside a
// nested reference.
func splitDefault(body string) (name, fallback string, ok bool) {
	depth := 0
	for i := 0; i < len(body); i++ {
		switch body[i] {
		case '{':
			if placeholderOpen(body, i) {
				depth++
			}
		case '}':
			if depth > 0 {
				depth--
			}
		case ':':
			if depth == 0 {
				return body[:i], body[i+1:], true
			}
		}
	}
	return body, "", false
}

// FirstNonEmpty returns the first of keys the snapshot holds with a non-blank
// value. It is how a reader reproduces a SpEL fallback such as
// `@Value("${app-config.aes_key:${app-config_aes_key:}}")`: the
// fallback belongs to the reader, not to the property definition, which is why
// it is not modelled as a self-referencing value.
func (s *Snapshot) FirstNonEmpty(keys ...string) (string, bool) {
	if s == nil {
		return "", false
	}
	for _, key := range keys {
		if value, ok := s.values[key]; ok && strings.TrimSpace(value) != "" {
			return value, true
		}
	}
	return "", false
}

// StaticValues turns the document's config entries into a view keyed by entry
// name: the entry name is the key and the content is the value, exactly as the
// agent stores it. The content is opaque — a properties file, a certificate, a
// passphrase — and is never parsed.
//
// It is a diagnostic view, not a layer: the agent keeps the static files in
// `staticConfigMap` beside the credentials and exposes them only through
// `ConfigAgent.getConfig(name)`, so they never reach the Environment (see
// CredentialValues).
func StaticValues(document Document) Values {
	values := make(Values, len(document.Files))
	for _, file := range document.Files {
		values[file.Name] = file.Content
	}
	return values
}

// CredentialValues flattens the credentials of every instance to
// `<instance>.<key>`. It is the whole of the `service-instances` property
// source: `ConfigAgentAutoConfiguration.postProcessEnvironment` injects
// `getCredMap()` (the flattened instance credentials) and nothing else.
//
// The document's static config is deliberately not a layer here. Both agents
// keep it apart from the credentials and expose it only through
// `ConfigAgent.getConfig(name)` — the Java autoconfigure never puts it into a
// property source, and the Node handler keeps `staticConfigMap` beside
// `serviceInstanceMap`. Merging it would make the resolver expand `${...}` in
// opaque file bodies the agent never expands, and would let such a body shadow a
// packaged key of the same name; StaticValues keeps it readable for diagnostics.
//
// An instance whose descriptor carries a `token` has no credentials of its own;
// the document's `tokens[<token>]` entry replaces the mount, so a value such as
// `mongodb-replset.hosts` is document data behind a token.
//
// The config service's own descriptor is left out. It carries the transport
// credentials (`client_id`, `client_password`) the token source already
// consumed, and exposing them as `<instance>.<key>` would put a secret into the
// configuration surface for no reader to use.
func CredentialValues(descriptors Descriptors, document Document, env Env) Values {
	values := Values{}
	excluded := ""
	if name := descriptors.configServiceName(env); name != "" {
		excluded = name + "."
	}
	for key, value := range descriptors.CredentialValues(document.Tokens) {
		if excluded != "" && strings.HasPrefix(key, excluded) {
			continue
		}
		values[key] = value
	}
	return values
}
