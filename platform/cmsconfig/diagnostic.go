package cmsconfig

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
)

// DiagnosticSchemaVersion identifies the comparison shape below. The Java-side
// diagnostic (task 4.2) writes the same shape, so a mismatch between the two
// captures is reported as one version skew rather than as thirty key
// differences.
const DiagnosticSchemaVersion = 1

// Diagnostic is the only form in which a resolved view leaves the process: for
// every key, its name, the length of the value and the SHA-256 of the value.
// Neither the value nor a prefix of it is part of the shape, so the file can be
// committed as an acceptance fixture.
type Diagnostic struct {
	SchemaVersion int `json:"schema_version"`
	// Source says which resolver produced the file: "go", or the Java capture,
	// e.g. "java".
	Source string `json:"source"`
	// Mode is the resolution mode the values came from.
	Mode Platform `json:"mode"`
	// ConfigVersion is the config-service version, empty in local mode.
	ConfigVersion string `json:"config_version,omitempty"`
	// Generation is the snapshot number, so a capture taken after a reload is
	// distinguishable from the first load.
	Generation uint64 `json:"generation,omitempty"`
	// AgentVersion is the config-agent release the values were produced by, for
	// the Java side; the Go port records its own protocol level here.
	AgentVersion string `json:"agent_version,omitempty"`
	// Keys is sorted by key name.
	Keys []DiagnosticKey `json:"keys"`
}

// DiagnosticKey is one key of the diagnostic.
type DiagnosticKey struct {
	Key    string `json:"key"`
	Length int    `json:"length"`
	SHA256 string `json:"sha256"`
}

// NewDiagnostic renders a snapshot into the comparison shape. The snapshot is
// read-only, so nothing is copied out of it but names, lengths and hashes.
func NewDiagnostic(snapshot *Snapshot, mode Mode) Diagnostic {
	diagnostic := Diagnostic{
		SchemaVersion: DiagnosticSchemaVersion,
		Source:        "go",
		Mode:          mode.Platform,
		ConfigVersion: snapshot.Version(),
		Generation:    snapshot.Generation(),
		Keys:          make([]DiagnosticKey, 0, snapshot.Len()),
	}
	for _, key := range snapshot.Keys() {
		value, _ := snapshot.Value(key)
		diagnostic.Keys = append(diagnostic.Keys, DiagnosticKey{
			Key:    key,
			Length: len(value),
			SHA256: ValueHash(value),
		})
	}
	sort.Slice(diagnostic.Keys, func(i, j int) bool { return diagnostic.Keys[i].Key < diagnostic.Keys[j].Key })
	return diagnostic
}

// ValueHash is the hash the diagnostic publishes in place of a value. It is a
// plain SHA-256: a low-entropy value would be recoverable from it, which is
// acceptable because the file records configuration that rotates and because the
// alternative — printing values — is worse. Secrets are additionally covered by
// Scrubber on every error and log path.
func ValueHash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

// ParseDiagnostic decodes a diagnostic file, from either resolver.
func ParseDiagnostic(body []byte) (Diagnostic, error) {
	var diagnostic Diagnostic
	if err := json.Unmarshal(body, &diagnostic); err != nil {
		return Diagnostic{}, fail(KindDiagnostic, "parse diagnostic", "", err)
	}
	if diagnostic.SchemaVersion != DiagnosticSchemaVersion {
		return Diagnostic{}, fail(KindDiagnostic, "parse diagnostic", diagnostic.Source,
			fmt.Errorf("schema version %d, want %d", diagnostic.SchemaVersion, DiagnosticSchemaVersion))
	}
	if len(diagnostic.Keys) == 0 {
		return Diagnostic{}, fail(KindDiagnostic, "parse diagnostic", diagnostic.Source,
			fmt.Errorf("no keys recorded"))
	}
	for i, key := range diagnostic.Keys {
		if key.Key == "" {
			return Diagnostic{}, fail(KindDiagnostic, "parse diagnostic", diagnostic.Source,
				fmt.Errorf("entry %d has no key name", i))
		}
	}
	return diagnostic, nil
}

// Difference is one key that the two diagnostics disagree on. It carries hashes
// only, so reporting a rotating credential never prints the credential.
type Difference struct {
	Key      string
	Expected string
	Actual   string
}

// String renders the disagreement by key name and hash.
func (d Difference) String() string {
	return fmt.Sprintf("%s: expected %s, got %s", d.Key, d.Expected, d.Actual)
}

// absent is what a missing side reports instead of an empty hash, so "the key is
// not there" and "the value is empty" are different findings.
const absent = "absent"

// Differences compares two diagnostics key by key in both directions: a key the
// Java service resolves and the Go resolver does not is as much a divergence as
// a different value. It reports every difference, not the first one.
func (d Diagnostic) Differences(other Diagnostic) []Difference {
	expected := make(map[string]DiagnosticKey, len(other.Keys))
	for _, key := range other.Keys {
		expected[key.Key] = key
	}
	actual := make(map[string]DiagnosticKey, len(d.Keys))
	for _, key := range d.Keys {
		actual[key.Key] = key
	}

	names := make([]string, 0, len(expected)+len(actual))
	for name := range expected {
		names = append(names, name)
	}
	for name := range actual {
		if _, ok := expected[name]; !ok {
			names = append(names, name)
		}
	}
	sort.Strings(names)

	var differences []Difference
	for _, name := range names {
		want, wantOK := expected[name]
		got, gotOK := actual[name]
		switch {
		case !wantOK:
			differences = append(differences, Difference{Key: name, Expected: absent, Actual: got.SHA256})
		case !gotOK:
			differences = append(differences, Difference{Key: name, Expected: want.SHA256, Actual: absent})
		case want.SHA256 != got.SHA256:
			differences = append(differences, Difference{Key: name, Expected: want.SHA256, Actual: got.SHA256})
		}
	}
	return differences
}
