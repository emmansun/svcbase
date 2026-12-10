package logging

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

// nestedRendered is the shape a log call most often carries by accident: a
// configuration value logged as one attribute.
type nestedRendered struct {
	Instance string
	Password string
	Note     string
	Endpoint struct {
		URL  string
		User string
	}
}

// markerForm is a value with its own JSON form: the rules have to reach inside
// what it renders, not just its key.
type markerForm struct{}

func (markerForm) MarshalJSON() ([]byte, error) {
	return []byte(`{"note":"Bearer abcdef","instance":"core","nested":{"app_key":"dft"}}`), nil
}

// brokenForm is a value that cannot render itself. The record must lose the
// value, not the process.
type brokenForm struct{}

func (brokenForm) MarshalJSON() ([]byte, error) { return nil, errors.New("cannot render") }

// loop is a value that points at itself.
type loop struct{ Self *loop }

func decodeRecord(t *testing.T, line string) map[string]any {
	t.Helper()
	var record map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &record); err != nil {
		t.Fatalf("the record must be JSON: %v (%q)", err, line)
	}
	return record
}

func decodeCaller(t *testing.T, payload map[string]any, index int, key string) any {
	t.Helper()
	targets, ok := payload["targets"].([]any)
	if !ok || len(targets) <= index {
		t.Fatalf("the caller's slice changed shape: %v", payload["targets"])
	}
	member, ok := targets[index].(map[string]any)
	if !ok {
		t.Fatalf("the caller's slice member changed shape: %v", targets[index])
	}
	return member[key]
}

// The half a leaf-level hook cannot do: a map or slice logged as one attribute
// is marshalled by the JSON handler after the hook has run, so the union has to
// be applied to the value itself, at any depth. The caller's own map is left
// untouched.
func TestRedactsNestedMapsAndSlices(t *testing.T) {
	var buffer bytes.Buffer
	logger := NewWithWriter(&buffer, "info", "svc")

	payload := map[string]any{
		"instance": "core-node",
		"settings": map[string]any{
			"password": "nested-secret",
			"user":     "app",
		},
		// A key that itself names a credential withholds the whole value,
		// including the harmless fields beside the secret one.
		"credentials": map[string]any{"user": "hidden-user"},
		"targets": []any{
			map[string]any{"app_key": "dft-app-secret"},
			"plain-target",
		},
		"note": "Authorization=Bearer abcdef",
	}
	logger.Info("nested", "config", payload)

	line := strings.TrimSpace(buffer.String())
	for _, secret := range []string{"nested-secret", "dft-app-secret", "Bearer abcdef", "hidden-user"} {
		if strings.Contains(line, secret) {
			t.Errorf("the record leaked %q: %s", secret, line)
		}
	}
	for _, kept := range []string{"core-node", "plain-target", `"user":"app"`} {
		if !strings.Contains(line, kept) {
			t.Errorf("the record lost %q, which is not sensitive: %s", kept, line)
		}
	}
	if got := payload["settings"].(map[string]any)["password"]; got != "nested-secret" {
		t.Errorf("the caller's map was mutated: password = %v", got)
	}
	if got := decodeCaller(t, payload, 0, "app_key"); got != "dft-app-secret" {
		t.Errorf("the caller's slice was mutated: app_key = %v", got)
	}
}

// The other two shapes a record carries: a struct attribute and a group whose
// value is a struct.
func TestRedactsNestedStructsAndGroups(t *testing.T) {
	var buffer bytes.Buffer
	logger := NewWithWriter(&buffer, "info", "svc")

	config := nestedRendered{Instance: "core", Password: "struct-secret", Note: "AccountKey=abc"}
	config.Endpoint.URL = "https://console.invalid"
	config.Endpoint.User = "operator@example.invalid"

	logger.Info("struct", "config", config, slog.Group("keys",
		slog.String("app_key", "group-secret"),
		slog.String("instance", "core"),
	))

	line := strings.TrimSpace(buffer.String())
	for _, secret := range []string{"struct-secret", "AccountKey=abc", "group-secret"} {
		if strings.Contains(line, secret) {
			t.Errorf("the record leaked %q: %s", secret, line)
		}
	}
	for _, kept := range []string{"https://console.invalid", "operator@example.invalid"} {
		if !strings.Contains(line, kept) {
			t.Errorf("the record lost %q, which is not sensitive: %s", kept, line)
		}
	}
}

// The union reaches what a type renders itself: a `MarshalJSON` result is read
// back and walked like any other nested value.
func TestRedactsInsideACustomJSONForm(t *testing.T) {
	var buffer bytes.Buffer
	logger := NewWithWriter(&buffer, "info", "svc")
	logger.Info("custom", "value", markerForm{})

	line := strings.TrimSpace(buffer.String())
	for _, secret := range []string{"Bearer abcdef", "dft"} {
		if strings.Contains(line, secret) {
			t.Errorf("the record leaked %q from a custom JSON form: %s", secret, line)
		}
	}
	if !strings.Contains(line, "core") {
		t.Errorf("the record lost a value that is not sensitive: %s", line)
	}
}

// The three cases the traversal refuses: a cycle, a value past the collection
// bound and a value whose own rendering failed. Each loses the value and keeps
// the record.
func TestWithholdsAValueItCannotRenderSafely(t *testing.T) {
	cyclic := &loop{}
	cyclic.Self = cyclic
	oversized := make(map[string]any, maxRedactionItems+1)
	for index := 0; index <= maxRedactionItems; index++ {
		oversized[string(rune('a'+index%26))+strings.Repeat("k", index)] = "value"
	}

	cases := map[string]any{
		"cycle":     cyclic,
		"oversized": oversized,
		"refused":   brokenForm{},
		"function":  func() {},
	}
	for name, value := range cases {
		var buffer bytes.Buffer
		logger := NewWithWriter(&buffer, "info", "svc")
		done := make(chan struct{})
		go func() {
			defer close(done)
			logger.Info("withheld", "value", value)
		}()
		<-done

		line := strings.TrimSpace(buffer.String())
		if !strings.Contains(line, RedactedPlaceholder) {
			t.Errorf("%s: the value was not withheld: %s", name, line)
		}
	}
}

// The byte-slice half. The JSON handler renders a []byte as base64, which is
// reversible, so a credential inside one has to be withheld before the encoding
// happens; a byte slice that carries no marker keeps the rendering it always had.
func TestRedactsMarkerBearingBytes(t *testing.T) {
	var buffer bytes.Buffer
	logger := NewWithWriter(&buffer, "info", "svc")
	logger.Info("bytes",
		// An innocuous key: a key rule would redact the attribute before the
		// value rule ever runs, and the value is what this test is about.
		"blob", []byte("AccountKey=abcdef"),
		"opaque", []byte{0x00, 0x01, 0xfe},
	)

	record := decodeRecord(t, buffer.String())
	if got := record["blob"]; got != RedactedPlaceholder {
		t.Errorf("marker-bearing bytes were logged as %v", got)
	}
	if _, ok := record["opaque"]; !ok {
		t.Errorf("bytes with no marker were dropped: %v", record)
	}
}

// The reviewed key fragments and value markers still work where they always
// worked, so the nested layer is an addition rather than a replacement.
func TestKeepsTheFlatUnionForPlainAttributes(t *testing.T) {
	var buffer bytes.Buffer
	logger := NewWithWriter(&buffer, "info", "svc")
	logger.Info("flat",
		"password", "plain-secret",
		"note", "Bearer abcdef",
		"instance", "kept",
	)

	line := strings.TrimSpace(buffer.String())
	for _, secret := range []string{"plain-secret", "Bearer abcdef"} {
		if strings.Contains(line, secret) {
			t.Errorf("the record leaked %q: %s", secret, line)
		}
	}
	if !strings.Contains(line, "kept") {
		t.Errorf("the record lost a value that is not sensitive: %s", line)
	}
}
