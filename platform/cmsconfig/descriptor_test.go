package cmsconfig

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// writeAttribute writes one attribute of an instance mount: the file name is the
// key and the body is the value, which is the shape the platform mounts (see
// DefaultDescriptorDir).
func writeAttribute(t *testing.T, instanceDir, name, body string) {
	t.Helper()
	if err := os.MkdirAll(instanceDir, 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", instanceDir, err)
	}
	if err := os.WriteFile(filepath.Join(instanceDir, name), []byte(body), 0o600); err != nil {
		t.Fatalf("write attribute %s: %v", name, err)
	}
}

// writeInstance writes one instance the way the platform mounts it: a directory
// named after the instance, one file per attribute.
func writeInstance(t *testing.T, dir, name string, attributes map[string]string) {
	t.Helper()
	for key, value := range attributes {
		writeAttribute(t, filepath.Join(dir, name), key, value)
	}
}

func TestLoadDescriptorsReadsOneDirectoryPerInstance(t *testing.T) {
	dir := t.TempDir()
	writeInstance(t, dir, "config-service", map[string]string{
		"oauth_type":         "keycloak\n", // the kubelet writer leaves no newline; tolerate one
		"authentication_uri": "https://auth.example",
		"client_id":          "svc-client",
		"client_password":    "client-secret-value",
		"config_uri":         "https://config.example/config",
		"realm":              "",
	})
	writeInstance(t, dir, "mongodb-replset", map[string]string{"token": "5b1f0f2e-1c4e"})
	if err := os.Mkdir(filepath.Join(dir, "..data"), 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	descriptors, err := LoadDescriptors(dir)
	if err != nil {
		t.Fatalf("LoadDescriptors: %v", err)
	}
	if got, want := strings.Join(descriptors.Names(), ","), "config-service,mongodb-replset"; got != want {
		t.Fatalf("instances = %s, want %s (the kubelet's ..data is not an instance)", got, want)
	}

	configService, err := descriptors.ConfigService(envOf(nil))
	if err != nil {
		t.Fatalf("ConfigService: %v", err)
	}
	if got, err := configService.RequiredField(FieldConfigURI); err != nil || got != "https://config.example/config" {
		t.Fatalf("config_uri = %q, %v", got, err)
	}
	// A trailing newline belongs to the writer, not to the value.
	if got, _ := configService.Field("oauth_type"); got != "keycloak" {
		t.Errorf("oauth_type = %q, want the value without the newline", got)
	}
	// A blank attribute is absent, not an empty value.
	if _, ok := configService.Field("realm"); ok {
		t.Error("a blank attribute must not become a value")
	}
	// The token is an attribute like any other; resolving it is Credentials' job.
	if got, _ := descriptors["mongodb-replset"].Field(fieldToken); got != "5b1f0f2e-1c4e" {
		t.Errorf("token = %q", got)
	}
}

// The atomic writer's directory can be projected at the instance level as well as
// at the volume root, which is the layout a live mount records.
func TestLoadDescriptorsFollowsTheAtomicWriterDirectory(t *testing.T) {
	dir := t.TempDir()
	writeAttribute(t, filepath.Join(dir, "app-config", "..2026_11_20_03_07_17.1234"), "token", "6a0c")

	descriptors, err := LoadDescriptors(dir)
	if err != nil {
		t.Fatalf("LoadDescriptors: %v", err)
	}
	if got, _ := descriptors["app-config"].Field(fieldToken); got != "6a0c" {
		t.Errorf("token = %q, want the attribute inside the writer directory", got)
	}
}

// A live mount is a kubelet projection: `..data` is a symlink to the writer's
// directory and every attribute is a symlink through it. The directory entry of
// both says `symlink`, so the mount has to be read through `os.Stat` — the
// question `fs.statSync(path).isFile()` asks. Reading `..data` as an attribute is
// what turns a healthy mount into "read ...: is a directory".
func TestLoadDescriptorsFollowsTheKubeletProjection(t *testing.T) {
	const writer = "..2026_11_20_03_07_17.1234"
	dir := t.TempDir()
	instanceDir := filepath.Join(dir, "config-service")
	writeAttribute(t, filepath.Join(instanceDir, writer), "config_uri", "https://config.example/config")
	writeAttribute(t, filepath.Join(instanceDir, writer), "oauth_type", "keycloak")

	mustSymlink(t, writer, filepath.Join(instanceDir, "..data"))
	mustSymlink(t, filepath.Join("..data", "config_uri"), filepath.Join(instanceDir, "config_uri"))
	mustSymlink(t, filepath.Join("..data", "oauth_type"), filepath.Join(instanceDir, "oauth_type"))

	descriptors, err := LoadDescriptors(dir)
	if err != nil {
		t.Fatalf("LoadDescriptors: %v", err)
	}
	configService, err := descriptors.ConfigService(envOf(nil))
	if err != nil {
		t.Fatalf("ConfigService: %v", err)
	}
	if got, err := configService.RequiredField(FieldConfigURI); err != nil || got != "https://config.example/config" {
		t.Fatalf("config_uri = %q, %v", got, err)
	}
	if _, ok := configService.Field("..data"); ok {
		t.Error("the writer's ..data link must not become an attribute")
	}
	if len(configService.Fields) != 2 {
		t.Errorf("attributes = %v, want the two projected ones", configService.Fields)
	}
}

// The writer's bookkeeping is skipped by name as well, which is the other half of
// the agent's rule (`!_.startsWith(field, '..')`). This case needs no symlink, so
// it runs everywhere.
func TestReadAttributesIgnoresTheWritersBookkeeping(t *testing.T) {
	dir := t.TempDir()
	instanceDir := filepath.Join(dir, "config-service")
	writeAttribute(t, instanceDir, "config_uri", "https://config.example/config")
	writeAttribute(t, instanceDir, "..2026_11_20_03_07_17.1234.tmp", "not an attribute")

	descriptors, err := LoadDescriptors(dir)
	if err != nil {
		t.Fatalf("LoadDescriptors: %v", err)
	}
	fields := descriptors["config-service"].Fields
	if len(fields) != 1 {
		t.Fatalf("attributes = %v, want only config_uri", fields)
	}
	if _, ok := fields["..2026_11_20_03_07_17.1234.tmp"]; ok {
		t.Error("a ..-prefixed entry must not become an attribute")
	}
}

// A writer that has just replaced the projection leaves the old directory beside
// the current one, and the names sort oldest first. `..data` is the projection's
// own answer, so it decides; the replaced directory must not win by name order.
func TestLoadDescriptorsReadsTheProjectionItPointsAt(t *testing.T) {
	dir := t.TempDir()
	instanceDir := filepath.Join(dir, "mongodb-replset")
	writeAttribute(t, filepath.Join(instanceDir, "..2020_01_01_00_00_00.0001"), "token", "replaced-token")
	writeAttribute(t, filepath.Join(instanceDir, "..2026_11_20_03_07_17.0002"), "token", "current-token")
	writeAttribute(t, filepath.Join(instanceDir, "..data"), "token", "current-token")

	descriptors, err := LoadDescriptors(dir)
	if err != nil {
		t.Fatalf("LoadDescriptors: %v", err)
	}
	if got, _ := descriptors["mongodb-replset"].Field(fieldToken); got != "current-token" {
		t.Errorf("token = %q, want the projected one", got)
	}
}

// Two writer directories and no `..data` is not a choice this port may make: the
// older one may hold the credential the newer one replaced, so it stops instead.
func TestLoadDescriptorsRefusesToGuessBetweenWriterDirectories(t *testing.T) {
	dir := t.TempDir()
	instanceDir := filepath.Join(dir, "config-service")
	writeAttribute(t, filepath.Join(instanceDir, "..2020_01_01_00_00_00.0001"), "config_uri", "https://replaced.example/config")
	writeAttribute(t, filepath.Join(instanceDir, "..2026_11_20_03_07_17.0002"), "config_uri", "https://current.example/config")

	_, err := LoadDescriptors(dir)
	if kind := kindOf(t, err); kind != KindDescriptor {
		t.Fatalf("kind = %s, want %s", kind, KindDescriptor)
	}
	if !containsString(err.Error(), "ambiguous") {
		t.Errorf("error %q must say why it stopped", err)
	}
	if containsString(err.Error(), "replaced.example") || containsString(err.Error(), "current.example") {
		t.Errorf("error %q must not echo a value", err)
	}
}

// mustSymlink creates a link, and skips the test where the platform does not
// allow one (an unprivileged Windows session), so the case is still covered where
// the layout exists: Linux, and Windows with developer mode on.
func mustSymlink(t *testing.T, target, link string) {
	t.Helper()
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlinks are unavailable here: %v", err)
	}
}

func TestLoadDescriptorsRejectsBadMounts(t *testing.T) {
	t.Run("a file where an instance directory belongs", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "broken"), []byte(`{"hosts": "guess"}`), 0o600); err != nil {
			t.Fatalf("write: %v", err)
		}
		_, err := LoadDescriptors(dir)
		if kind := kindOf(t, err); kind != KindDescriptor {
			t.Errorf("kind = %s, want %s", kind, KindDescriptor)
		}
		if !containsString(err.Error(), "broken") {
			t.Errorf("error %q must name the instance, not its content", err)
		}
		if !containsString(err.Error(), "not an instance directory") {
			t.Errorf("error %q must name the layout it expected", err)
		}
		if containsString(err.Error(), "guess") {
			t.Errorf("error %q must not echo the body", err)
		}
	})

	t.Run("absent directory", func(t *testing.T) {
		_, err := LoadDescriptors(filepath.Join(t.TempDir(), "missing"))
		if kind := kindOf(t, err); kind != KindDescriptor {
			t.Errorf("kind = %s, want %s", kind, KindDescriptor)
		}
	})

	t.Run("empty directory", func(t *testing.T) {
		_, err := LoadDescriptors(t.TempDir())
		if kind := kindOf(t, err); kind != KindDescriptor {
			t.Errorf("kind = %s, want %s", kind, KindDescriptor)
		}
	})

	t.Run("only the kubelet's own entries", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, "..data"), 0o700); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		_, err := LoadDescriptors(dir)
		if kind := kindOf(t, err); kind != KindDescriptor {
			t.Errorf("kind = %s, want %s", kind, KindDescriptor)
		}
		if !containsString(err.Error(), "no instance descriptors found") {
			t.Errorf("error = %q", err)
		}
	})
}

// The token is a key, not a credential: the document's tokens object is what the
// agent resolves for the instance. This is where `mongodb-replset.hosts`
// comes from, and the assumption that it came from the mount is what the captured
// Java diagnostic corrected.
func TestCredentialsResolveThroughTheDocumentTokens(t *testing.T) {
	descriptors := Descriptors{
		"mongodb-replset": {Name: "mongodb-replset", Fields: map[string]any{fieldToken: "mongo-token"}},
		"app-config":      {Name: "app-config", Fields: map[string]any{fieldToken: "config-token"}},
		"ali-oss":         {Name: "ali-oss", Fields: map[string]any{fieldToken: "unanswered-token", "endpoint": "oss.example"}},
		"azure-blob":      {Name: "azure-blob", Fields: map[string]any{"storage_account": "mounted-account"}},
	}
	tokens := map[string]any{
		"mongo-token": map[string]any{
			"hosts": map[string]any{"primary": "mongo-a"},
			"port":  json.Number("27017"),
			"user":  "svc",
		},
		// A file-backed resource: `storeServiceCredential` applies the
		// miscellaneous object onto the payload (`payload.add(key, element)`),
		// so the instance's credentials are the payload's own fields plus the
		// miscellaneous ones. The agent also writes `files` and adds the
		// written paths as `configPaths`; this port writes no files.
		"config-token": map[string]any{
			"resource_type": "file_certificate",
			"miscellaneous": map[string]any{"aes_key": "passphrase"},
			"files":         []any{map[string]any{"name": "tls.key", "content": []any{"-----BEGIN"}}},
		},
	}

	values := descriptors.CredentialValues(tokens)
	want := map[string]string{
		"mongodb-replset.hosts.primary": "mongo-a",
		"mongodb-replset.port":          "27017",
		"mongodb-replset.user":          "svc",
		// The merged payload: the payload's own fields stay, the
		// miscellaneous entry is added beside them, and the miscellaneous
		// object itself is still there because `add` does not remove it.
		"app-config.aes_key":               "passphrase",
		"app-config.miscellaneous.aes_key": "passphrase",
		"app-config.resource_type":         "file_certificate",
		"app-config.files.0.name":          "tls.key",
		"app-config.files.0.content.0":     "-----BEGIN",
		// No token in the mount: the attributes are the credential.
		"azure-blob.storage_account": "mounted-account",
		// A token the document does not answer leaves the mount in place.
		"ali-oss.endpoint": "oss.example",
	}
	for key, expected := range want {
		if got, ok := values[key]; !ok || got != expected {
			t.Errorf("%s = %q (present %t), want %q", key, got, ok, expected)
		}
	}
	for _, absent := range []string{
		"mongodb-replset.token",
		"app-config.token",
		// This port writes no files, so it publishes no configPaths.
		"app-config.configPaths",
	} {
		if _, ok := values[absent]; ok {
			t.Errorf("%s must not reach the configuration surface", absent)
		}
	}
}

func TestConfigServiceLookup(t *testing.T) {
	descriptors := Descriptors{
		"mongodb-replset": {Name: "mongodb-replset"},
		"config-service":  {Name: "config-service"},
	}

	if got, err := descriptors.ConfigService(envOf(nil)); err != nil || got.Name != "config-service" {
		t.Fatalf("lookup = %q, %v; want the dotted name", got.Name, err)
	}

	legacy := Descriptors{"ConfigService": {Name: "ConfigService"}}
	if got, err := legacy.ConfigService(envOf(nil)); err != nil || got.Name != "ConfigService" {
		t.Fatalf("legacy lookup = %q, %v; want the BUILD spelling", got.Name, err)
	}

	override := Descriptors{"cms-config": {Name: "cms-config"}}
	env := envOf(map[string]string{"config_service_instance_name": "cms-config"})
	if got, err := override.ConfigService(env); err != nil || got.Name != "cms-config" {
		t.Fatalf("override lookup = %q, %v", got.Name, err)
	}

	if _, err := (Descriptors{}).ConfigService(envOf(nil)); kindOf(t, err) != KindDescriptor {
		t.Errorf("absent config-service must be a descriptor failure, got %v", err)
	}
}

func TestDescriptorRequiredField(t *testing.T) {
	descriptor := Descriptor{Name: "azure-blob", Fields: map[string]any{
		"storage_account": "account",
		"container_name":  "  ",
	}}
	if value, err := descriptor.RequiredField("storage_account"); err != nil || value != "account" {
		t.Fatalf("storage_account = %q, %v", value, err)
	}
	_, err := descriptor.RequiredField("container_name")
	if kindOf(t, err) != KindCredentials {
		t.Fatalf("blank field must be a credentials failure, got %v", err)
	}
	if !containsString(err.Error(), "azure-blob.container_name") {
		t.Errorf("error %q must name the instance and field", err)
	}
}

// kindOf extracts the classification, and fails the test when err is nil or
// unclassified.
func kindOf(t *testing.T, err error) Kind {
	t.Helper()
	if err == nil {
		t.Fatal("want an error")
	}
	classified, ok := err.(*Error)
	if !ok {
		t.Fatalf("error %v is not a *cmsconfig.Error", err)
	}
	return classified.Kind
}

func containsString(haystack, needle string) bool { return strings.Contains(haystack, needle) }
