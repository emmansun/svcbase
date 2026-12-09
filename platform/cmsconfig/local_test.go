package cmsconfig

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestParseLocalPaths(t *testing.T) {
	paths, err := ParseLocalPaths([]byte(`{"environment":"env.json","services":"services.json","static":"static"}`))
	if err != nil {
		t.Fatalf("ParseLocalPaths: %v", err)
	}
	if paths.Environment != "env.json" || paths.Services != "services.json" || paths.Static != "static" {
		t.Fatalf("paths = %+v", paths)
	}

	empty, err := ParseLocalPaths(nil)
	if err != nil || empty != (LocalPaths{}) {
		t.Fatalf("empty document = %+v, %v", empty, err)
	}

	if _, err := ParseLocalPaths([]byte("{not json")); kindOf(t, err) != KindLocal {
		t.Errorf("malformed document = %v, want a local failure", err)
	}
}

func TestLoadLocalValuesReadsEverySource(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "env.json"), `{"DEPLOY_ENVIRONMENT":"local","APP_TENANT_STRICT":"false"}`)
	writeFile(t, filepath.Join(dir, "services.json"), `{
		"services": [
			{"name": "mongodb-replset", "credentials": {"hosts": {"a": "mongo-a"}, "port": 27017, "user": "svc", "password": "secret-value"}},
			{"name": "app-config", "credentials": {"aes_key": "passphrase"}}
		]
	}`)
	staticDir := filepath.Join(dir, "static")
	if err := os.Mkdir(staticDir, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	writeFile(t, filepath.Join(staticDir, "app-config_aes_key"), "legacy-passphrase")

	values, err := LoadLocalValues(LocalPaths{
		Environment: filepath.Join(dir, "env.json"),
		Services:    filepath.Join(dir, "services.json"),
		Static:      staticDir,
	}, envOf(nil))
	if err != nil {
		t.Fatalf("LoadLocalValues: %v", err)
	}

	want := map[string]string{
		"DEPLOY_ENVIRONMENT":       "local",
		"APP_TENANT_STRICT":        "false",
		"mongodb-replset.hosts.a":  "mongo-a",
		"mongodb-replset.port":     "27017",
		"mongodb-replset.user":     "svc",
		"mongodb-replset.password": "secret-value",
		"app-config.aes_key":       "passphrase",
	}
	for key, expected := range want {
		if got := values[key]; got != expected {
			t.Errorf("%s = %q, want %q", key, got, expected)
		}
	}
	// The declared static files are read but are not properties: the agent keeps
	// them beside the credentials and exposes them only through getConfig().
	if _, ok := values["app-config_aes_key"]; ok {
		t.Error("a declared static file must not become a property")
	}

	snapshot, err := Build(Inputs{CMS: values})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if got, _ := snapshot.Value("mongodb-replset.port"); got != "27017" {
		t.Errorf("resolved port = %q", got)
	}
}

func TestLoadLocalValuesAcceptsACapturedMount(t *testing.T) {
	// A captured cluster mount can be replayed locally: the services path may be
	// a directory of descriptors instead of the agent's JSON file.
	dir := t.TempDir()
	descriptorDir := filepath.Join(dir, "instances")
	if err := os.Mkdir(descriptorDir, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	writeInstance(t, descriptorDir, "azure-blob", map[string]string{
		"storage_account": "account",
		"sas_token":       "token",
		"container_name":  "documents",
	})

	values, err := LoadLocalValues(LocalPaths{Services: descriptorDir}, envOf(nil))
	if err != nil {
		t.Fatalf("LoadLocalValues: %v", err)
	}
	if values["azure-blob.container_name"] != "documents" {
		t.Errorf("values = %v", values)
	}
}

func TestLoadLocalValuesNamesWhatItCannotRead(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent.json")
	_, err := LoadLocalValues(LocalPaths{Environment: missing}, envOf(nil))
	if kindOf(t, err) != KindLocal {
		t.Fatalf("error = %v, want a local failure", err)
	}
	if !strings.Contains(err.Error(), "absent.json") {
		t.Errorf("error %q must name the file", err)
	}

	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "services.json"), `{"services":[{"credentials":{}}]}`)
	if _, err := LoadLocalValues(LocalPaths{Services: filepath.Join(dir, "services.json")}, envOf(nil)); err == nil {
		t.Error("a service entry without a name must be refused")
	}
}

func TestLoadOnceInLocalModeNeedsNoCMS(t *testing.T) {
	snapshot, err := LoadOnce(t.Context(), Options{
		Env:      envOf(map[string]string{"CONFIG_AGENT_IS_LOCAL_MODE": "true"}),
		Packaged: Values{"packaged": "value"},
	})
	if err != nil {
		t.Fatalf("LoadOnce: %v", err)
	}
	if got, _ := snapshot.Value("packaged"); got != "value" {
		t.Errorf("packaged value = %q", got)
	}
	if snapshot.Len() != 1 {
		t.Errorf("keys = %v, want only the packaged layer", snapshot.Keys())
	}
}

// The config service's own descriptor is transport, not configuration. Cluster
// mode excludes it in CredentialValues; a local replay of the same instances must
// exclude it by the same rule, or the transport secret enters the surface.
func TestTheLocalSourcesExcludeTheTransportInstance(t *testing.T) {
	dir := t.TempDir()
	mount := filepath.Join(dir, "instances")
	if err := os.Mkdir(mount, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	writeInstance(t, mount, DefaultConfigServiceName, map[string]string{
		"config_uri":      "https://config-service/config",
		"client_password": "transport-secret",
	})
	writeInstance(t, mount, "app-config", map[string]string{"aes_key": "passphrase"})

	fromMount, err := LoadLocalValues(LocalPaths{Services: mount}, envOf(nil))
	if err != nil {
		t.Fatalf("directory form: %v", err)
	}
	assertTransportAbsent(t, fromMount)

	jsonPath := filepath.Join(dir, "services.json")
	writeFile(t, jsonPath, `{
		"services": [
			{"name": "config-service", "credentials": {"config_uri": "https://config-service/config", "client_password": "transport-secret"}},
			{"name": "app-config", "credentials": {"aes_key": "passphrase"}}
		]
	}`)
	fromJSON, err := LoadLocalValues(LocalPaths{Services: jsonPath}, envOf(nil))
	if err != nil {
		t.Fatalf("json form: %v", err)
	}
	assertTransportAbsent(t, fromJSON)
}

// The exclusion follows the lookup name, which the agent lets the deployment
// override. A local replay that honours the override must exclude the overridden
// instance and not the default spelling.
func TestTheLocalExclusionFollowsTheOverriddenInstanceName(t *testing.T) {
	dir := t.TempDir()
	mount := filepath.Join(dir, "instances")
	if err := os.Mkdir(mount, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	writeInstance(t, mount, "transport", map[string]string{"client_password": "transport-secret"})
	writeInstance(t, mount, "app-config", map[string]string{"aes_key": "passphrase"})

	values, err := LoadLocalValues(LocalPaths{Services: mount}, envOf(map[string]string{
		"config_service_instance_name": "transport",
	}))
	if err != nil {
		t.Fatalf("LoadLocalValues: %v", err)
	}
	if _, ok := values["transport.client_password"]; ok {
		t.Error("the overridden transport instance must not reach the configuration surface")
	}
	if values["app-config.aes_key"] != "passphrase" {
		t.Errorf("the configuration instance is missing: %v", values)
	}
}

func assertTransportAbsent(t *testing.T, values Values) {
	t.Helper()
	for key := range values {
		if strings.HasPrefix(key, DefaultConfigServiceName+".") {
			t.Errorf("%s: the transport instance must not reach the configuration surface", key)
		}
	}
	if values["app-config.aes_key"] != "passphrase" {
		t.Errorf("the configuration instance is missing: %v", values)
	}
}
