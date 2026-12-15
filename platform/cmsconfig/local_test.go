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

// The Java local handler does not read a fixed top-level key: it parses every
// top-level array value as a service list and logs (does not refuse) entries that
// are not arrays. A file that uses another spelling for the same list, with a
// metadata key beside it, must resolve identically.
func TestLocalServicesReadAnyTopLevelArray(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "backing_services.json")
	writeFile(t, path, `{
		"_note": "metadata beside the service list is skipped",
		"SERVICE": [
			{"name": "orders-db", "credentials": {"hosts": {"host1": "db-a", "host2": "db-b"}, "port": 27017, "replica_set": "rs0"}},
			{"name": "config-service", "credentials": {"client_password": "transport-secret"}}
		],
		"LEGACY": [
			{"name": "cache", "credentials": {"endpoint": "cache:6379"}}
		]
	}`)
	values, err := LoadLocalValues(LocalPaths{Services: path}, envOf(nil))
	if err != nil {
		t.Fatalf("LoadLocalValues: %v", err)
	}
	want := map[string]string{
		"orders-db.hosts.host1": "db-a",
		"orders-db.hosts.host2": "db-b",
		"orders-db.port":        "27017",
		"orders-db.replica_set": "rs0",
		"cache.endpoint":        "cache:6379",
	}
	for key, expected := range want {
		if got := values[key]; got != expected {
			t.Errorf("%s = %q, want %q", key, got, expected)
		}
	}
	if _, ok := values["config-service.client_password"]; ok {
		t.Error("the transport instance must not reach the configuration surface")
	}
}

func TestLocalServicesRejectAFileWithNoInstances(t *testing.T) {
	dir := t.TempDir()
	for name, body := range map[string]string{
		"only metadata": `{"_note": "no list here"}`,
		"empty list":    `{"services": []}`,
		"not an object": `["not", "an", "object"]`,
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(dir, "services.json")
			writeFile(t, path, body)
			_, err := LoadLocalValues(LocalPaths{Services: path}, envOf(nil))
			if kindOf(t, err) != KindLocal {
				t.Fatalf("error = %v, want a local failure", err)
			}
			if !strings.Contains(err.Error(), "services.json") {
				t.Errorf("error %q must name the file", err)
			}
			if strings.Contains(body, "_note") && !strings.Contains(err.Error(), "_note") {
				t.Errorf("error %q must name the skipped top-level key", err)
			}
		})
	}
}

func TestLoadLocalReturnsInstanceNames(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "services.json")
	writeFile(t, path, `{
		"services": [
			{"name": "orders-db", "credentials": {"port": 27017}},
			{"name": "config-service", "credentials": {"client_password": "transport-secret"}},
			{"name": "app-config", "credentials": {"aes_key": "passphrase"}}
		]
	}`)
	values, instances, err := LoadLocal(LocalPaths{Services: path}, envOf(nil))
	if err != nil {
		t.Fatalf("LoadLocal: %v", err)
	}
	if len(instances) != 2 || instances[0] != "app-config" || instances[1] != "orders-db" {
		t.Fatalf("instances = %v, want the configuration instances sorted", instances)
	}
	if values["orders-db.port"] != "27017" {
		t.Errorf("values = %v", values)
	}
}

func TestLoadOnceLocalPublishesInstanceNames(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "services.json")
	writeFile(t, path, `{
		"SERVICE": [
			{"name": "orders-db", "credentials": {"hosts": {"host1": "db-a"}, "port": 27017}},
			{"name": "config-service", "credentials": {"client_password": "transport-secret"}},
			{"name": "app-config", "credentials": {"aes_key": "passphrase"}}
		]
	}`)
	snapshot, err := LoadOnce(t.Context(), Options{
		Env:        envOf(map[string]string{"CONFIG_AGENT_IS_LOCAL_MODE": "true"}),
		LocalPaths: &LocalPaths{Services: path},
	})
	if err != nil {
		t.Fatalf("LoadOnce: %v", err)
	}
	instances := snapshot.Instances()
	if len(instances) != 2 || instances[0] != "app-config" || instances[1] != "orders-db" {
		t.Fatalf("instances = %v, want the configuration instances sorted", instances)
	}
	orders := snapshot.Instance("orders-db")
	if orders["port"] != "27017" || orders["hosts.host1"] != "db-a" {
		t.Errorf("orders-db = %v", orders)
	}
	if _, ok := orders["orders-db.port"]; ok {
		t.Error("Instance must strip the instance prefix")
	}
	orders["port"] = "mutated"
	if again := snapshot.Instance("orders-db"); again["port"] != "27017" {
		t.Error("Instance must return a copy")
	}
	if transport := snapshot.Instance("config-service"); len(transport) != 0 {
		t.Errorf("transport instance = %v, want empty", transport)
	}
	if unknown := snapshot.Instance("absent"); len(unknown) != 0 {
		t.Errorf("unknown instance = %v, want empty", unknown)
	}
}

func TestResolverDelegatesInstanceAccessors(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "services.json")
	writeFile(t, path, `{"services":[{"name":"orders-db","credentials":{"port":27017}}]}`)
	source := NewSource(Options{
		Env:        envOf(map[string]string{"CONFIG_AGENT_IS_LOCAL_MODE": "true"}),
		LocalPaths: &LocalPaths{Services: path},
	})
	resolver, err := NewResolver(source, 1)
	if err != nil {
		t.Fatalf("NewResolver: %v", err)
	}
	if len(resolver.Instances()) != 0 {
		t.Error("an unloaded resolver lists no instance")
	}
	if err := resolver.Load(t.Context()); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := resolver.Instances(); len(got) != 1 || got[0] != "orders-db" {
		t.Errorf("instances = %v, want [orders-db]", got)
	}
	if got := resolver.Instance("orders-db"); got["port"] != "27017" {
		t.Errorf("orders-db = %v", got)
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
