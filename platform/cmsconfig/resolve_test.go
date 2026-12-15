package cmsconfig

import (
	"strings"
	"testing"
)

func TestBuildExpandsThePackagedIndirections(t *testing.T) {
	// The two indirection chains a packaged properties file defines.
	packaged := Values{
		"azure.storage.connection-string": "BlobEndpoint=https://${azure-blob.storage_account}.blob.core.windows.net/;SharedAccessSignature=${azure-blob.sas_token}",
		"azure.containername":             "${azure-blob.container_name}",
		"ali.endpoint":                    "${ali-oss.endpoint}",
		"app-config.aes_key":              "${app-config.aes_key:${app-config_aes_key:}}",
		"app.tenant.strict":               "true",
	}
	cms := Values{
		"azure-blob.storage_account": "storageaccount",
		"azure-blob.sas_token":       "sv=2021&sig=signature",
		"azure-blob.container_name":  "documents",
		"ali-oss.endpoint":           "oss-cn-shanghai.aliyuncs.com",
		"app-config.aes_key":         "dotted-passphrase",
	}

	snapshot, err := Build(Inputs{CMS: cms, Packaged: packaged, Version: "1"})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	want := map[string]string{
		"azure.storage.connection-string": "BlobEndpoint=https://storageaccount.blob.core.windows.net/;SharedAccessSignature=sv=2021&sig=signature",
		"azure.containername":             "documents",
		"ali.endpoint":                    "oss-cn-shanghai.aliyuncs.com",
		"app-config.aes_key":              "dotted-passphrase",
		"app.tenant.strict":               "true",
	}
	for key, expected := range want {
		if got, ok := snapshot.Value(key); !ok || got != expected {
			t.Errorf("%s = %q (present %t), want %q", key, got, ok, expected)
		}
	}
}

func TestBuildUsesTheLegacyAESKeyOnlyWhenTheDottedOneIsAbsent(t *testing.T) {
	// The fallback is a reader rule (AESEncryptUtil), not a property definition:
	// the dotted key wins, the legacy underscore key is the fallback, and both
	// blank leaves the passphrase empty.
	legacy, err := Build(Inputs{CMS: Values{"app-config_aes_key": "legacy-passphrase"}})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if got, ok := legacy.FirstNonEmpty("app-config.aes_key", "app-config_aes_key"); !ok || got != "legacy-passphrase" {
		t.Errorf("fallback = %q, want the legacy passphrase", got)
	}

	both, err := Build(Inputs{CMS: Values{
		"app-config.aes_key": "dotted-passphrase",
		"app-config_aes_key": "legacy-passphrase",
	}})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if got, _ := both.FirstNonEmpty("app-config.aes_key", "app-config_aes_key"); got != "dotted-passphrase" {
		t.Errorf("passphrase = %q, want the dotted key", got)
	}

	empty, err := Build(Inputs{CMS: Values{"app-config_aes_key": ""}})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if _, ok := empty.FirstNonEmpty("app-config.aes_key", "app-config_aes_key"); ok {
		t.Error("both keys blank must report no passphrase")
	}
}

func TestBuildPrecedenceCMSOverPackagedOverEnvironment(t *testing.T) {
	snapshot, err := Build(Inputs{
		CMS:      Values{"app.tenant.strict": "false", "spring.profiles.active": "${DEPLOY_ENVIRONMENT}"},
		Packaged: Values{"app.tenant.strict": "true", "management.endpoint.health.show-details": "ALWAYS"},
		Env: envOf(map[string]string{
			"DEPLOY_ENVIRONMENT": "production",
			"app.tenant.strict":  "true",
		}),
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if got, _ := snapshot.Value("app.tenant.strict"); got != "false" {
		t.Errorf("tenant strict = %q, want the CMS value", got)
	}
	if got, _ := snapshot.Value("spring.profiles.active"); got != "production" {
		t.Errorf("profile = %q, want the environment value", got)
	}
	if _, ok := snapshot.Value("DEPLOY_ENVIRONMENT"); ok {
		t.Error("environment values must not be materialised into the snapshot")
	}
}

func TestBuildFollowsReferencesAcrossLayers(t *testing.T) {
	snapshot, err := Build(Inputs{
		CMS: Values{
			"a.first":  "left",
			"a.second": "right",
		},
		Packaged: Values{"combined": "${a.first}-${a.second}", "nested": "x${combined}y"},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if got, _ := snapshot.Value("combined"); got != "left-right" {
		t.Errorf("combined = %q", got)
	}
	if got, _ := snapshot.Value("nested"); got != "xleft-righty" {
		t.Errorf("nested = %q", got)
	}
}

func TestBuildRejectsCyclesAndUnresolvedReferences(t *testing.T) {
	t.Run("cycle", func(t *testing.T) {
		_, err := Build(Inputs{CMS: Values{"a": "${b}", "b": "${a}"}})
		if kindOf(t, err) != KindMissing {
			t.Fatalf("want a missing-key failure, got %v", err)
		}
		if !strings.Contains(err.Error(), "cyclic") {
			t.Errorf("error %q must name the cycle", err)
		}
	})

	t.Run("self reference", func(t *testing.T) {
		_, err := Build(Inputs{CMS: Values{"a": "${a}"}})
		if err == nil || !strings.Contains(err.Error(), "cyclic") {
			t.Fatalf("error = %v, want a cycle", err)
		}
	})

	t.Run("unresolved", func(t *testing.T) {
		_, err := Build(Inputs{Packaged: Values{"azure.containername": "${azure-blob.container_name}"}})
		if err == nil {
			t.Fatal("want an error")
		}
		if !strings.Contains(err.Error(), "azure.containername") {
			t.Errorf("error %q must name the key being resolved", err)
		}
		if !strings.Contains(err.Error(), "azure-blob.container_name") {
			t.Errorf("error %q must name the missing reference", err)
		}
	})

	t.Run("unterminated", func(t *testing.T) {
		if _, err := Build(Inputs{CMS: Values{"a": "${b"}}); err == nil {
			t.Fatal("want an error")
		}
	})
}

func TestBuildDoesNotParseStaticConfigContent(t *testing.T) {
	document := Document{Version: "3", Files: []File{
		{Name: "app-config_aes_key", Content: "passphrase-without-a-key"},
		{Name: "properties-file", Content: "first=1\nsecond=2"},
	}}
	values := StaticValues(document)
	if values["app-config_aes_key"] != "passphrase-without-a-key" {
		t.Errorf("value = %q", values["app-config_aes_key"])
	}
	if values["properties-file"] != "first=1\nsecond=2" {
		t.Error("content must be kept verbatim, the agent does not parse it")
	}
}

func TestSnapshotIsSortedAndReadOnly(t *testing.T) {
	snapshot, err := Build(Inputs{CMS: Values{"b": "2", "a": "1"}})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	keys := snapshot.Keys()
	if len(keys) != 2 || keys[0] != "a" || keys[1] != "b" {
		t.Fatalf("keys = %v, want sorted", keys)
	}
	keys[0] = "mutated"
	if again := snapshot.Keys(); again[0] != "a" {
		t.Error("Keys must return a copy")
	}
	if snapshot.Len() != 2 {
		t.Errorf("len = %d", snapshot.Len())
	}
	if !strings.Contains(snapshot.String(), "keys=2") || strings.Contains(snapshot.String(), "passphrase") {
		t.Errorf("summary = %q", snapshot.String())
	}
	var nilSnapshot *Snapshot
	if value, ok := nilSnapshot.Value("a"); ok || value != "" {
		t.Error("a nil snapshot holds nothing")
	}
}

// A Spring fallback `#{null}` says "absent when the key is missing". It must
// not be handed back as a literal, and its closing brace must not survive in the
// value when the key is present.
func TestBuildResolvesSpelNullFallbacks(t *testing.T) {
	snapshot, err := Build(Inputs{
		CMS: Values{"orders-db.replica_set": "rs0"},
		Packaged: Values{
			"present": "${orders-db.replica_set:#{null}}",
			"absent":  "${orders-db.missing:#{null}}",
			"nested":  "${orders-db.missing:${orders-db.replica_set:#{null}}}",
			"plain":   "${orders-db.missing:}",
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	want := map[string]string{
		"present": "rs0",
		"absent":  "",
		"nested":  "rs0",
		"plain":   "",
	}
	for key, expected := range want {
		got, ok := snapshot.Value(key)
		if !ok || got != expected {
			t.Errorf("%s = %q (present %t), want %q", key, got, ok, expected)
		}
	}
	empty, err := Build(Inputs{Packaged: Values{"k": "${missing:#{null}}"}})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if got, ok := empty.Value("k"); !ok || got != "" {
		t.Errorf("k = %q (present %t), want a materialised empty default like ${key:}", got, ok)
	}
}

func TestBuildRefusesSpelDefaultsOtherThanNull(t *testing.T) {
	packaged := Values{"port": "${orders-db.port:#{T(java.lang.Integer).MAX_VALUE}}"}
	_, err := Build(Inputs{Packaged: packaged})
	if kindOf(t, err) != KindMissing {
		t.Fatalf("error = %v, want a missing-key failure", err)
	}
	for _, fragment := range []string{"port", "SpEL"} {
		if !strings.Contains(err.Error(), fragment) {
			t.Errorf("error %q must mention %q", err, fragment)
		}
	}
	// A default is only evaluated when the key is missing, so a present key is
	// not refused for its unused expression.
	present, err := Build(Inputs{
		CMS:      Values{"orders-db.port": "27017"},
		Packaged: packaged,
	})
	if err != nil {
		t.Fatalf("Build with the key present: %v", err)
	}
	if got, _ := present.Value("port"); got != "27017" {
		t.Errorf("port = %q, want the key's value", got)
	}
}

func TestSnapshotPublishesInstancesAndTheirCredentials(t *testing.T) {
	snapshot, err := Build(Inputs{
		CMS: Values{
			"orders-db.hosts.0": "db-a",
			"orders-db.hosts.1": "db-b",
			"orders-db.port":    "27017",
			"cache.hosts.0":     "cache-a",
		},
		Instances: []string{"orders-db", "cache", "orders-db", " "},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	instances := snapshot.Instances()
	if len(instances) != 2 || instances[0] != "cache" || instances[1] != "orders-db" {
		t.Fatalf("instances = %v, want sorted unique names", instances)
	}
	instances[0] = "mutated"
	if again := snapshot.Instances(); again[0] != "cache" {
		t.Error("Instances must return a copy")
	}
	orders := snapshot.Instance("orders-db")
	want := map[string]string{"hosts.0": "db-a", "hosts.1": "db-b", "port": "27017"}
	if len(orders) != len(want) {
		t.Fatalf("orders-db = %v", orders)
	}
	for key, expected := range want {
		if orders[key] != expected {
			t.Errorf("orders-db[%s] = %q, want %q", key, orders[key], expected)
		}
	}
	orders["port"] = "mutated"
	if again := snapshot.Instance("orders-db"); again["port"] != "27017" {
		t.Error("Instance must return a copy")
	}
	if got := snapshot.Instance("cache"); len(got) != 1 || got["hosts.0"] != "cache-a" {
		t.Errorf("cache = %v", got)
	}
	if got := snapshot.Instance("absent"); len(got) != 0 {
		t.Errorf("unknown instance = %v, want empty", got)
	}
	var nilSnapshot *Snapshot
	if nilSnapshot.Instances() != nil || len(nilSnapshot.Instance("orders-db")) != 0 {
		t.Error("a nil snapshot publishes nothing")
	}
}

// A variable set to an empty string is set: Spring's property source answers ""
// and never consults the placeholder default. Deployments clear defaulted
// endpoints that way (`URL=`), so a blank value treated as unset would resolve
// such a key back to its defaulted endpoint.
func TestBuildTreatsAnEmptyEnvironmentVariableAsSet(t *testing.T) {
	snapshot, err := Build(Inputs{
		Packaged: Values{
			"user-profile-url": "${USER_PROFILE_URL:https://default.example/profile}",
			"direct":           "${USER_PROFILE_URL}",
		},
		Env: envOf(map[string]string{"USER_PROFILE_URL": ""}),
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	for _, key := range []string{"user-profile-url", "direct"} {
		if got, ok := snapshot.Value(key); !ok || got != "" {
			t.Errorf("%s = %q (present %t), want the empty environment value", key, got, ok)
		}
	}
	unset, err := Build(Inputs{
		Packaged: Values{"user-profile-url": "${USER_PROFILE_URL:https://default.example/profile}"},
		Env:      envOf(nil),
	})
	if err != nil {
		t.Fatalf("Build with the variable unset: %v", err)
	}
	if got, _ := unset.Value("user-profile-url"); got != "https://default.example/profile" {
		t.Errorf("user-profile-url = %q, want the default when the variable is unset", got)
	}
}

// Instance reads the credential layer only: a packaged property whose dotted
// name starts with a published instance's prefix is application configuration,
// not an instance credential, even though the flat snapshot still resolves it.
func TestInstanceReadsTheCredentialLayerOnly(t *testing.T) {
	snapshot, err := Build(Inputs{
		CMS: Values{
			"orders-db.port":  "27017",
			"orders-db.user":  "svc",
			"orders-db.blank": "",
		},
		Packaged: Values{
			"orders-db.pool.max": "16",
			"orders-db.port":     "9999",
			"orders-db.blank":    "from-packaged",
		},
		Instances: []string{"orders-db"},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	orders := snapshot.Instance("orders-db")
	want := map[string]string{"port": "27017", "user": "svc"}
	if len(orders) != len(want) {
		t.Fatalf("orders-db = %v, want only the credential keys %v", orders, want)
	}
	for key, expected := range want {
		if orders[key] != expected {
			t.Errorf("orders-db[%s] = %q, want %q", key, orders[key], expected)
		}
	}
	// The flat snapshot keeps resolving the packaged keys as before.
	if got, _ := snapshot.Value("orders-db.pool.max"); got != "16" {
		t.Errorf("orders-db.pool.max = %q, want the packaged value", got)
	}
	if got, _ := snapshot.Value("orders-db.blank"); got != "from-packaged" {
		t.Errorf("orders-db.blank = %q, want the packaged value", got)
	}
}

func TestInstanceRefusesANameThatIsNotAPublishedInstance(t *testing.T) {
	snapshot, err := Build(Inputs{
		CMS:       Values{"orders-db.port": "27017"},
		Packaged:  Values{"extra.setting": "value", "unregistered.port": "8080"},
		Instances: []string{"orders-db"},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if got := snapshot.Instance("orders-db"); got["port"] != "27017" {
		t.Errorf("orders-db = %v", got)
	}
	// A packaged property whose prefix spells a name is not an instance, even
	// when only some instances are published or none are named at all.
	for _, name := range []string{"extra", "unregistered"} {
		if got := snapshot.Instance(name); len(got) != 0 {
			t.Errorf("Instance(%q) = %v, want empty: a packaged property is not an instance", name, got)
		}
	}
	unnamed, err := Build(Inputs{Packaged: Values{"unregistered.port": "8080"}})
	if err != nil {
		t.Fatalf("Build without instances: %v", err)
	}
	if got := unnamed.Instance("unregistered"); len(got) != 0 {
		t.Errorf("Instance with no published instances = %v, want empty", got)
	}
}

func TestCredentialValuesFlattenTheInstancesOnly(t *testing.T) {
	descriptors := Descriptors{
		"app-config":     {Name: "app-config", Fields: map[string]any{"aes_key": "from-descriptor"}},
		"config-service": {Name: "config-service", Fields: map[string]any{"client_password": "transport-secret"}},
		"azure-blob":     {Name: "azure-blob", Fields: map[string]any{"storage_account": "account"}},
	}
	document := Document{Files: []File{
		{Name: "app-config.aes_key", Content: "from-document"},
		{Name: "only-in-document", Content: "kept"},
	}}
	values := CredentialValues(descriptors, document, envOf(nil))
	if values["app-config.aes_key"] != "from-descriptor" {
		t.Errorf("value = %q, want the descriptor", values["app-config.aes_key"])
	}
	// The static half of the document is not a layer: both agents keep it beside
	// the credentials and expose it only through getConfig(), never through the
	// Environment, so an entry no descriptor defines may not become a property.
	if _, ok := values["only-in-document"]; ok {
		t.Error("the static config files must not become properties")
	}
	if values["azure-blob.storage_account"] != "account" {
		t.Error("every instance descriptor except the config service is configuration")
	}
	if _, ok := values["config-service.client_password"]; ok {
		t.Error("the transport credentials must not reach the configuration surface")
	}
}
