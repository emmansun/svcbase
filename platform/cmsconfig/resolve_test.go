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
