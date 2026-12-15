package cmsconfig

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

// TestLoadOnceClusterMode drives the whole protocol in the order the agent uses
// it: descriptors, token, document, flatten, expand.
func TestLoadOnceClusterMode(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/auth/realms/cms/protocol/openid-connect/token":
			_, _ = w.Write([]byte(`{"access_token":"cluster-token","expires_in":3600}`))
		case "/config/" + testApplication:
			if got := r.Header.Get("Authorization"); got != "Bearer cluster-token" {
				t.Errorf("authorization = %q", got)
			}
			_, _ = w.Write([]byte(`{
				"static": {
					"version": "2026-11-30T03:00:00Z",
					"config": [
						{"name": "app-config_aes_key", "content": "legacy-passphrase"},
						{"name": "azure-notes", "content": "kept verbatim"}
					]
				},
				"tokens": {
					"mongo-instance-token": {
						"hosts": {"primary": "mongo-a", "secondary": "mongo-b"},
						"port": 27017,
						"replset_name": "rs0",
						"database": "app",
						"user": "svc",
						"password": "mongo-password-value"
					}
				}
			}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	dir := t.TempDir()
	writeInstance(t, dir, "config-service", map[string]string{
		"oauth_type":         "keycloak",
		"authentication_uri": server.URL,
		"realm":              "cms",
		"client_id":          "svc-client",
		"client_password":    "client-secret-value",
		"config_uri":         server.URL + "/config",
	})
	// The mount carries the key to the credential, not the credential: `hosts`
	// and the rest of the Mongo binding come from the document's tokens object.
	writeInstance(t, dir, "mongodb-replset", map[string]string{"token": "mongo-instance-token"})
	writeInstance(t, dir, "azure-blob", map[string]string{
		"storage_account": "storageaccount",
		"sas_token":       "sv=2021&sig=signature",
		"container_name":  "documents",
	})

	snapshot, err := LoadOnce(context.Background(), Options{
		Env: envOf(map[string]string{
			"KUBERNETES_SERVICE_HOST": "10.0.0.1",
			"cms_pod_name":            testPodName,
		}),
		DescriptorDir: dir,
		Client:        server.Client(),
		Sleep:         func(context.Context, time.Duration) error { return nil },
		Packaged: Values{
			"azure.containername":             "${azure-blob.container_name}",
			"azure.storage.connection-string": "BlobEndpoint=https://${azure-blob.storage_account}.blob.core.windows.net/;SharedAccessSignature=${azure-blob.sas_token}",
			"app.tenant.strict":               "true",
		},
	})
	if err != nil {
		t.Fatalf("LoadOnce: %v", err)
	}

	if got, want := snapshot.Version(), "2026-11-30T03:00:00Z"; got != want {
		t.Errorf("version = %q, want %q", got, want)
	}
	want := map[string]string{
		"mongodb-replset.hosts.primary":   "mongo-a",
		"mongodb-replset.port":            "27017",
		"mongodb-replset.database":        "app",
		"azure.containername":             "documents",
		"azure.storage.connection-string": "BlobEndpoint=https://storageaccount.blob.core.windows.net/;SharedAccessSignature=sv=2021&sig=signature",
	}
	for key, expected := range want {
		if got, ok := snapshot.Value(key); !ok || got != expected {
			t.Errorf("%s = %q (present %t), want %q", key, got, ok, expected)
		}
	}
	// The document's static half is not configuration: both agents expose it only
	// through ConfigAgent.getConfig(name), never as a property.
	for _, absent := range []string{"app-config_aes_key", "azure-notes"} {
		if _, ok := snapshot.Value(absent); ok {
			t.Errorf("%s: a static config entry must not become configuration", absent)
		}
	}
	// The token is a key into the document, not a credential of its own.
	if _, ok := snapshot.Value("mongodb-replset.token"); ok {
		t.Error("the token that names the credential must not become configuration")
	}
	// The descriptor for the config service itself is credentials, not
	// configuration: its client secret must never be materialised.
	if _, ok := snapshot.Value("config-service.client_password"); ok {
		t.Error("the config-service descriptor must not become configuration")
	}
	// The snapshot names the configuration instances and hands each one's
	// credentials back without its prefix, transport instance excluded.
	instances := snapshot.Instances()
	if len(instances) != 2 || instances[0] != "azure-blob" || instances[1] != "mongodb-replset" {
		t.Errorf("instances = %v, want the configuration instances without the transport", instances)
	}
	mongo := snapshot.Instance("mongodb-replset")
	if mongo["hosts.primary"] != "mongo-a" || mongo["port"] != "27017" {
		t.Errorf("mongodb-replset = %v", mongo)
	}
	if transport := snapshot.Instance("config-service"); len(transport) != 0 {
		t.Errorf("transport instance = %v, want empty", transport)
	}
}

// A live descriptor has exactly five fields — no `realm` — and an eight-byte
// `oauth_type`, which is the azure-ad flow. This drives that shape end to end: the
// mount, the MSAL form, the application segment, the nested envelope and the Mongo
// binding, so a missing `realm` cannot be what stops the load.
func TestLoadOnceAzureADWithoutRealm(t *testing.T) {
	const clientID = "7c1d3f6e-1a2b-4c5d-8e9f-0a1b2c3d4e5f"
	var form url.Values
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oauth2/v2.0/token":
			if err := r.ParseForm(); err != nil {
				t.Errorf("parse form: %v", err)
			}
			form = r.PostForm
			_, _ = w.Write([]byte(`{"access_token":"azure-token","expires_in":3599}`))
		case "/config/" + testApplication:
			if got := r.Header.Get("Authorization"); got != "Bearer azure-token" {
				t.Errorf("authorization = %q", got)
			}
			_, _ = w.Write([]byte(`{
				"static": {"version": "11"},
				"tokens": {
					"mongo-token": {"hosts": {"primary": "mongo-a"}, "port": 27017, "database": "app"}
				}
			}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	dir := t.TempDir()
	writeInstance(t, dir, "config-service", map[string]string{
		"authentication_uri": server.URL,
		"client_id":          clientID,
		"client_password":    "client-secret-value",
		"config_uri":         server.URL + "/config",
		"oauth_type":         "azure-ad",
	})
	writeInstance(t, dir, "mongodb-replset", map[string]string{"token": "mongo-token"})

	snapshot, err := LoadOnce(context.Background(), Options{
		Env:           envOf(map[string]string{"KUBERNETES_SERVICE_HOST": "10.0.0.1", "cms_pod_name": testPodName}),
		DescriptorDir: dir,
		Client:        server.Client(),
	})
	if err != nil {
		t.Fatalf("LoadOnce: %v", err)
	}
	// MSAL asks for the client registration itself, which is why the flow needs
	// no realm: the authority names the tenant and the scope names the resource.
	if got, want := form.Get("scope"), clientID+"/.default"; got != want {
		t.Errorf("scope = %q, want %q", got, want)
	}
	if got := form.Get("grant_type"); got != "client_credentials" {
		t.Errorf("grant_type = %q", got)
	}
	if got := form.Get("client_secret"); got != "client-secret-value" {
		t.Errorf("client_secret = %q, want the descriptor's client_password", got)
	}
	if got, ok := snapshot.Value("mongodb-replset.port"); !ok || got != "27017" {
		t.Errorf("port = %q (present %t)", got, ok)
	}
	if got, _ := snapshot.Value("mongodb-replset.hosts.primary"); got != "mongo-a" {
		t.Errorf("hosts.primary = %q", got)
	}
}

func TestLoadOnceClusterModeFailsWithoutDescriptors(t *testing.T) {
	_, err := LoadOnce(context.Background(), Options{
		Env:           envOf(map[string]string{"KUBERNETES_SERVICE_HOST": "10.0.0.1"}),
		DescriptorDir: t.TempDir(),
	})
	if kind := kindOf(t, err); kind != KindDescriptor {
		t.Fatalf("kind = %s, want %s", kind, KindDescriptor)
	}
}

func TestLoadOnceClusterModeFailsWithoutConfigService(t *testing.T) {
	dir := t.TempDir()
	writeInstance(t, dir, "mongodb-replset", map[string]string{"token": "unanswered-token"})
	_, err := LoadOnce(context.Background(), Options{
		Env:           envOf(map[string]string{"KUBERNETES_SERVICE_HOST": "10.0.0.1"}),
		DescriptorDir: dir,
	})
	if kind := kindOf(t, err); kind != KindDescriptor {
		t.Fatalf("kind = %s, want %s", kind, KindDescriptor)
	}
}

func TestSourceStampsTheGeneration(t *testing.T) {
	source := NewSource(Options{
		Env:      envOf(map[string]string{"CONFIG_AGENT_IS_LOCAL_MODE": "true"}),
		Packaged: Values{"k": "v"},
	})
	snapshot, err := source.Load(context.Background(), 7)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if snapshot.Generation() != 7 {
		t.Errorf("generation = %d, want 7", snapshot.Generation())
	}
}
