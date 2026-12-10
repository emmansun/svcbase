package cmsconfig

import (
	"reflect"
	"strings"
	"testing"
)

func TestTheCredentialLayerSpellingResolvesAReference(t *testing.T) {
	// The payload publishes camelCase, the property file chains the kebab name
	// the Java service read. Spring folded the two spellings, so the chain
	// resolved there; this is the same fold, in the resolver rather than in
	// every service's property layer.
	cms := Values{
		"vault.accessKeyId":     "id",
		"vault.accessKeySecret": "secret",
		"vault.bucketName":      "bucket",
	}
	packaged := Values{
		"oss.access-key-id": "${vault.access-key-id}",
		"oss.access-secret": "${vault.access_key_secret}",
		"oss.bucket":        "${vault.BUCKET-NAME}",
	}

	snapshot, err := Build(Inputs{CMS: cms, Packaged: packaged})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	want := map[string]string{
		"oss.access-key-id": "id",
		"oss.access-secret": "secret",
		"oss.bucket":        "bucket",
	}
	for key, expected := range want {
		if got, ok := snapshot.Value(key); !ok || got != expected {
			t.Errorf("%s = %q (present %t), want %q", key, got, ok, expected)
		}
	}

	// The lookups that needed the fold are reported, names only, in a stable
	// order: this is what a service logs so a renamed platform field is visible.
	wantMatches := []RelaxedMatch{
		{Key: "vault.BUCKET-NAME", Published: "vault.bucketName"},
		{Key: "vault.access-key-id", Published: "vault.accessKeyId"},
		{Key: "vault.access_key_secret", Published: "vault.accessKeySecret"},
	}
	if got := snapshot.Relaxed(); !reflect.DeepEqual(got, wantMatches) {
		t.Errorf("Relaxed() = %v, want %v", got, wantMatches)
	}
}

func TestAnExactSpellingWinsOverARelaxedOne(t *testing.T) {
	// Both spellings are published. The exact one answers, and the fold is never
	// consulted, so the ambiguity of two payload keys that fold together does not
	// apply to a key this deployment names exactly.
	cms := Values{
		"vault.access-key-id": "exact",
		"vault.accessKeyId":   "folded",
	}
	packaged := Values{"oss.key": "${vault.access-key-id}"}

	snapshot, err := Build(Inputs{CMS: cms, Packaged: packaged})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if got, _ := snapshot.Value("oss.key"); got != "exact" {
		t.Errorf("oss.key = %q, want the exactly spelled credential", got)
	}
	if got := snapshot.Relaxed(); len(got) != 0 {
		t.Errorf("Relaxed() = %v, want no lookup to have needed the fold", got)
	}
}

func TestAnExactPackagedKeyBeatsARelaxedCredential(t *testing.T) {
	// Credentials are the higher-priority source, but only when a key is defined
	// there. A property this service defines itself, spelled exactly, is not
	// silently replaced by a credential that merely folds the same way.
	cms := Values{"vault.accessKeyId": "from-credentials"}
	packaged := Values{
		"vault.access-key-id": "from-packaged",
		"oss.key":             "${vault.access-key-id}",
	}

	snapshot, err := Build(Inputs{CMS: cms, Packaged: packaged})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if got, _ := snapshot.Value("oss.key"); got != "from-packaged" {
		t.Errorf("oss.key = %q, want the packaged definition", got)
	}
}

func TestTwoPayloadKeysThatFoldTogetherAreNamedNotGuessed(t *testing.T) {
	cms := Values{
		"vault.accessKeyId":   "one",
		"vault.access_key_id": "two",
	}
	packaged := Values{"app.key": "${vault.access-key-id}"}

	_, err := Build(Inputs{CMS: cms, Packaged: packaged})
	if err == nil {
		t.Fatal("Build resolved a reference that two payload keys answer")
	}
	for _, want := range []string{"ambiguous", "vault.accessKeyId", "vault.access_key_id"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
}

func TestThePackagedLayerIsNotRelaxed(t *testing.T) {
	// The fold exists for the names a platform chooses, not for this service's
	// own properties: folding those would turn every separator typo into a
	// silent substitution.
	packaged := Values{
		"settings.sastoken": "literal",
		"app.key":           "${settings.sas-token}",
	}

	_, err := Build(Inputs{Packaged: packaged})
	if err == nil {
		t.Fatal("Build folded a packaged key, which it must not")
	}
	if !strings.Contains(err.Error(), "unresolved reference ${settings.sas-token}") {
		t.Errorf("error = %v, want an unresolved reference to the misspelled key", err)
	}
}

func TestABlankPayloadValueIsNotARelaxedMatch(t *testing.T) {
	cms := Values{"vault.accessKeyId": "   "}
	packaged := Values{"app.key": "${vault.access-key-id}"}

	_, err := Build(Inputs{CMS: cms, Packaged: packaged})
	if err == nil {
		t.Fatal("Build treated a blank credential as a value")
	}
	if !strings.Contains(err.Error(), "unresolved reference ${vault.access-key-id}") {
		t.Errorf("error = %v, want the reference to stay unresolved", err)
	}
}

func TestFoldedNameKeepsDotsSoInstanceBoundariesStayDistinct(t *testing.T) {
	cases := map[string]string{
		"vault.access-key-id": "vault.accesskeyid",
		"vault.accessKeyId":   "vault.accesskeyid",
		"vault.access_key_id": "vault.accesskeyid",
		"VAULT.ACCESS-KEY-ID": "vault.accesskeyid",
		"vault.ports.smf":     "vault.ports.smf",
		"vault.hosts.0":       "vault.hosts.0",
	}
	for name, want := range cases {
		if got := foldedName(name); got != want {
			t.Errorf("foldedName(%q) = %q, want %q", name, got, want)
		}
	}
	// Folding the dot would let these two collide, and they name different
	// instances' different attributes.
	if foldedName("a.bc") == foldedName("ab.c") {
		t.Error("foldedName collapsed the instance boundary")
	}
}
