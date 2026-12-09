package cmsconfig

import (
	"strings"
	"testing"
)

func TestScrubberRemovesEveryKnownValue(t *testing.T) {
	// A diagnostic assembled from a driver message and an endpoint can carry a
	// credential; the scrubber is the last line of defence.
	password := "Pa55w0rd-with-length"
	token := "eyJhbGciOiJIUzI1NiJ9.payload"
	connectionString := "mongodb://svc:Pa55w0rd-with-length@mongo-a:27017/app"
	scrubber := NewScrubber(password, token, connectionString)

	message := "dial failed: " + connectionString + " using " + token + " for " + password
	scrubbed := scrubber.Text(message)

	for _, secret := range []string{password, token, connectionString} {
		if strings.Contains(scrubbed, secret) {
			t.Errorf("scrubbed message %q still contains %q", scrubbed, secret)
		}
	}
	if !strings.Contains(scrubbed, Redacted) {
		t.Error("the scrubber must leave a marker behind")
	}
}

func TestScrubberIgnoresValuesTooShortToBeSecrets(t *testing.T) {
	// "true", "80" and "app" appear in ordinary diagnostics; redacting them would
	// hide the message instead of the secret.
	scrubber := NewScrubber("true", "80", "app")
	message := "port 80 tenant app strict true"
	if got := scrubber.Text(message); got != message {
		t.Errorf("message = %q, want it untouched", got)
	}
}

func TestScrubberHandlesNilAndErrors(t *testing.T) {
	var nilScrubber *Scrubber
	if got := nilScrubber.Text("unchanged"); got != "unchanged" {
		t.Errorf("nil scrubber = %q", got)
	}
	if err := nilScrubber.Error(nil); err != nil {
		t.Errorf("nil error = %v", err)
	}

	scrubber := NewScrubber("s3cr3t-value")
	err := scrubber.Errorf("cannot use %s here", "s3cr3t-value")
	if strings.Contains(err.Error(), "s3cr3t-value") {
		t.Errorf("error %q discloses the value", err)
	}
	if wrapped := scrubber.Error(err); strings.Contains(wrapped.Error(), "s3cr3t-value") {
		t.Errorf("wrapped error %q discloses the value", wrapped)
	}
}

func TestErrorRendersKeyNamesOnly(t *testing.T) {
	err := fail(KindMissing, "resolve", "azure.storage.connection-string", nil)
	if got, want := err.Error(), "cmsconfig: missing-key: resolve azure.storage.connection-string"; got != want {
		t.Errorf("error = %q, want %q", got, want)
	}
	if kind := err.ErrorKind(); kind != KindMissing {
		t.Errorf("kind = %s", kind)
	}

	withCause := fail(KindDescriptor, "read descriptor", "config-service", errNilLoader)
	if !strings.Contains(withCause.Error(), "no loader configured") {
		t.Errorf("cause must be visible: %q", withCause.Error())
	}
}

func TestSnapshotSecretValues(t *testing.T) {
	snapshot, err := Build(Inputs{CMS: Values{
		"mongodb-replset.password": "long-password-value",
		"azure-blob.sas_token":     "sv=2021&sig=long-signature",
		"mongodb-replset.user":     "svc",
	}})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	secrets := snapshot.SecretValues("mongodb-replset.password", "azure-blob.sas_token", "absent.key")
	if len(secrets) != 2 {
		t.Fatalf("secrets = %v", secrets)
	}
	scrubber := NewScrubber(secrets...)
	message := scrubber.Text("failed with long-password-value and sv=2021&sig=long-signature")
	if strings.Contains(message, "long-password-value") || strings.Contains(message, "long-signature") {
		t.Errorf("message = %q", message)
	}
	if strings.Contains(message, "absent.key") {
		t.Error("a missing key contributes no secret")
	}
}
