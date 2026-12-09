package azuremonitor

import (
	"strings"
	"testing"
)

func TestParseConnectionStringDefaults(t *testing.T) {
	cfg, err := ParseConnectionString("InstrumentationKey=abc-123")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.InstrumentationKey != "abc-123" {
		t.Fatalf("ikey = %q", cfg.InstrumentationKey)
	}
	if cfg.IngestionEndpoint != DefaultIngestionEndpoint {
		t.Fatalf("endpoint = %q, want default %q", cfg.IngestionEndpoint, DefaultIngestionEndpoint)
	}
	if got := cfg.TrackURL(); got != "https://dc.applicationinsights.azure.com/v2/track" {
		t.Fatalf("track url = %q", got)
	}
}

func TestParseConnectionStringExplicitEndpoint(t *testing.T) {
	cfg, err := ParseConnectionString("InstrumentationKey=k;IngestionEndpoint=https://westus.example.com;ApplicationId=app-1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.IngestionEndpoint != "https://westus.example.com/" {
		t.Fatalf("endpoint = %q", cfg.IngestionEndpoint)
	}
	if cfg.ApplicationID != "app-1" {
		t.Fatalf("application id = %q", cfg.ApplicationID)
	}
	if got := cfg.TrackURL(); got != "https://westus.example.com/v2/track" {
		t.Fatalf("track url = %q", got)
	}
}

func TestParseConnectionStringEndpointSuffix(t *testing.T) {
	cfg, err := ParseConnectionString("InstrumentationKey=k;EndpointSuffix=applicationinsights.azure.cn")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.IngestionEndpoint != "https://dc.applicationinsights.azure.cn/" {
		t.Fatalf("endpoint = %q", cfg.IngestionEndpoint)
	}
}

func TestParseConnectionStringErrors(t *testing.T) {
	cases := map[string]string{
		"empty":          "",
		"missing ikey":   "IngestionEndpoint=https://dc.example.com",
		"invalid scheme": "InstrumentationKey=k;IngestionEndpoint=http://dc.example.com",
		"missing host":   "InstrumentationKey=k;IngestionEndpoint=https://",
	}
	for name, cs := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := ParseConnectionString(cs)
			if err == nil {
				t.Fatalf("expected error for %s", name)
			}
		})
	}
}

// TestParseConnectionStringErrorIsSecretSafe verifies diagnostics never echo the
// connection string value or the instrumentation key.
func TestParseConnectionStringErrorIsSecretSafe(t *testing.T) {
	secret := "super-secret-key-value"
	_, err := ParseConnectionString("InstrumentationKey=" + secret + ";IngestionEndpoint=not-a-url")
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaked secret: %v", err)
	}
}
