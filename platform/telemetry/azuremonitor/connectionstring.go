// Package azuremonitor implements a built-in OpenTelemetry exporter that
// converts spans and metrics to the Application Insights data contract and
// transmits them to the Azure Monitor ingestion endpoint. It is activated only
// when APPLICATIONINSIGHTS_CONNECTION_STRING is configured; otherwise the
// service runs with telemetry disabled. There is no first-party Microsoft
// OpenTelemetry distro for Go, so this exporter uses the vendor-neutral OTel SDK
// plus the documented classic ingestion contract (IngestionEndpoint + "v2/track",
// iKey authorization). The connection string is a secret: it is never logged.
package azuremonitor

import (
	"fmt"
	"net/url"
	"strings"
)

// DefaultIngestionEndpoint is the public-cloud global ingestion endpoint used
// when the connection string omits an explicit IngestionEndpoint/EndpointSuffix.
const DefaultIngestionEndpoint = "https://dc.applicationinsights.azure.com/"

// defaultEndpointSuffix is the public-cloud suffix used to derive regional
// service endpoints when only EndpointSuffix is supplied.
const defaultEndpointSuffix = "applicationinsights.azure.com"

// Config holds the parsed, non-secret routing fields derived from the connection
// string. InstrumentationKey is an identifier (not an auth secret) but is still
// treated as sensitive and never written to logs or diagnostics.
type Config struct {
	InstrumentationKey string
	IngestionEndpoint  string
	ApplicationID      string
}

// TrackURL returns the ingestion URL (IngestionEndpoint + "v2/track").
func (c Config) TrackURL() string {
	return strings.TrimRight(c.IngestionEndpoint, "/") + "/v2/track"
}

// ParseConnectionString parses the Application Insights connection string into
// routing fields. It validates that an InstrumentationKey is present and that
// the resolved ingestion endpoint is a valid https URL. Diagnostics name the
// offending field only; the connection string value is never included.
func ParseConnectionString(connectionString string) (Config, error) {
	if strings.TrimSpace(connectionString) == "" {
		return Config{}, fmt.Errorf("azuremonitor: connection string is empty")
	}
	fields := map[string]string{}
	for _, part := range strings.Split(connectionString, ";") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		key, value, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		fields[strings.TrimSpace(key)] = strings.TrimSpace(value)
	}

	cfg := Config{
		InstrumentationKey: fields["InstrumentationKey"],
		ApplicationID:      fields["ApplicationId"],
	}
	if cfg.InstrumentationKey == "" {
		return Config{}, fmt.Errorf("azuremonitor: connection string missing InstrumentationKey")
	}

	endpoint := fields["IngestionEndpoint"]
	if endpoint == "" {
		suffix := fields["EndpointSuffix"]
		if suffix == "" {
			suffix = defaultEndpointSuffix
		}
		endpoint = "https://dc." + suffix + "/"
	}
	if !strings.HasSuffix(endpoint, "/") {
		endpoint += "/"
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" {
		return Config{}, fmt.Errorf("azuremonitor: connection string has invalid IngestionEndpoint")
	}
	cfg.IngestionEndpoint = endpoint
	return cfg, nil
}
