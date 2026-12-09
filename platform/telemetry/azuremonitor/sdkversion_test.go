package azuremonitor

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"
)

// TestSDKVersionComposition pins the marker grammar the Azure Monitor distros
// use, so this service is listed next to the Node/Python/Java ones instead of
// under a blank "SDK version" cell: <rp><os>m_go<series>:otel<sdk>:ext<build>.
func TestSDKVersionComposition(t *testing.T) {
	tests := []struct {
		name        string
		prefix      string
		goVersion   string
		otelVersion string
		appVersion  string
		want        string
	}{
		{
			name:   "kubernetes linux manual attach without a build version",
			prefix: "klm_", goVersion: "go1.26.10", otelVersion: "1.47.0",
			want: "klm_go1.26:otel1.47.0:ext",
		},
		{
			name:   "released module carries its version",
			prefix: "klm_", goVersion: "go1.26.10", otelVersion: "1.47.0", appVersion: "1.4.2",
			want: "klm_go1.26:otel1.47.0:ext1.4.2",
		},
		{
			// An unknown part is omitted, never shown as a placeholder version.
			name:   "unknown toolchain drops the go segment",
			prefix: "um_", otelVersion: "1.47.0",
			want: "um_otel1.47.0:ext",
		},
		{
			name:   "unknown otel module drops the otel segment",
			prefix: "um_", goVersion: "go1.25",
			want: "um_go1.25:ext",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := sdkVersion(tc.prefix, tc.goVersion, tc.otelVersion, tc.appVersion)
			if got != tc.want {
				t.Fatalf("sdkVersion() = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestGoSeriesDropsPatchLevel keeps the dimension stable across patch rebuilds.
func TestGoSeriesDropsPatchLevel(t *testing.T) {
	tests := map[string]string{
		"go1.26.10": "1.26",
		"go1.26":    "1.26",
		"1.25.3":    "1.25",
		"":          "",
	}
	for in, want := range tests {
		if got := goSeries(in); got != want {
			t.Fatalf("goSeries(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestOTelSDKVersionMatchesGoMod guards the pinned OTel version: the build info
// carries no dependency list, so a bump in go.mod must fail here instead of
// leaving a stale marker in the portal.
func TestOTelSDKVersionMatchesGoMod(t *testing.T) {
	src, err := os.ReadFile(filepath.Join("..", "..", "..", "go.mod"))
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}
	require := regexp.MustCompile(`(?m)^\s*go\.opentelemetry\.io/otel/sdk\s+v(\S+)\s*$`).FindSubmatch(src)
	if require == nil {
		t.Fatal("go.mod has no go.opentelemetry.io/otel/sdk requirement")
	}
	if got := string(require[1]); got != otelSDKVersion {
		t.Fatalf("otelSDKVersion = %q but go.mod requires %q: update the constant", otelSDKVersion, got)
	}
}

// TestNormalizeVersion pins which values may follow "ext": the marker is
// ":"-separated, so anything outside the version character set is dropped
// rather than escaped, and the "(devel)" placeholder of a working-tree build is
// not a version.
func TestNormalizeVersion(t *testing.T) {
	tests := map[string]string{
		"3.0.0.7":       "3.0.0.7",
		"v3.0.0.7":      "3.0.0.7",
		" 3.0.0.7 ":     "3.0.0.7",
		"1.4.2-rc.1":    "1.4.2-rc.1",
		"":              "",
		" ":             "",
		"v":             "",
		"(devel)":       "",
		"3.0.0:7":       "",
		"3.0.0;drop":    "",
		"3.0.0 7":       "",
		".3.0.0":        "",
		"3.0.0\nheader": "",
	}
	for in, want := range tests {
		if got := normalizeVersion(in); got != want {
			t.Fatalf("normalizeVersion(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestBuildVersionPrefersLinkTimeInjection pins the resolution order: what the
// build stamped identifies the artifact, so it wins over a deployment that only
// sees the environment.
func TestBuildVersionPrefersLinkTimeInjection(t *testing.T) {
	original := appVersion
	t.Cleanup(func() { appVersion = original })

	t.Setenv(appVersionEnv, "3.0.0.6")
	appVersion = "v3.0.0.7"
	if got := buildVersion(); got != "3.0.0.7" {
		t.Fatalf("buildVersion() = %q with both sources set, want the linked version 3.0.0.7", got)
	}

	// A stamped value that is not a version must not shadow the next source.
	appVersion = "3.0.0:7"
	if got := buildVersion(); got != "3.0.0.6" {
		t.Fatalf("buildVersion() = %q with an unusable linked value, want the environment version 3.0.0.6", got)
	}

	appVersion = ""
	t.Setenv(appVersionEnv, "")
	if got := buildVersion(); got != "" {
		t.Fatalf("buildVersion() = %q with no source, want \"\"", got)
	}
}

// TestSDKVersionReportsRunningBuild covers the real composition: the prefix is
// environment-dependent (Kubernetes, host OS), so only the grammar is pinned
// here, plus the fact that must always hold for a binary built from this module.
func TestSDKVersionReportsRunningBuild(t *testing.T) {
	got := SDKVersion()
	grammar := regexp.MustCompile(`^[kua][lwu]m_go[0-9]+\.[0-9]+:otel[0-9]+(\.[0-9]+)+:ext[0-9A-Za-z.+-]*$`)
	if !grammar.MatchString(got) {
		t.Fatalf("SDKVersion() = %q, want the distro marker grammar", got)
	}
}
