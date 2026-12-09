package azuremonitor

import (
	"os"
	"regexp"
	"runtime"
	"runtime/debug"
	"strings"
)

// sdkVersionTag is the envelope tag the portal renders as its "SDK version"
// column. It is context, not data: the ingestion service stores it verbatim, so
// the value is the only place an operator can tell which exporter build sent a
// row.
const sdkVersionTag = "ai.internal.sdkVersion"

// otelSDKVersion is the OpenTelemetry SDK version this exporter is written
// against. It cannot be read from the build info: the toolchain used here records
// the main module only, with no dependency list. The constant is therefore
// guarded by TestOTelSDKVersionMatchesGoMod, which fails as soon as go.mod is
// bumped without updating it, so a stale marker cannot ship silently.
const otelSDKVersion = "1.48.0"

// appVersion is stamped by the linker when the build knows the component
// version:
//
//	-ldflags "-X github.com/emmansun/svcbase/platform/telemetry/azuremonitor.appVersion=3.0.0.7"
//
// The CMS pipeline resolves that version per build (pipeline_cs_home: version
// "3.0.0" becomes "3.0.0.7") and passes it as APP_VERSION, which the Dockerfile
// stamps into this marker. This is the only place the component version is
// recorded: a running container cannot read its own tag, so without the stamp
// the marker ends at "ext".
var appVersion string

// appVersionEnv is the deployment-time source, used when the platform hands the
// version to the pod instead of to the build.
const appVersionEnv = "APP_VERSION"

// versionPattern is what can follow "ext" without breaking the ":"-separated
// segments. A value that does not match is dropped, never rewritten: a mangled
// version in the portal is worse than an absent one.
var versionPattern = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z.+-]*$`)

// SDKVersion returns the value stamped into ai.internal.sdkVersion. The grammar
// is the one the Azure Monitor OpenTelemetry distros use, so this service is
// listed next to the Node/Python/Java services instead of under a blank marker:
//
//	<rp><os>m_go<major>.<minor>:otel<sdk>:ext<build>
//
// e.g. "klm_go1.26:otel1.47.0:ext3.0.0.7". The trailing "ext" marks an exporter
// wired in the application (the distros use "dst"/"mot"/"sha" for their own
// packaging); the build version follows it only when something actually knows
// it.
func SDKVersion() string {
	return sdkVersion(attachPrefix(), runtime.Version(), otelSDKVersion, buildVersion())
}

// sdkVersion composes the marker from its parts. Unknown parts are omitted
// rather than sent as placeholders, so the portal never shows a value that looks
// like a version but is not one.
func sdkVersion(prefix, goVersion, otelVersion, appVersion string) string {
	parts := make([]string, 0, 3)
	if series := goSeries(goVersion); series != "" {
		parts = append(parts, "go"+series)
	}
	if otelVersion != "" {
		parts = append(parts, "otel"+otelVersion)
	}
	parts = append(parts, "ext"+appVersion)
	return prefix + strings.Join(parts, ":")
}

// attachPrefix mirrors the distro convention "<resourceProvider><os><attach>_":
// the resource provider is what the telemetry came from (k on Kubernetes, a for
// App Service, f for Functions, u unknown), the second letter is the operating
// system (l/w/u) and the third is how the SDK was attached (m manual, i
// integrated). This service wires the exporter in code, so the attach letter is
// always m; there is no configuration knob, exactly like the distro derives it.
func attachPrefix() string {
	resourceProvider := "u"
	if os.Getenv("KUBERNETES_SERVICE_HOST") != "" {
		resourceProvider = "k"
	}
	osPrefix := "u"
	switch runtime.GOOS {
	case "linux":
		osPrefix = "l"
	case "windows":
		osPrefix = "w"
	}
	return resourceProvider + osPrefix + "m_"
}

// goSeries reduces a toolchain version ("go1.26.10") to the language series
// ("1.26"). The marker must not change on every patch release, so a dimension
// stays comparable across rebuilds of the same Go minor.
func goSeries(version string) string {
	version = strings.TrimPrefix(version, "go")
	parts := strings.Split(version, ".")
	if len(parts) >= 2 {
		return parts[0] + "." + parts[1]
	}
	return version
}

// buildVersion resolves the application version from the most authoritative
// source available: what the build stamped, then what the deployment supplies,
// then the main module version of a released build. Each source is optional and
// an unknown version is simply absent from the marker.
func buildVersion() string {
	if version := normalizeVersion(appVersion); version != "" {
		return version
	}
	if version := normalizeVersion(os.Getenv(appVersionEnv)); version != "" {
		return version
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	return normalizeVersion(info.Main.Version)
}

// normalizeVersion accepts "3.0.0.7" or "v3.0.0.7" and rejects anything else,
// including the "(devel)" placeholder a binary built from a working tree reports
// instead of a version.
func normalizeVersion(version string) string {
	version = strings.TrimPrefix(strings.TrimSpace(version), "v")
	if !versionPattern.MatchString(version) {
		return ""
	}
	return version
}
