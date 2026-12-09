package cmsconfig

import (
	"strings"
)

// Platform is the resolution mode the agent selected.
type Platform string

const (
	// PlatformCluster reads instance descriptors and fetches the configuration
	// document from the config service.
	PlatformCluster Platform = "kubernetes"
	// PlatformLocal reads declared local files and never contacts the config
	// service.
	PlatformLocal Platform = "local"
)

// Mode is the selected platform plus the observation that selected it, so a
// startup log names the reason instead of only the outcome.
type Mode struct {
	Platform Platform
	Reason   string
}

// The switches `ConfigAgent.getRunningEnvironment` reads, taken from the
// config-agent 3.0.5 class constants rather than from documentation.
const (
	envKubernetesHost = "KUBERNETES_SERVICE_HOST"
	envIsLocal        = "CONFIG_AGENT_IS_LOCAL_MODE"
	envForceLocal     = "CONFIG_AGENT_FORCE_LOCAL_MODE"
)

// DetectMode reproduces the agent's selection order: a forced local mode wins
// over everything, an explicit local mode wins over the cluster marker, and
// `KUBERNETES_SERVICE_HOST` selects cluster mode.
//
// Off-cluster the agent falls through to local mode; doing the same here is not
// a silent degradation, because cluster mode is entered on a marker that only a
// cluster sets. No branch substitutes defaults for a cluster that failed to
// provide its descriptors — that failure is raised by the loader instead.
func DetectMode(env Env) Mode {
	if env == nil {
		env = OSEnv
	}
	if isTrue(env, envForceLocal) {
		return Mode{Platform: PlatformLocal, Reason: envForceLocal + " is set"}
	}
	if isTrue(env, envIsLocal) {
		return Mode{Platform: PlatformLocal, Reason: envIsLocal + " is set"}
	}
	if host, ok := env(envKubernetesHost); ok && strings.TrimSpace(host) != "" {
		return Mode{Platform: PlatformCluster, Reason: envKubernetesHost + " is set"}
	}
	return Mode{Platform: PlatformLocal, Reason: "off-cluster: " + envKubernetesHost + " is not set"}
}

// isTrue accepts what the agent accepts: the literal true, case-insensitively.
// Everything else, including an empty value, leaves the switch off.
func isTrue(env Env, name string) bool {
	value, ok := env(name)
	return ok && strings.EqualFold(strings.TrimSpace(value), "true")
}
