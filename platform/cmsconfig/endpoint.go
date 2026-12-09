package cmsconfig

import (
	"fmt"
	"net/url"
	"strings"
)

// The environment variables that name the application the config server knows.
// The agent prefers the platform's pod name and falls back to the container's
// HOSTNAME, which inside a pod is the pod name as well (`K8sConfigHandler`,
// `cms_pod_name` then `HOSTNAME`).
const (
	envPodName  = "cms_pod_name"
	envHostname = "HOSTNAME"
)

// deploymentMarkers are what the pod name is cut at. The config server is keyed
// by application, so a replica (`-deployment-<hash>`), a job (`-cj-`) or a spark
// driver (`-spark-`) must resolve to the application it belongs to.
var deploymentMarkers = []string{"-deployment-", "-cj-", "-spark-"}

// ApplicationName reproduces the agents' derivation of the application name: the
// last deployment marker wins, and the name is everything before it.
//
// A host name that carries no marker is a deliberate divergence. The Node agent
// truncates at -1 and therefore sends an empty path segment, and the Java agent
// throws out of the constructor; both end the load, one silently. Keeping the
// whole name is the only reading that cannot address a different application, so
// it is what this port does — see design.md.
func ApplicationName(env Env) (string, error) {
	if env == nil {
		env = OSEnv
	}
	host, ok := env(envPodName)
	if !ok || strings.TrimSpace(host) == "" {
		host, ok = env(envHostname)
	}
	host = strings.TrimSpace(host)
	if !ok || host == "" {
		return "", fail(KindCredentials, "application name", envPodName+"|"+envHostname, nil)
	}
	cut := -1
	for _, marker := range deploymentMarkers {
		if index := strings.LastIndex(host, marker); index > cut {
			cut = index
		}
	}
	if cut > 0 {
		return host[:cut], nil
	}
	return host, nil
}

// configEndpoint composes the address the document is fetched from.
//
// The agents do not GET `config_uri`: they GET `<config_uri path>/<application>`.
// The Java handler sets the path to `config_uri.getPath() + applicationName` and
// the Node handler concatenates `${config_uri}/${applicationName}`; both
// therefore fail to find the document when the segment is missing. The join here
// normalises the slash once, so a `config_uri` that ends with `/` does not produce
// `//` and one that does not still separates the two segments.
func configEndpoint(configURI string, env Env) (string, error) {
	parsed, err := url.Parse(configURI)
	if err != nil {
		return "", err
	}
	if parsed.Scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("not an absolute URL")
	}
	application, err := ApplicationName(env)
	if err != nil {
		return "", err
	}
	parsed.Path = strings.TrimSuffix(parsed.Path, "/") + "/" + application
	return applyOverridePort(parsed, env)
}
