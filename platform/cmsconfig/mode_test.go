package cmsconfig

import (
	"strings"
	"testing"
)

// envOf adapts a map to the Env port, so no test reads the real environment.
func envOf(pairs map[string]string) Env {
	return func(key string) (string, bool) {
		value, ok := pairs[key]
		return value, ok
	}
}

func TestDetectMode(t *testing.T) {
	tests := []struct {
		name   string
		env    map[string]string
		want   Platform
		reason string
	}{
		{
			name: "cluster marker selects cluster mode",
			env:  map[string]string{"KUBERNETES_SERVICE_HOST": "10.0.0.1"},
			want: PlatformCluster,
		},
		{
			name: "explicit local mode overrides the cluster marker",
			env: map[string]string{
				"KUBERNETES_SERVICE_HOST":       "10.0.0.1",
				"CONFIG_AGENT_IS_LOCAL_MODE":    "true",
				"CONFIG_AGENT_FORCE_LOCAL_MODE": "false",
			},
			want: PlatformLocal,
		},
		{
			name: "forced local mode wins over explicit local mode",
			env: map[string]string{
				"KUBERNETES_SERVICE_HOST":       "10.0.0.1",
				"CONFIG_AGENT_IS_LOCAL_MODE":    "false",
				"CONFIG_AGENT_FORCE_LOCAL_MODE": "TRUE",
			},
			want:   PlatformLocal,
			reason: "CONFIG_AGENT_FORCE_LOCAL_MODE",
		},
		{
			name: "off-cluster without switches is local",
			env:  map[string]string{},
			want: PlatformLocal,
		},
		{
			name: "blank cluster marker is not a cluster",
			env:  map[string]string{"KUBERNETES_SERVICE_HOST": "  "},
			want: PlatformLocal,
		},
		{
			name: "a switch other than true does not force local mode",
			env: map[string]string{
				"KUBERNETES_SERVICE_HOST":    "10.0.0.1",
				"CONFIG_AGENT_IS_LOCAL_MODE": "yes",
			},
			want: PlatformCluster,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mode := DetectMode(envOf(tc.env))
			if mode.Platform != tc.want {
				t.Fatalf("platform = %s, want %s (reason %q)", mode.Platform, tc.want, mode.Reason)
			}
			if tc.reason != "" && !strings.Contains(mode.Reason, tc.reason) {
				t.Errorf("reason = %q, want it to name %q", mode.Reason, tc.reason)
			}
		})
	}
}
