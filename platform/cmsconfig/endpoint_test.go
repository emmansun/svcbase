package cmsconfig

import (
	"strings"
	"testing"
)

func TestApplicationNameFollowsThePodName(t *testing.T) {
	tests := map[string]struct {
		env  map[string]string
		want string
	}{
		"replica": {
			env:  map[string]string{"cms_pod_name": "svc-service-20211210031119484-deployment-cdc54bdgrn75"},
			want: "svc-service-20211210031119484",
		},
		"job": {
			env:  map[string]string{"cms_pod_name": "svc-service-1-cj-abc123"},
			want: "svc-service-1",
		},
		"spark driver": {
			env:  map[string]string{"cms_pod_name": "svc-service-1-spark-driver"},
			want: "svc-service-1",
		},
		// The last marker wins: a job inside a replica is still that job's name.
		"last marker": {
			env:  map[string]string{"cms_pod_name": "svc-cj-1-spark-2"},
			want: "svc-cj-1",
		},
		// The pod name is the platform's answer and HOSTNAME is only the
		// fallback, so the two disagreeing is not ambiguous.
		"hostname fallback": {
			env:  map[string]string{"HOSTNAME": "svc-deployment-from-hostname"},
			want: "svc",
		},
		"pod name wins": {
			env: map[string]string{
				"cms_pod_name": "svc-deployment-from-pod",
				"HOSTNAME":     "other-deployment-from-hostname",
			},
			want: "svc",
		},
		// A deliberate divergence: the Java constructor throws here and the Node
		// handler sends an empty segment; keeping the whole name is the only
		// reading that cannot address a different application.
		"no marker": {
			env:  map[string]string{"cms_pod_name": "svc-service"},
			want: "svc-service",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := ApplicationName(envOf(test.env))
			if err != nil {
				t.Fatalf("ApplicationName: %v", err)
			}
			if got != test.want {
				t.Errorf("application = %q, want %q", got, test.want)
			}
		})
	}
}

func TestApplicationNameNeedsAPodName(t *testing.T) {
	for name, env := range map[string]Env{
		"both absent": envOf(nil),
		"both blank":  envOf(map[string]string{"cms_pod_name": "", "HOSTNAME": "   "}),
	} {
		_, err := ApplicationName(env)
		if err == nil {
			t.Fatalf("%s: want an error", name)
		}
		if kind := kindOf(t, err); kind != KindCredentials {
			t.Errorf("%s: kind = %s, want %s", name, kind, KindCredentials)
		}
	}

	// A blank platform name is not a name, so the container's HOSTNAME is read
	// instead — the same fallback the agent applies when the variable is absent.
	got, err := ApplicationName(envOf(map[string]string{"cms_pod_name": " ", "HOSTNAME": "svc-deployment-1"}))
	if err != nil {
		t.Fatalf("ApplicationName: %v", err)
	}
	if got != "svc" {
		t.Errorf("application = %q, want the HOSTNAME fallback", got)
	}
}

func TestConfigEndpointAppendsTheApplication(t *testing.T) {
	env := envOf(map[string]string{"cms_pod_name": "svc-service-20211210031119484-deployment-cdc54bdgrn75"})
	tests := map[string]struct {
		configURI string
		env       Env
		want      string
	}{
		"plain path": {
			configURI: "https://cms.example.com/config",
			want:      "https://cms.example.com/config/svc-service-20211210031119484",
		},
		// One separator, however config_uri ends: the Java handler concatenates
		// the path and the Node handler adds a slash unconditionally, so both
		// spellings exist in the fleet.
		"trailing slash": {
			configURI: "https://cms.example.com/config/",
			want:      "https://cms.example.com/config/svc-service-20211210031119484",
		},
		"root path": {
			configURI: "https://cms.example.com",
			want:      "https://cms.example.com/svc-service-20211210031119484",
		},
		"override port": {
			configURI: "https://cms.example.com/config",
			env: envOf(map[string]string{
				"cms_pod_name":  "svc-service-1-deployment-abc",
				envOverridePort: "8443",
			}),
			want: "https://cms.example.com:8443/config/svc-service-1",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			if test.env == nil {
				test.env = env
			}
			got, err := configEndpoint(test.configURI, test.env)
			if err != nil {
				t.Fatalf("configEndpoint: %v", err)
			}
			if got != test.want {
				t.Errorf("endpoint = %q, want %q", got, test.want)
			}
		})
	}
}

func TestConfigEndpointRejectsWhatItCannotAddress(t *testing.T) {
	pod := envOf(map[string]string{"cms_pod_name": "svc-deployment-1"})

	_, err := configEndpoint("not a url", pod)
	if err == nil || !strings.Contains(err.Error(), "absolute") {
		t.Errorf("error = %v, want a relative-URL refusal", err)
	}

	_, err = configEndpoint("https://cms.example.com/config", envOf(nil))
	if kind := kindOf(t, err); kind != KindCredentials {
		t.Errorf("kind = %s, want %s", kind, KindCredentials)
	}

	_, err = configEndpoint("https://cms.example.com/config", envOf(map[string]string{
		"cms_pod_name":  "svc-deployment-1",
		envOverridePort: "https",
	}))
	if err == nil {
		t.Error("want an error for a non-numeric override port")
	}
}
