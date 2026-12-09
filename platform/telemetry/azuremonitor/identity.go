package azuremonitor

// environmentTag is the envelope tag that separates environments in the portal.
// Application Insights surfaces unknown tags as custom dimensions, so filtering
// on it needs no schema change and no second role per cluster.
const environmentTag = "deployment.environment"

// identity is the resolved Application Insights identity stamped on every
// envelope: Role is what the portal groups by (ai.cloud.role), Instance names the
// process (ai.cloud.roleInstance, normally the pod hostname), Environment
// separates clusters that share a role and SDKVersion identifies the exporter
// build in the portal's "SDK version" column.
type identity struct {
	Role        string
	Instance    string
	Environment string
	SDKVersion  string
}

// The classic SDKs stamp two dimensions on every item: the environment the
// process runs in and the service that produced it. The JavaScript build of this
// platform sets the same pair on every span and the Java build reports
// `environment`, so a query written against either one finds this service. They
// are properties rather than tags because that is where a reader filters; the
// tags already carry the cloud role and the deployment environment.
const (
	environmentProperty = "environment"
	serviceProperty     = "serviceName"
)

// withCommonProperties adds the pair to a property set. It is applied after the
// attribute copy, so a span attribute can neither shadow it nor spend one of the
// bounded slots, and a partly configured identity adds only what it has.
func withCommonProperties(props map[string]string, id identity) map[string]string {
	if id.Environment == "" && id.Role == "" {
		return props
	}
	out := make(map[string]string, len(props)+2)
	for key, value := range props {
		out[key] = value
	}
	if id.Environment != "" {
		out[environmentProperty] = id.Environment
	}
	if id.Role != "" {
		out[serviceProperty] = id.Role
	}
	return out
}

// tags returns the resource tags every envelope carries. Empty fields are
// omitted, so a partially configured deployment never emits empty tags.
func (id identity) tags() map[string]string {
	tags := map[string]string{}
	if id.Role != "" {
		tags["ai.cloud.role"] = id.Role
	}
	if id.Instance != "" {
		tags["ai.cloud.roleInstance"] = id.Instance
	}
	if id.Environment != "" {
		tags[environmentTag] = id.Environment
	}
	if id.SDKVersion != "" {
		tags[sdkVersionTag] = id.SDKVersion
	}
	return tags
}
