package cmsconfig

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// DefaultDescriptorDir is where the platform mounts the bound service
// instances. It is a directory of one **directory** per instance, and each of
// those holds one file per attribute — the file name is the attribute name and
// the body is its value — which is what `K8sConfigHandler` reads
// (`listFiles`, `instance_name`, `listFiles`, `readFile`).
const DefaultDescriptorDir = "/etc/cloud-service-instances"

// fieldToken is the attribute that makes an instance's own attributes irrelevant:
// the value is a key into the configuration document's `tokens` object, and the
// entry it names is the credential the agent resolves.
const fieldToken = "token"

// fileResourcePrefix marks the `resource_type` of a token whose payload describes
// a file-backed resource rather than a credential object.
const fileResourcePrefix = "file_"

// DefaultConfigServiceName is the instance whose descriptor carries `config_uri`
// and the OAuth description.
const DefaultConfigServiceName = "config-service"

// configServiceAliases covers the legacy spellings the BUILD environment binds
// (`ConfigService` in BUILD_cms.properties), so the lookup does not depend on
// the spelling of one environment.
var configServiceAliases = []string{
	DefaultConfigServiceName,
	"ConfigService",
	"config_service",
}

// Descriptor is one bound service instance.
type Descriptor struct {
	// Name is the instance name, i.e. the name of its mount directory.
	Name string
	// Fields is the instance's attributes: the attribute file names and their
	// contents. `token` is the one attribute that is a key rather than a value.
	Fields map[string]any
}

// Field returns a scalar descriptor field. A blank string, null and a nested
// object all count as absent, so a caller cannot mistake one for a value.
func (d Descriptor) Field(name string) (string, bool) {
	raw, ok := d.Fields[name]
	if !ok {
		return "", false
	}
	return scalar(raw)
}

// RequiredField is Field for values the protocol cannot proceed without. The
// error names the instance and the field, never a value.
func (d Descriptor) RequiredField(name string) (string, error) {
	value, ok := d.Field(name)
	if !ok {
		return "", fail(KindCredentials, "descriptor", d.Name+"."+name, nil)
	}
	return value, nil
}

// Descriptors maps an instance name to its descriptor.
type Descriptors map[string]Descriptor

// LoadDescriptors reads one descriptor per instance directory in dir. The
// dot-prefixed entries are the kubelet's own bookkeeping (`..data`, the
// `..<timestamp>.<inode>` it points at) and are not instances.
func LoadDescriptors(dir string) (Descriptors, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fail(KindDescriptor, "read descriptors", dir, err)
	}
	out := make(Descriptors, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".") {
			continue
		}
		path := filepath.Join(dir, name)
		info, err := os.Stat(path)
		if err != nil {
			return nil, fail(KindDescriptor, "read descriptor", name, err)
		}
		if !info.IsDir() {
			return nil, fail(KindDescriptor, "read descriptor", name,
				fmt.Errorf("not an instance directory: the platform mounts one directory per service instance"))
		}
		fields, err := readInstance(path)
		if err != nil {
			return nil, fail(KindDescriptor, "read descriptor", name, err)
		}
		out[name] = Descriptor{Name: name, Fields: fields}
	}
	if len(out) == 0 {
		return nil, fail(KindDescriptor, "read descriptors", dir, fmt.Errorf("no instance descriptors found"))
	}
	return out, nil
}

// readInstance reads one instance mount: one file per attribute, the file name is
// the key and the body is the value. Documents are projected through a
// `..<timestamp>.<inode>` directory with `..data` pointing at it and each instance
// exposed as a symlink, which `os.Stat` follows; a mount that nests the writer's
// directory instead is read through whichever directory the projection says is
// current.
func readInstance(dir string) (map[string]any, error) {
	fields, nested, err := readAttributes(dir)
	if err != nil {
		return nil, err
	}
	if len(fields) > 0 {
		return fields, nil
	}
	writer, err := currentProjection(nested)
	if err != nil || writer == "" {
		return fields, err
	}
	deeper, _, err := readAttributes(filepath.Join(dir, writer))
	if err != nil {
		return nil, err
	}
	for key, value := range deeper {
		if _, exists := fields[key]; !exists {
			fields[key] = value
		}
	}
	return fields, nil
}

// currentProjection picks the directory the kubelet currently projects: `..data`
// when it is there, otherwise the single `..<timestamp>.<inode>` directory. Two
// candidates without `..data` are reported rather than guessed, because a writer
// keeps the replaced directory for a while and reading the older one would bind a
// credential the projection has already superseded.
func currentProjection(nested []string) (string, error) {
	writerDirs := make([]string, 0, len(nested))
	for _, name := range nested {
		if !strings.HasPrefix(name, "..") {
			continue
		}
		if name == "..data" {
			return name, nil
		}
		writerDirs = append(writerDirs, name)
	}
	switch len(writerDirs) {
	case 0:
		return "", nil
	case 1:
		return writerDirs[0], nil
	}
	return "", fmt.Errorf("ambiguous projection: %d writer directories (%s) and no ..data to pick the current one",
		len(writerDirs), strings.Join(writerDirs, ", "))
}

// readAttributes reads one directory of an instance mount: every entry that is not
// a directory is one attribute, its file name the key and its body the value. The
// subdirectory names are returned so the caller decides which of them belong to
// the protocol rather than this helper guessing.
//
// The type is decided with `os.Stat`, never with the directory entry: the kubelet
// projects every attribute as a symlink into `..data`, and `..data` itself is a
// symlink to a directory. A directory entry says `symlink` for both, so asking it
// would read `..data` as an attribute and fail the whole mount with EISDIR —
// exactly what `K8sConfigHandler.loadConfig` avoids by asking
// `fs.statSync(path).isFile()` and reading only what answers true. The `..`-prefixed
// entries are the writer's own bookkeeping and are never attributes, whatever they
// resolve to (`!_.startsWith(field, '..')`).
func readAttributes(dir string) (map[string]any, []string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, err
	}
	fields := make(map[string]any, len(entries))
	nested := make([]string, 0, 2)
	for _, entry := range entries {
		name := entry.Name()
		path := filepath.Join(dir, name)
		info, err := os.Stat(path)
		if err != nil {
			return nil, nil, err
		}
		if info.IsDir() {
			nested = append(nested, name)
			continue
		}
		if strings.HasPrefix(name, "..") {
			continue
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return nil, nil, err
		}
		fields[name] = strings.TrimRight(string(body), "\r\n")
	}
	return fields, nested, nil
}

// ConfigService finds the descriptor that describes the config service itself.
// The instance name can be overridden — the agent reads
// `config_service_instance_name` — and the aliases cover the legacy spelling.
func (d Descriptors) ConfigService(env Env) (Descriptor, error) {
	if name := d.configServiceName(env); name != "" {
		return d[name], nil
	}
	return Descriptor{}, fail(KindDescriptor, "config-service descriptor", strings.Join(configServiceNames(env), "|"), nil)
}

// configServiceName is the name of the transport instance in d, or the empty
// string when d binds no config service (a local services file that names no
// transport instance is valid; it simply has nothing to exclude).
func (d Descriptors) configServiceName(env Env) string {
	for _, name := range configServiceNames(env) {
		if _, ok := d[name]; ok {
			return name
		}
	}
	return ""
}

// configServiceNames lists the names that can denote the config service, the
// environment override first. The local-file source matches against these names
// directly, because its instances arrive as data rather than as a directory, so
// both sources exclude the transport instance by the same rule.
func configServiceNames(env Env) []string {
	if env == nil {
		env = OSEnv
	}
	names := append([]string{}, configServiceAliases...)
	for _, override := range []string{"config_service_instance_name", "CONFIG_SERVICE_INSTANCE_NAME"} {
		if value, ok := env(override); ok && strings.TrimSpace(value) != "" {
			return append([]string{strings.TrimSpace(value)}, names...)
		}
	}
	return names
}

// Names lists the instance names in a stable order, for diagnostics.
func (d Descriptors) Names() []string {
	names := make([]string, 0, len(d))
	for name := range d {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// InstanceNames lists the names that make up the configuration surface, sorted:
// every descriptor except the config service's, which is transport rather than
// configuration. It is the same exclusion CredentialValues applies, exposed so
// a snapshot can list its instances without re-deriving the rule.
func (d Descriptors) InstanceNames(env Env) []string {
	excluded := d.configServiceName(env)
	names := make([]string, 0, len(d))
	for _, name := range d.Names() {
		if name != excluded {
			names = append(names, name)
		}
	}
	return names
}

// Credentials returns the credential object of one instance, the Go equivalent of
// `ConfigAgent.getCreds(name)`. The mounted attributes are the credential, unless
// the instance carries a `token`: then the token is only the key and the
// document's `tokens[<token>]` entry is what the agent resolves for that instance.
// So `mongodb-replset.hosts`, for instance, comes from the document and not
// from the mount.
//
// A token whose payload declares `resource_type: file_*` names a file-backed
// resource. `K8sConfigHandler.storeServiceCredential` then applies that payload's
// `miscellaneous` object onto the payload itself (`payload.add(key, element)`),
// so the instance's credentials are the payload's own fields plus the
// miscellaneous ones, and a miscellaneous key wins when both carry the same
// name. The agent also writes the payload's `files` under `CONFIG_SERVER_PATH`
// and adds the written paths as `configPaths`; this port keeps the merged
// properties and writes no files, because nothing in the service reads them and
// materialising them would put a second copy of the credential on disk.
func (d Descriptor) Credentials(tokens map[string]any) map[string]any {
	token, ok := d.Field(fieldToken)
	if !ok {
		return d.Fields
	}
	payload, ok := objectAt(tokens, token)
	if !ok {
		return d.Fields
	}
	if resourceType, ok := scalar(payload["resource_type"]); !ok || !strings.HasPrefix(resourceType, fileResourcePrefix) {
		return payload
	}
	merged := make(map[string]any, len(payload))
	for key, value := range payload {
		merged[key] = value
	}
	if miscellaneous, ok := objectAt(payload, "miscellaneous"); ok {
		for key, value := range miscellaneous {
			merged[key] = value
		}
	}
	return merged
}

// objectAt returns obj[name] when it is a JSON object.
func objectAt(obj map[string]any, name string) (map[string]any, bool) {
	if obj == nil {
		return nil, false
	}
	nested, ok := obj[name].(map[string]any)
	return nested, ok
}

// CredentialValues flattens the credentials of every instance to
// `<instance>.<key>`. This is the `getCredMap()` half of the property source.
//
// It is the raw flattening and includes the config service's own descriptor.
// Callers building the configuration surface use the package-level
// CredentialValues, which excludes that instance; this method exists for that
// function and for tests that assert the raw shape.
func (d Descriptors) CredentialValues(tokens map[string]any) Values {
	out := Values{}
	for _, name := range d.Names() {
		flattenInto(name, d[name].Credentials(tokens), out)
	}
	return out
}

// flattenInto walks a decoded JSON value and writes dotted keys. Objects nest
// with dots, arrays by index, and scalars are rendered the way
// `JsonPrimitive.getAsString` renders them, because a port or a pool size
// crosses this boundary as text.
func flattenInto(prefix string, value any, out Values) {
	switch typed := value.(type) {
	case map[string]any:
		keys := make([]string, 0, len(typed))
		for key := range typed {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			flattenInto(prefix+"."+key, typed[key], out)
		}
	case []any:
		for i, item := range typed {
			flattenInto(prefix+"."+strconv.Itoa(i), item, out)
		}
	default:
		if rendered, ok := scalar(value); ok {
			out[prefix] = rendered
		}
	}
}

// scalar renders a JSON scalar as text, and reports false for null, an empty
// string, and anything that is not a scalar.
func scalar(value any) (string, bool) {
	switch typed := value.(type) {
	case string:
		if strings.TrimSpace(typed) == "" {
			return "", false
		}
		return typed, true
	case bool:
		return strconv.FormatBool(typed), true
	case float64:
		return formatNumber(typed), true
	case json.Number:
		return typed.String(), true
	default:
		return "", false
	}
}

// formatNumber prints an integral float without a trailing `.0`, which is what
// gson does for a port number.
func formatNumber(value float64) string {
	if math.IsInf(value, 0) || math.IsNaN(value) {
		return strconv.FormatFloat(value, 'f', -1, 64)
	}
	if value == math.Trunc(value) && math.Abs(value) < 1e15 {
		return strconv.FormatInt(int64(value), 10)
	}
	return strconv.FormatFloat(value, 'f', -1, 64)
}

// parseObject decodes a descriptor body. Numbers stay json.Number so an integer
// credential is not rendered as 2.7017e+04.
func parseObject(body []byte) (map[string]any, error) {
	decoder := json.NewDecoder(strings.NewReader(string(body)))
	decoder.UseNumber()
	var fields map[string]any
	if err := decoder.Decode(&fields); err != nil {
		return nil, err
	}
	if fields == nil {
		return nil, fmt.Errorf("descriptor is not a JSON object")
	}
	return fields, nil
}
