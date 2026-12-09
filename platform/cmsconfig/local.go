package cmsconfig

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// LocalPaths mirrors `META-INF/config-agent-local-config-paths.json`: the three
// paths the agent reads in local mode. `environment` is a file of environment
// names, `services` names the bound instances, `static` names the static config
// files.
type LocalPaths struct {
	Environment string `json:"environment"`
	Services    string `json:"services"`
	Static      string `json:"static"`
}

// ParseLocalPaths reads the local config-path descriptor. An empty document is
// valid — it declares that nothing is resolved locally — while a malformed one is
// a local failure rather than a silent empty view.
func ParseLocalPaths(data []byte) (LocalPaths, error) {
	var paths LocalPaths
	if len(strings.TrimSpace(string(data))) == 0 {
		return paths, nil
	}
	if err := json.Unmarshal(data, &paths); err != nil {
		return LocalPaths{}, fail(KindLocal, "parse local config paths", "", err)
	}
	return paths, nil
}

// LoadLocalValues resolves the local-file source. It exists so unit tests and
// local runs need no CMS connection; the values it produces have the same shape
// as the cluster ones, so nothing downstream knows the difference — including
// the exclusion of the config-service descriptor, which is transport rather than
// configuration.
//
// The declared static files are read but contribute no value, for the same
// reason the cluster document's static half does not: the agent keeps them apart
// from the instance credentials and exposes them only through
// `ConfigAgent.getConfig(name)` (see CredentialValues).
func LoadLocalValues(paths LocalPaths, env Env) (Values, error) {
	values := Values{}
	if err := loadLocalEnvironment(paths.Environment, values); err != nil {
		return nil, err
	}
	if err := loadLocalServices(paths.Services, values, env); err != nil {
		return nil, err
	}
	if err := loadLocalStatic(paths.Static); err != nil {
		return nil, err
	}
	return values, nil
}

// LoadLocalPathsFile reads the declared local inputs from a file, which is where
// a local run names what the agent's `config-agent-local-config-paths.json`
// resource would. A blank path is not an error: it declares that nothing is
// resolved locally, which keeps a local run free of invented values.
func LoadLocalPathsFile(path string) (*LocalPaths, error) {
	if strings.TrimSpace(path) == "" {
		return nil, nil
	}
	body, err := os.ReadFile(path)
	if err != nil {
		return nil, fail(KindLocal, "read local config paths", filepath.Base(path), err)
	}
	paths, err := ParseLocalPaths(body)
	if err != nil {
		return nil, err
	}
	return &paths, nil
}

// loadLocalEnvironment reads a JSON object of environment names.
func loadLocalEnvironment(path string, values Values) error {
	if strings.TrimSpace(path) == "" {
		return nil
	}
	body, err := os.ReadFile(path)
	if err != nil {
		return fail(KindLocal, "read local environment", filepath.Base(path), err)
	}
	fields, err := parseObject(body)
	if err != nil {
		return fail(KindLocal, "parse local environment", filepath.Base(path), err)
	}
	for key, raw := range fields {
		if rendered, ok := scalar(raw); ok {
			values[key] = rendered
		}
	}
	return nil
}

// loadLocalServices reads the bound instances. The agent accepts a JSON file with
// a `services` array of `{name, credentials}`; a mount shaped like the cluster one
// (one directory per instance) is accepted as well, so a captured cluster mount
// can be replayed locally. Both forms are turned into descriptors and handed to
// CredentialValues, which is the one place that decides what reaches the
// configuration surface — so the transport instance is excluded here exactly as it
// is in cluster mode. A `flattenInto` per source would let the two paths drift.
func loadLocalServices(path string, values Values, env Env) error {
	if strings.TrimSpace(path) == "" {
		return nil
	}
	info, err := os.Stat(path)
	if err != nil {
		return fail(KindLocal, "read local services", filepath.Base(path), err)
	}
	var descriptors Descriptors
	if info.IsDir() {
		descriptors, err = LoadDescriptors(path)
	} else {
		descriptors, err = parseLocalServices(path)
	}
	if err != nil {
		return err
	}
	for key, value := range CredentialValues(descriptors, Document{}, env) {
		values[key] = value
	}
	return nil
}

// parseLocalServices reads the agent's JSON form into the descriptor shape the
// directory form produces, so both forms share one exclusion rule.
func parseLocalServices(path string) (Descriptors, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		return nil, fail(KindLocal, "read local services", filepath.Base(path), err)
	}
	var document struct {
		Services []struct {
			Name        string         `json:"name"`
			Credentials map[string]any `json:"credentials"`
		} `json:"services"`
	}
	if err := json.Unmarshal(body, &document); err != nil {
		return nil, fail(KindLocal, "parse local services", filepath.Base(path), err)
	}
	descriptors := make(Descriptors, len(document.Services))
	for _, service := range document.Services {
		name := strings.TrimSpace(service.Name)
		if name == "" {
			return nil, fail(KindLocal, "parse local services", filepath.Base(path), fmt.Errorf("service entry without a name"))
		}
		descriptors[name] = Descriptor{Name: name, Fields: service.Credentials}
	}
	return descriptors, nil
}

// loadLocalStatic reads the declared static config files and contributes nothing
// to the property surface.
//
// The agent's local handler puts them in the same `staticConfigMap` the cluster
// handler fills, i.e. beside the credentials rather than among them, so they are
// not `${...}`-resolvable properties in either mode. The read is still done, and
// still fails on an unreadable path: a run that declares a static directory it
// cannot open must not look like a run that declares none.
func loadLocalStatic(path string) error {
	if strings.TrimSpace(path) == "" {
		return nil
	}
	info, err := os.Stat(path)
	if err != nil {
		return fail(KindLocal, "read local static config", filepath.Base(path), err)
	}
	if !info.IsDir() {
		if _, err := os.ReadFile(path); err != nil {
			return fail(KindLocal, "read local static config", filepath.Base(path), err)
		}
		return nil
	}

	entries, err := os.ReadDir(path)
	if err != nil {
		return fail(KindLocal, "read local static config", filepath.Base(path), err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || strings.HasPrefix(name, ".") {
			continue
		}
		if _, err := os.ReadFile(filepath.Join(path, name)); err != nil {
			return fail(KindLocal, "read local static config", name, err)
		}
	}
	return nil
}
