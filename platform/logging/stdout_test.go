package logging

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"testing"
)

// The production logger emits structured JSON to stdout rather than instance
// log files, so the platform collects logs without local state (Cloud Native
// disposable-replica requirement). New defaults to os.Stdout; fatal composition
// diagnostics stay on stdout too, never in instance files.
func TestNewEmitsStructuredJSONToStdout(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	orig := os.Stdout
	os.Stdout = w
	logger := New("info", "service-a")
	logger.Info("stdout-emission-test")
	os.Stdout = orig
	_ = w.Close()

	var buf bytes.Buffer
	if _, err := io.Copy(&buf, r); err != nil {
		t.Fatalf("read stdout pipe: %v", err)
	}
	_ = r.Close()

	var record map[string]any
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatalf("stdout record is not structured JSON: %v (%s)", err, buf.String())
	}
	if record["msg"] != "stdout-emission-test" {
		t.Fatalf("msg = %v, want stdout-emission-test", record["msg"])
	}
	if record["service"] != "service-a" {
		t.Fatalf("service = %v, want service-a", record["service"])
	}
	if record["level"] != "INFO" {
		t.Fatalf("level = %v, want INFO", record["level"])
	}
}
