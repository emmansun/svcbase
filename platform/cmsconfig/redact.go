package cmsconfig

import (
	"errors"
	"fmt"
	"sort"
	"strings"
)

// Redacted is what every diagnostic shows in place of a value.
const Redacted = "<redacted>"

// minScrubLen keeps the scrubber from redacting ordinary words: a value such as
// "true", "80" or "app" appears in every message for innocent reasons, and
// blanking it would hide the diagnostic instead of the secret.
const minScrubLen = 6

// Scrubber removes known secret values from a diagnostic. Every error and log
// path passes through one, because a value can reach a message by accident — a
// driver printing a DSN, an HTTP client echoing a redirect — and this package is
// not allowed to disclose a resolved value.
//
// It is a safety net, not the primary control: the primary control is that
// diagnostics are built from key and endpoint names only.
type Scrubber struct {
	values []string
}

// NewScrubber keeps the values long enough to be secrets and orders them by
// length, so a value containing another is redacted before its substring.
// A nil Scrubber is safe to use.
func NewScrubber(values ...string) *Scrubber {
	seen := make(map[string]struct{}, len(values))
	kept := make([]string, 0, len(values))
	for _, value := range values {
		if len(value) < minScrubLen {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		kept = append(kept, value)
	}
	sort.Slice(kept, func(i, j int) bool { return len(kept[i]) > len(kept[j]) })
	return &Scrubber{values: kept}
}

// Text returns the message with every known secret replaced.
func (s *Scrubber) Text(text string) string {
	if s == nil || len(s.values) == 0 {
		return text
	}
	for _, value := range s.values {
		text = strings.ReplaceAll(text, value, Redacted)
	}
	return text
}

// Error returns a redacted copy of err, keeping only the classification.
func (s *Scrubber) Error(err error) error {
	if err == nil {
		return nil
	}
	return errors.New(s.Text(err.Error()))
}

// Errorf builds an error whose message is redacted before it exists.
func (s *Scrubber) Errorf(format string, args ...any) error {
	return errors.New(s.Text(fmt.Sprintf(format, args...)))
}

// Values returns the values a snapshot holds for the given keys, so a caller can
// build a scrubber from the surface it is about to report on.
func (s *Snapshot) SecretValues(keys ...string) []string {
	if s == nil {
		return nil
	}
	out := make([]string, 0, len(keys))
	for _, key := range keys {
		if value, ok := s.values[key]; ok {
			out = append(out, value)
		}
	}
	return out
}
