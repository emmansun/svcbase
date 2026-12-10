package cmsconfig

import (
	"sort"
	"strings"
	"unicode"
)

// foldedName is the form two spellings share when they name one property:
// lowercase, with the separators removed. It is Spring's relaxed binding as far
// as an exact-match resolver needs it — `access-key-id`, `accessKeyId`,
// `access_key_id` and `ACCESS_KEY_ID` fold to one name. Dots survive, because
// they separate the instance from its attribute and an attribute from its
// child; folding them would let `a.bc` and `ab.c` collide.
func foldedName(name string) string {
	return strings.Map(func(r rune) rune {
		switch r {
		case '-', '_':
			return -1
		}
		return unicode.ToLower(r)
	}, name)
}

// relaxedIndex maps each credential key's folded name to the payload keys that
// publish it. An index rather than a fold at every lookup, so a lookup stays a
// map read and two payload keys that fold together are visible while the index
// is built rather than guessed at while it is used.
func relaxedIndex(cms Values) map[string][]string {
	if len(cms) == 0 {
		return nil
	}
	index := make(map[string][]string, len(cms))
	for key, value := range cms {
		if strings.TrimSpace(value) == "" {
			continue
		}
		folded := foldedName(key)
		index[folded] = append(index[folded], key)
	}
	for folded := range index {
		sort.Strings(index[folded])
	}
	return index
}

// RelaxedMatch names one lookup that resolved only because the credential layer
// spells the property differently from the reference.
type RelaxedMatch struct {
	// Key is the name a property or a reference asked for.
	Key string
	// Published is the credential-layer key that answered it.
	Published string
}

// Relaxed lists the lookups that needed the credential layer's other spelling,
// sorted by key. A service logs these names — never a value — so a platform
// that renames a field is visible in the log instead of merely tolerated.
func (s *Snapshot) Relaxed() []RelaxedMatch {
	if s == nil {
		return nil
	}
	return append([]RelaxedMatch{}, s.relaxed...)
}

// relaxedMatches renders the recorded lookups for the snapshot, in a stable
// order so a log line does not move between generations.
func (r *resolver) relaxedMatches() []RelaxedMatch {
	if len(r.published) == 0 {
		return nil
	}
	matches := make([]RelaxedMatch, 0, len(r.published))
	for key, published := range r.published {
		matches = append(matches, RelaxedMatch{Key: key, Published: published})
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i].Key < matches[j].Key })
	return matches
}
