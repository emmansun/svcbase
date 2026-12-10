package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"reflect"
)

// The bounds on one attribute's traversal. A record is written from a request
// path, so sanitising may never take longer than the log call itself: the depth,
// the node count and the collection length are all capped, and a value that
// exceeds a cap is replaced whole rather than partially rendered. A partially
// rendered value is worse than a placeholder - it looks complete while something
// was dropped from the middle.
const (
	maxRedactionDepth = 6
	maxRedactionNodes = 256
	maxRedactionItems = 64
)

// redactionBudget is what one attribute may spend. One budget per attribute
// keeps a single huge value from starving the rest of the record.
type redactionBudget struct{ remaining int }

func newRedactionBudget() *redactionBudget {
	return &redactionBudget{remaining: maxRedactionNodes}
}

func (b *redactionBudget) spend() bool {
	if b.remaining <= 0 {
		return false
	}
	b.remaining--
	return true
}

// sanitizingHandler applies the redaction union to every attribute value the
// JSON handler would render.
//
// `ReplaceAttr` sees each leaf of a group but never the inside of a struct, map
// or slice handed to `slog.Any`: the handler marshals that with `encoding/json`
// after the hook has run. A configuration struct logged as one attribute would
// therefore ship its password even though every key rule was applied. This layer
// runs before the JSON handler and rewrites such values into a sanitised copy.
//
// The caller's data is never mutated: maps, slices and structs are rebuilt.
type sanitizingHandler struct {
	inner slog.Handler
}

func (h *sanitizingHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *sanitizingHandler) Handle(ctx context.Context, r slog.Record) error {
	clean := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	budget := newRedactionBudget()
	r.Attrs(func(attr slog.Attr) bool {
		clean.AddAttrs(sanitizeAttr(attr, budget))
		return true
	})
	return h.inner.Handle(ctx, clean)
}

func (h *sanitizingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	budget := newRedactionBudget()
	clean := make([]slog.Attr, 0, len(attrs))
	for _, attr := range attrs {
		clean = append(clean, sanitizeAttr(attr, budget))
	}
	return &sanitizingHandler{inner: h.inner.WithAttrs(clean)}
}

func (h *sanitizingHandler) WithGroup(name string) slog.Handler {
	return &sanitizingHandler{inner: h.inner.WithGroup(name)}
}

// sanitizeAttr redacts one attribute: a sensitive key and a marker-bearing
// string are replaced with the placeholder, and a group or an arbitrary value is
// rebuilt from its sanitised members.
func sanitizeAttr(attr slog.Attr, budget *redactionBudget) slog.Attr {
	attr.Value = attr.Value.Resolve()
	if isSensitiveKey(attr.Key) {
		return slog.String(attr.Key, RedactedPlaceholder)
	}
	switch attr.Value.Kind() {
	case slog.KindString:
		if looksLikeSecret(attr.Value.String()) {
			return slog.String(attr.Key, RedactedPlaceholder)
		}
		return attr
	case slog.KindGroup:
		members := attr.Value.Group()
		clean := make([]slog.Attr, 0, len(members))
		for _, member := range members {
			clean = append(clean, sanitizeAttr(member, budget))
		}
		return slog.Attr{Key: attr.Key, Value: slog.GroupValue(clean...)}
	case slog.KindAny:
		return slog.Any(attr.Key, sanitizeAny(attr.Value.Any(), 0, budget, make(map[uintptr]bool)))
	default:
		return attr
	}
}

// sanitizeAny rebuilds one arbitrary value for rendering.
//
// The traversal covers what a log call actually carries: nested maps, slices and
// structs, groups, `slog.LogValuer` implementations and types with their own JSON
// form. Anything that cannot be rendered safely - an unexported-only struct, a
// map with non-string keys, a function, a cycle, or a value past a cap - becomes
// the placeholder for the whole value.
func sanitizeAny(value any, depth int, budget *redactionBudget, seen map[uintptr]bool) any {
	if value == nil {
		return nil
	}
	if depth > maxRedactionDepth || !budget.spend() {
		return RedactedPlaceholder
	}
	switch typed := value.(type) {
	case slog.Value:
		return sanitizeSlogValue(typed, depth, budget, seen)
	case slog.LogValuer:
		return sanitizeSlogValue(typed.LogValue(), depth+1, budget, seen)
	case error:
		return redactText(typed.Error())
	case string:
		return redactText(typed)
	case bool, int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64:
		return typed
	}
	// A type with its own JSON form (a time, a URL, a money value) is rendered
	// the way the JSON handler would have rendered it, and then read back as a
	// generic tree so its leaves meet the same rules.
	if marshaler, ok := value.(json.Marshaler); ok {
		encoded, err := marshaler.MarshalJSON()
		if err != nil {
			return RedactedPlaceholder
		}
		var generic any
		if err := json.Unmarshal(encoded, &generic); err != nil {
			return RedactedPlaceholder
		}
		return sanitizeAny(generic, depth+1, budget, seen)
	}
	reflectValue := reflect.ValueOf(value)
	switch reflectValue.Kind() {
	case reflect.Pointer:
		if reflectValue.IsNil() {
			return nil
		}
		address := reflectValue.Pointer()
		if seen[address] {
			return RedactedPlaceholder
		}
		seen[address] = true
		defer delete(seen, address)
		return sanitizeAny(reflectValue.Elem().Interface(), depth+1, budget, seen)
	case reflect.Interface:
		if reflectValue.IsNil() {
			return nil
		}
		return sanitizeAny(reflectValue.Elem().Interface(), depth+1, budget, seen)
	case reflect.Struct:
		return sanitizeStruct(reflectValue, depth, budget, seen)
	case reflect.Map:
		return sanitizeMap(reflectValue, depth, budget, seen)
	case reflect.Slice, reflect.Array:
		return sanitizeSlice(reflectValue, depth, budget, seen)
	default:
		// Channels, functions, unsafe pointers and complex numbers have no
		// log-safe rendering.
		return RedactedPlaceholder
	}
}

// sanitizeSlogValue rewrites one resolved slog value.
func sanitizeSlogValue(value slog.Value, depth int, budget *redactionBudget, seen map[uintptr]bool) any {
	value = value.Resolve()
	switch value.Kind() {
	case slog.KindString:
		return redactText(value.String())
	case slog.KindBool:
		return value.Bool()
	case slog.KindInt64:
		return value.Int64()
	case slog.KindUint64:
		return value.Uint64()
	case slog.KindFloat64:
		return value.Float64()
	case slog.KindDuration:
		return value.Duration()
	case slog.KindTime:
		return value.Time()
	case slog.KindGroup:
		members := value.Group()
		out := make(map[string]any, len(members))
		for _, member := range members {
			if isSensitiveKey(member.Key) {
				out[member.Key] = RedactedPlaceholder
				continue
			}
			out[member.Key] = sanitizeSlogValue(member.Value, depth+1, budget, seen)
		}
		return out
	default:
		return sanitizeAny(value.Any(), depth+1, budget, seen)
	}
}

// sanitizeStruct rebuilds a struct as a map of its readable fields. A struct with
// no readable field carries nothing to redact and nothing to send, so it becomes
// the placeholder instead of an empty object that looks like a rendering bug.
func sanitizeStruct(value reflect.Value, depth int, budget *redactionBudget, seen map[uintptr]bool) any {
	valueType := value.Type()
	out := make(map[string]any, valueType.NumField())
	readable := 0
	for index := 0; index < valueType.NumField(); index++ {
		field := valueType.Field(index)
		if !field.IsExported() {
			continue
		}
		if isSensitiveKey(field.Name) {
			out[field.Name] = RedactedPlaceholder
			readable++
			continue
		}
		out[field.Name] = sanitizeAny(value.Field(index).Interface(), depth+1, budget, seen)
		readable++
	}
	if readable == 0 {
		return RedactedPlaceholder
	}
	return out
}

// sanitizeMap rebuilds a map whose keys are strings. Any other key type has no
// rendering that survives JSON, so the whole value is withheld.
func sanitizeMap(value reflect.Value, depth int, budget *redactionBudget, seen map[uintptr]bool) any {
	if value.Type().Key().Kind() != reflect.String {
		return RedactedPlaceholder
	}
	if value.Len() > maxRedactionItems {
		return RedactedPlaceholder
	}
	address := value.Pointer()
	if seen[address] {
		return RedactedPlaceholder
	}
	seen[address] = true
	defer delete(seen, address)
	out := make(map[string]any, value.Len())
	iter := value.MapRange()
	for iter.Next() {
		key := iter.Key().String()
		if isSensitiveKey(key) {
			out[key] = RedactedPlaceholder
			continue
		}
		out[key] = sanitizeAny(iter.Value().Interface(), depth+1, budget, seen)
	}
	return out
}

// sanitizeSlice rebuilds a slice or an array. A byte slice is kept as one value:
// it is what the JSON handler would have base64-encoded, and walking it byte by
// byte would spend the whole budget on one attribute. The value markers are
// still checked first, because base64 is an encoding rather than a redaction: an
// encoded credential is a logged credential.
func sanitizeSlice(value reflect.Value, depth int, budget *redactionBudget, seen map[uintptr]bool) any {
	if value.Kind() == reflect.Slice && value.Type().Elem().Kind() == reflect.Uint8 {
		if bytesCarrySecret(value.Bytes()) {
			return RedactedPlaceholder
		}
		return value.Interface()
	}
	if value.Len() > maxRedactionItems {
		return RedactedPlaceholder
	}
	out := make([]any, 0, value.Len())
	for index := 0; index < value.Len(); index++ {
		out = append(out, sanitizeAny(value.Index(index).Interface(), depth+1, budget, seen))
	}
	return out
}

// redactText applies the value-marker half of the union to one string.
func redactText(text string) any {
	if looksLikeSecret(text) {
		return RedactedPlaceholder
	}
	return text
}

// bytesCarrySecret applies the same markers to a byte slice, without copying it
// into a string first: a byte slice reaches the JSON handler as base64.
func bytesCarrySecret(value []byte) bool {
	for _, marker := range secretValueMarkers {
		if bytes.Contains(value, []byte(marker)) {
			return true
		}
	}
	return false
}
