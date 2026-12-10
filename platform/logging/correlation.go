package logging

import (
	"context"
	"strings"
)

// maxCorrelationIDLength bounds an upstream correlation identifier. Anything
// longer is dropped rather than truncated, so two requests can never end up
// sharing a log-correlation identity that nobody chose.
const maxCorrelationIDLength = 64

// correlationKey is the context slot for the request correlation identifier.
type correlationKey struct{}

// WithCorrelationID attaches the request correlation identifier to ctx. The
// identifier is sanitized first: only short, log-safe values are stored, so a
// header value can never forge or break a JSON log line. An unusable identifier
// leaves ctx untouched rather than storing an empty value.
func WithCorrelationID(ctx context.Context, id string) context.Context {
	safe := SanitizeCorrelationID(id)
	if safe == "" {
		return ctx
	}
	return context.WithValue(ctx, correlationKey{}, safe)
}

// CorrelationID returns the request correlation identifier attached to ctx, or
// an empty string when there is none. A nil context has none: a primitive may
// be handed a context it does not own, and a logger call is not the place to
// find that out.
func CorrelationID(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(correlationKey{}).(string)
	return id
}

// SanitizeCorrelationID accepts an upstream identifier only when it is short
// and built from characters that are safe in a log record: letters, digits,
// '-', '_', '.', ':'. Everything else — newlines, quotes, spaces, control
// characters, oversize values — is rejected outright.
func SanitizeCorrelationID(id string) string {
	id = strings.TrimSpace(id)
	if id == "" || len(id) > maxCorrelationIDLength {
		return ""
	}
	for _, c := range id {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '-', c == '_', c == '.', c == ':':
		default:
			return ""
		}
	}
	return id
}
