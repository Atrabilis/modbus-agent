package postgres_shadow

import "strings"

// PayloadFieldName returns the name a field is stored under in a JSON payload
// and whether it is kept at all, with the same rules this writer applies.
// The readings output uses it so both outputs carry the same field names.
func PayloadFieldName(k string) (string, bool) {
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(k)), "raw_") {
		return "", false
	}
	name := sanitizeIdentifier(k)
	if name == "" || shouldSkipPayloadField(name) {
		return "", false
	}
	return name, true
}

// NormalizeValue makes a decoded value JSON-safe, as this writer does: NaN and
// infinities become the strings PostgreSQL reads as double precision, and
// whole floats become integers.
func NormalizeValue(v interface{}) interface{} {
	return normalizeValue(v)
}
