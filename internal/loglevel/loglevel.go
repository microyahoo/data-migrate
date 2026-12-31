// Package loglevel defines the log levels operators may set at runtime. It has
// no dependencies so both the server logging package and the dmctl client can
// share one authoritative list.
package loglevel

import "strings"

var levels = []string{"debug", "info", "warn", "error"}

// Operational returns a copy of the runtime-settable level names.
func Operational() []string { return append([]string(nil), levels...) }

// Normalize canonicalizes a level name, reporting whether it is operational.
func Normalize(value string) (string, bool) {
	value = strings.ToLower(strings.TrimSpace(value))
	for _, level := range levels {
		if value == level {
			return value, true
		}
	}
	return "", false
}
