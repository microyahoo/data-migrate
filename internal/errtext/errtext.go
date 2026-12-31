// Package errtext renders Worker error details into user-facing text.
package errtext

import (
	"regexp"
	"strings"
)

// GenericWorkerMessage is the Agent's fallback user_message when it has no
// specific hint for an error; it carries no information on its own.
const GenericWorkerMessage = "工作节点操作失败。"

const maxErrorText = 4096

var (
	urlCredentials       = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://[^:/\s]+:)[^@/\s]+@`)
	credentialAssignment = regexp.MustCompile(`(?i)(access[_-]?key(?:_id)?|secret(?:_access_key)?|password|passwd|credential|authorization|token|cookie|session|pass)(\s*[=:]\s*)([^\s,;]+)`)
	signedURLParameter   = regexp.MustCompile(`(?i)([?&](?:x-amz-[^=&]*signature|x-goog-signature|signature|sig|token)=)[^&\s]+`)
)

// Redact masks credentials embedded in error text and caps its length.
func Redact(value string) string {
	value = urlCredentials.ReplaceAllString(value, `${1}[REDACTED]@`)
	value = credentialAssignment.ReplaceAllString(value, `${1}${2}[REDACTED]`)
	value = signedURLParameter.ReplaceAllString(value, `${1}[REDACTED]`)
	if len(value) > maxErrorText {
		value = value[:maxErrorText] + "..."
	}
	return strings.TrimSpace(value)
}

// Compose joins the friendly summary with the raw technical error so the
// actual cause is always visible, whether or not the Agent recognized it.
func Compose(user, technical string) string {
	user, technical = strings.TrimSpace(user), strings.TrimSpace(technical)
	switch {
	case technical == "" || strings.Contains(user, technical):
		return Redact(user)
	case user == "" || user == GenericWorkerMessage:
		return Redact(technical)
	default:
		return Redact(user + ": " + technical)
	}
}
