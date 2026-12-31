package errtext

import (
	"strings"
	"testing"
)

func TestCompose(t *testing.T) {
	for _, test := range []struct {
		name, user, technical, want string
	}{
		{"generic summary shows raw cause", GenericWorkerMessage, "lstat /a/b: not a directory", "lstat /a/b: not a directory"},
		{"specific summary keeps cause", "Destination storage is read-only.", "open /x: read-only file system", "Destination storage is read-only.: open /x: read-only file system"},
		{"no technical", "worker disk full", "", "worker disk full"},
		{"no summary", "", "connection reset", "connection reset"},
		{"same text once", "connection reset", "connection reset", "connection reset"},
		{"already composed", "Denied: permission denied", "permission denied", "Denied: permission denied"},
		{"empty", "", "", ""},
		{"redacts credentials", GenericWorkerMessage, "dial s3://key:secret@host failed", "dial s3://key:[REDACTED]@host failed"},
	} {
		if got := Compose(test.user, test.technical); got != test.want {
			t.Errorf("%s: Compose(%q, %q) = %q, want %q", test.name, test.user, test.technical, got, test.want)
		}
	}
}

func TestRedactCapsLength(t *testing.T) {
	got := Redact(strings.Repeat("x", maxErrorText+10))
	if len(got) != maxErrorText+len("...") {
		t.Fatalf("len = %d, want %d", len(got), maxErrorText+len("..."))
	}
}
