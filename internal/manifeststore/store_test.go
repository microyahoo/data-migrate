package manifeststore

import (
	"strings"
	"testing"
)

func TestNewObjectKeyUsesRandomTokenAndSafeExtension(t *testing.T) {
	key, err := NewObjectKey("dataflux/manifests", "task_123", "清单.TXT")
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(key, "/")
	if len(parts) != 5 {
		t.Fatalf("key = %q, want 5 segments", key)
	}
	if parts[0] != "dataflux" || parts[1] != "manifests" || parts[2] != "task_123" {
		t.Fatalf("key prefix = %q", key)
	}
	if len(parts[3]) < 40 {
		t.Fatalf("token segment %q is too short", parts[3])
	}
	if parts[4] != "manifest.txt" {
		t.Fatalf("object name = %q, want manifest.txt", parts[4])
	}

	other, err := NewObjectKey("dataflux/manifests", "task_123", "清单.TXT")
	if err != nil {
		t.Fatal(err)
	}
	if other == key {
		t.Fatal("two keys for the same task/file must differ")
	}
}

func TestNewObjectKeyRejectsUnsafeSegments(t *testing.T) {
	for _, tc := range []struct{ prefix, taskID string }{
		{"", "task_1"},
		{"dataflux/../x", "task_1"},
		{"dataflux/manifests", "task/1"},
	} {
		if _, err := NewObjectKey(tc.prefix, tc.taskID, "list.txt"); err == nil {
			t.Fatalf("NewObjectKey(%q, %q) succeeded, want error", tc.prefix, tc.taskID)
		}
	}
}

func TestObjectURL(t *testing.T) {
	got := ObjectURL("https://cdn.example.com/base/", "dataflux/manifests/task_1/token/manifest.txt")
	want := "https://cdn.example.com/base/dataflux/manifests/task_1/token/manifest.txt"
	if got != want {
		t.Fatalf("ObjectURL = %q, want %q", got, want)
	}
}

func TestObjectContentDisposition(t *testing.T) {
	got := ObjectContentDisposition("清单 文件.txt")
	if !strings.HasPrefix(got, `attachment; filename="`) {
		t.Fatalf("disposition = %q", got)
	}
	if !strings.Contains(got, `filename*=UTF-8''%E6%B8%85%E5%8D%95%20%E6%96%87%E4%BB%B6.txt`) {
		t.Fatalf("disposition = %q, want RFC 5987 encoded filename", got)
	}
}

func TestObjectContentDispositionEmptyNameFallsBack(t *testing.T) {
	const want = `attachment; filename="manifest.txt"; filename*=UTF-8''manifest.txt`
	if got := ObjectContentDisposition(""); got != want {
		t.Fatalf("disposition = %q, want %q", got, want)
	}
}
