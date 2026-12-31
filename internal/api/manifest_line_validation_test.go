package api

import (
	"context"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/model"
)

// A manifest line is a path. The upload path used to accept any bytes: a file
// holding one 100 MiB NUL line became a single shard path, PostgreSQL rejected
// the command payload (SQLSTATE 22P05, JSONB cannot hold U+0000) and the
// dispatcher retried that shard forever. The line is rejected at ingest now.
func TestFilterUploadLineRejectsUnusablePaths(t *testing.T) {
	for _, test := range []struct {
		name    string
		line    string
		wantErr string
	}{
		{"NUL byte", "ok\x00bad", "NUL"},
		{"invalid UTF-8", string([]byte{0xff, 0xfe}), "UTF-8"},
		{"oversized", strings.Repeat("a", maxInlineFilterPathBytesPerLine+1), "exceeds"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, keep, _, err := filterUploadLine(test.line, "", model.FilterFileList)
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("err = %v, want %q", err, test.wantErr)
			}
			if keep {
				t.Fatal("an invalid line must not be kept")
			}
		})
	}

	atLimit := strings.Repeat("a", maxInlineFilterPathBytesPerLine)
	if _, keep, _, err := filterUploadLine(atLimit, "", model.FilterFileList); err != nil || !keep {
		t.Fatalf("a path at the limit must be kept: keep=%t err=%v", keep, err)
	}

	// dir_list appends the trailing slash before the limit is checked, so the
	// boundary moves by one byte: 4095 + "/" fits, 4096 + "/" does not.
	dirAtLimit := strings.Repeat("a", maxInlineFilterPathBytesPerLine-1)
	if _, keep, _, err := filterUploadLine(dirAtLimit, "", model.FilterDirList); err != nil || !keep {
		t.Fatalf("a dir path at the limit must be kept: keep=%t err=%v", keep, err)
	}
	if _, _, _, err := filterUploadLine(strings.Repeat("a", maxInlineFilterPathBytesPerLine), "", model.FilterDirList); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("a dir path above the limit must be rejected: %v", err)
	}
}

// The planning pass must reject exactly what the split rejects, otherwise a
// manifest could be planned (and sampled) and then fail the import.
func TestScanUploadedManifestRejectsInvalidLines(t *testing.T) {
	if _, _, err := scanUploadedManifest(context.Background(),
		strings.NewReader("ok\nbad\x00path\n"), "mnt/root", model.FilterFileList, 10, 1); err == nil ||
		!strings.Contains(err.Error(), "manifest line 2") || !strings.Contains(err.Error(), "NUL") {
		t.Fatalf("err = %v", err)
	}
}
