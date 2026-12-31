package rcloneclient

import "testing"

func TestSplitSingleFileSource(t *testing.T) {
	cases := []struct {
		name       string
		fs         string
		wantParent string
		wantLeaf   string
		wantOK     bool
	}{
		{"remote with path", "remote:bucket/dir/file.bin", "remote:bucket/dir", "file.bin", true},
		{"remote root file", "remote:file.bin", "remote:", "file.bin", true},
		{"local abs path", "/data/private/file_902.bin", "/data/private", "file_902.bin", true},
		{"trailing slash trimmed", "remote:bucket/dir/", "remote:bucket", "dir", true},
		{"bare remote root", "remote:", "", "", false},
		{"empty", "", "", "", false},
		{"local single segment", "/file.bin", "", "file.bin", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parent, leaf, ok := SplitSingleFileSource(tc.fs)
			if ok != tc.wantOK || parent != tc.wantParent || leaf != tc.wantLeaf {
				t.Fatalf("SplitSingleFileSource(%q) = (%q, %q, %v), want (%q, %q, %v)",
					tc.fs, parent, leaf, ok, tc.wantParent, tc.wantLeaf, tc.wantOK)
			}
		})
	}
}
