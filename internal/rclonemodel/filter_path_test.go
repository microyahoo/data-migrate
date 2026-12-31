package rclonemodel

import "testing"

func TestFilterRootFromFS(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"sftp-a:/mnt/a/dataset", "mnt/a/dataset"},
		{"/mnt/a/dataset", "mnt/a/dataset"},
		{"/mnt/a/dataset/", "mnt/a/dataset"},
		{"remote:", ""},
		{"remote:/", ""},
		{"  sftp-a:/mnt/a/dataset  ", "mnt/a/dataset"},
		{"", ""},
	}
	for _, tc := range cases {
		if got := FilterRootFromFS(tc.in); got != tc.want {
			t.Errorf("FilterRootFromFS(%q)=%q want %q", tc.in, got, tc.want)
		}
	}
}

func TestRelativizeFilterPath(t *testing.T) {
	cases := []struct {
		name       string
		root       string
		line       string
		wantRel    string
		wantInRoot bool
	}{
		{"relative stays relative", "mnt/a/dataset", "subdir/file.txt", "subdir/file.txt", true},
		{"relative leading slash trimmed only via rel branch", "mnt/a/dataset", "sub/f", "sub/f", true},
		{"absolute under root stripped", "mnt/a/dataset", "/mnt/a/dataset/subdir/file.txt", "subdir/file.txt", true},
		{"absolute equal to root", "mnt/a/dataset", "/mnt/a/dataset", "", true},
		{"absolute equal to root trailing slash", "mnt/a/dataset", "/mnt/a/dataset/", "", true},
		{"absolute outside root flagged", "mnt/a/dataset", "/mnt/b/other/file.txt", "mnt/b/other/file.txt", false},
		{"absolute prefix-but-not-boundary flagged", "mnt/a/data", "/mnt/a/dataset/file.txt", "mnt/a/dataset/file.txt", false},
		{"empty root treats absolute as in-root", "", "/some/abs/path", "some/abs/path", true},
		{"empty root relative", "", "rel/path", "rel/path", true},
		{"whitespace trimmed", "mnt/a/dataset", "  /mnt/a/dataset/x.txt  ", "x.txt", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotRel, gotInRoot := RelativizeFilterPath(tc.root, tc.line)
			if gotRel != tc.wantRel || gotInRoot != tc.wantInRoot {
				t.Fatalf("RelativizeFilterPath(%q,%q)=(%q,%t) want (%q,%t)",
					tc.root, tc.line, gotRel, gotInRoot, tc.wantRel, tc.wantInRoot)
			}
		})
	}
}

// The Server and the Agent normalize the same manifest bytes with
// FilterManifestLine, so raw lines as read from the file (newline and CR
// included) must normalize identically on both sides.
func TestFilterManifestLine(t *testing.T) {
	cases := []struct {
		name        string
		line        string
		dirList     bool
		wantLine    string
		wantKeep    bool
		wantOutside bool
	}{
		{"raw line with newline", "sub/a.txt\n", false, "sub/a.txt", true, false},
		{"crlf", "sub/a.txt\r\n", false, "sub/a.txt", true, false},
		{"absolute under root", "/mnt/a/dataset/sub/a.txt\n", false, "sub/a.txt", true, false},
		{"absolute outside root", "/mnt/b/x.txt\n", false, "/mnt/b/x.txt", false, true},
		{"comment", "# note\n", false, "", false, false},
		{"blank", "  \r\n", false, "", false, false},
		{"root itself", "/mnt/a/dataset\n", false, "", false, false},
		{"file_list drops a directory entry", "sub/dir/\n", false, "", false, false},
		{"dir_list adds the slash", "sub/dir\n", true, "sub/dir/", true, false},
		{"dir_list keeps a directory entry with the slash", "sub/dir/\n", true, "sub/dir/", true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			line, keep, outside := FilterManifestLine(tc.line, "mnt/a/dataset", tc.dirList)
			if line != tc.wantLine || keep != tc.wantKeep || outside != tc.wantOutside {
				t.Fatalf("FilterManifestLine(%q)=(%q,%t,%t) want (%q,%t,%t)",
					tc.line, line, keep, outside, tc.wantLine, tc.wantKeep, tc.wantOutside)
			}
		})
	}
}
