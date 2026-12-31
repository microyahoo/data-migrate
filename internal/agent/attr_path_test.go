package agent

import "testing"

func TestResolveAttrPath(t *testing.T) {
	const (
		actual  = "/mnt/public-data-a1"
		display = "/mnt/public-data"
	)
	cases := []struct {
		name      string
		raw       string
		wantLocal string
		wantRel   string
		wantOK    bool
	}{
		{"relative", "user/a.txt", "/mnt/public-data-a1/user/a.txt", "user/a.txt", true},
		// Absolute input must normalize to a relative output.
		{"absolute actual", "/mnt/public-data-a1/user/a.txt", "/mnt/public-data-a1/user/a.txt", "user/a.txt", true},
		{"absolute display", "/mnt/public-data/user/a.txt", "/mnt/public-data-a1/user/a.txt", "user/a.txt", true},
		{"absolute outside", "/other/b.txt", "", "", false},
		{"segment boundary", "/mnt/public-data-backup/x", "", "", false},
		{"root itself", "/mnt/public-data-a1", "", "", false},
		{"blank", "   ", "", "", false},
		{"comment", "# note", "", "", false},
		{"traversal", "../etc/passwd", "", "", false},
		{"inner traversal", "a/../../etc", "", "", false},
		{"dot", ".", "", "", false},
		{"dotdot", "..", "", "", false},
		// "..foo" is a legal file name; it must not be mistaken for traversal.
		{"dotdot prefix is legal", "..foo/bar.txt", "/mnt/public-data-a1/..foo/bar.txt", "..foo/bar.txt", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			local, rel, ok := resolveAttrPath(tc.raw, actual, display)
			if ok != tc.wantOK || local != tc.wantLocal || rel != tc.wantRel {
				t.Fatalf("got (%q,%q,%v), want (%q,%q,%v)", local, rel, ok, tc.wantLocal, tc.wantRel, tc.wantOK)
			}
		})
	}
}

// display can be a prefix of actual (a subdirectory mapping). Taking the first
// hit in array order would strip display and produce .../bucket/bucket/x.
func TestResolveAttrPathPrefersLongestPrefix(t *testing.T) {
	const actual, display = "/mnt/data/bucket", "/mnt/data"
	local, rel, ok := resolveAttrPath("/mnt/data/bucket/x.txt", actual, display)
	if !ok || local != "/mnt/data/bucket/x.txt" || rel != "x.txt" {
		t.Fatalf("got (%q,%q,%v), want x.txt under the actual root", local, rel, ok)
	}
}

func TestResolveAttrPathWithoutDisplay(t *testing.T) {
	// No alias configured: display form must not match.
	if _, _, ok := resolveAttrPath("/mnt/public-data/a.txt", "/mnt/public-data-a1", ""); ok {
		t.Fatal("display form must not match when no alias is configured")
	}
}

func TestStripPathPrefix(t *testing.T) {
	cases := []struct {
		path, prefix string
		wantRel      string
		wantOK       bool
	}{
		{"/data", "/data", "", true},
		{"/data/x", "/data", "x", true},
		{"/data/x/y", "/data/", "x/y", true},
		{"/data-backup/x", "/data", "", false},
		{"/other", "/data", "", false},
		{"relative/x", "/data", "", false},
		{"/data", "", "", false},
	}
	for _, tc := range cases {
		rel, ok := stripPathPrefix(tc.path, tc.prefix)
		if ok != tc.wantOK || rel != tc.wantRel {
			t.Errorf("stripPathPrefix(%q,%q) = (%q,%v), want (%q,%v)",
				tc.path, tc.prefix, rel, ok, tc.wantRel, tc.wantOK)
		}
	}
}
