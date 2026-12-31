package model

import "testing"

func TestTaskPathWithinMountPointsRejectsTraversal(t *testing.T) {
	r := &Remote{Type: "local", MountPoints: []string{"/mnt/allowed"}}

	for _, tc := range []struct {
		path string
		want bool
	}{
		{"/mnt/allowed", true},
		{"/mnt/allowed/data/x.txt", true},
		{"/mnt/allowed/./data", true},
		{"/mnt/allowed//data", true},
		// ".." must be resolved before comparing, otherwise the literal prefix
		// still looks contained while the worker would read /etc/passwd.
		{"/mnt/allowed/../etc/passwd", false},
		{"/mnt/allowed/../../etc/passwd", false},
		{"/mnt/allowed/sub/../../etc", false},
		{"/etc/passwd", false},
		{"/mnt/allowed-secret/x", false},
		// A relative path cannot be proven to sit under an absolute mount point.
		{"data/x.txt", false},
		{"", false},
		// Escaping above the filesystem root is rejected outright.
		{"/../etc/passwd", false},
	} {
		if got := r.TaskPathWithinMountPoints(tc.path); got != tc.want {
			t.Errorf("TaskPathWithinMountPoints(%q) = %v, want %v", tc.path, got, tc.want)
		}
	}

	// A remote without mount points stays unrestricted.
	open := &Remote{Type: "local"}
	for _, p := range []string{"/etc/passwd", "/mnt/allowed/../etc", "relative"} {
		if !open.TaskPathWithinMountPoints(p) {
			t.Errorf("mount-point-less remote rejected %q", p)
		}
	}
}

func TestCleanRemotePath(t *testing.T) {
	for _, tc := range []struct {
		in     string
		want   string
		wantOK bool
	}{
		{"/mnt/allowed", "/mnt/allowed", true},
		{"/mnt//allowed//", "/mnt/allowed", true},
		{"/mnt/./allowed", "/mnt/allowed", true},
		{"/mnt/allowed/sub/..", "/mnt/allowed", true},
		{"/mnt/allowed/../etc", "/mnt/etc", true},
		{"/", "/", true},
		{"//", "/", true},
		{"", "", false},
		{"relative/path", "", false},
		{"/..", "", false},
		{"/../etc/passwd", "", false},
	} {
		got, ok := cleanRemotePath(tc.in)
		if got != tc.want || ok != tc.wantOK {
			t.Errorf("cleanRemotePath(%q) = (%q, %v), want (%q, %v)", tc.in, got, ok, tc.want, tc.wantOK)
		}
	}
}
