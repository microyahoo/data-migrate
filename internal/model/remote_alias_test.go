package model

import (
	"strings"
	"testing"
)

func testAliasRemote(alias, prefix string) *Remote {
	return &Remote{ID: "r1", Name: "aliased", Type: "s3", Params: map[string]string{
		PathDisplayParamKey: alias,
		PathActualParamKey:  prefix,
	}}
}

func TestIsControlPlaneParam(t *testing.T) {
	cases := map[string]bool{
		"dm_region":       true,
		"dm_path_display": true,
		"dm_anything":     true,
		"provider":        false,
		"root":            false,
		"dm":              false,
		"xdm_region":      false,
	}
	for key, want := range cases {
		if got := IsControlPlaneParam(key); got != want {
			t.Errorf("IsControlPlaneParam(%q) = %v, want %v", key, got, want)
		}
	}
}

func TestPathAliasEnabled(t *testing.T) {
	cases := []struct {
		name   string
		remote *Remote
		want   bool
	}{
		{"no params", &Remote{}, false},
		{"nil params", &Remote{Params: nil}, false},
		{"only alias", &Remote{Params: map[string]string{PathDisplayParamKey: "/a/"}}, false},
		{"only prefix", &Remote{Params: map[string]string{PathActualParamKey: "/p/"}}, false},
		{"blank alias", &Remote{Params: map[string]string{PathDisplayParamKey: "  ", PathActualParamKey: "/p/"}}, false},
		{"equal", testAliasRemote("/same/", "/same/"), false},
		{"enabled", testAliasRemote("/sharedfs/", "cfs-volume-a/"), true},
		{"whitespace trimmed", &Remote{Params: map[string]string{
			PathDisplayParamKey: " /a/ ", PathActualParamKey: " /p/ ",
		}}, true},
		{"nil remote", nil, false},
	}
	for _, tc := range cases {
		if got := tc.remote.PathAliasEnabled(); got != tc.want {
			t.Errorf("%s: PathAliasEnabled = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestApplyPathAlias(t *testing.T) {
	r := testAliasRemote("/sharedfs/", "cfs-volume-a/")
	cases := []struct {
		name    string
		remote  *Remote
		in      string
		out     string
		changed bool
	}{
		// 场景 B 全表
		{"alias path", r, "/sharedfs/a/b", "cfs-volume-a/a/b", true},
		{"alias root", r, "/sharedfs/", "cfs-volume-a/", true},
		{"alias root without trailing slash", r, "/sharedfs", "cfs-volume-a/", true},
		{"alias-like sibling never matches", r, "/sharedfs-x", "/sharedfs-x", false},
		{"empty path is alias root", r, "", "cfs-volume-a/", true},
		{"real form passes through", r, "cfs-volume-a/x", "cfs-volume-a/x", false},
		{"other bucket passes through", r, "other-bucket/z", "other-bucket/z", false},
		{"string-prefix boundary never matches", r, "/sharedfs-x/a", "/sharedfs-x/a", false},
		{"tail copied verbatim", r, "/sharedfs/a//b///", "cfs-volume-a/a//b///", true},
		// 场景 A（local，挂载点前缀）
		{"cpfs alias", testAliasRemote("/mnt/public-data/", "/mnt/public-data-a1/"),
			"/mnt/public-data/shared/public/a", "/mnt/public-data-a1/shared/public/a", true},
		{"cpfs alias root maps to mount path", testAliasRemote("/mnt/public-data/", "/mnt/public-data-a1/"),
			"/mnt/public-data/", "/mnt/public-data-a1/", true},
		{"cpfs real form", testAliasRemote("/mnt/public-data/", "/mnt/public-data-a1/"),
			"/mnt/public-data-a1/user", "/mnt/public-data-a1/user", false},
		// 未配置 alias：恒等
		{"unconfigured", &Remote{}, "/anything/at/all", "/anything/at/all", false},
		{"unconfigured empty", &Remote{}, "", "", false},
	}
	for _, tc := range cases {
		out, changed := tc.remote.ApplyPathAlias(tc.in)
		if out != tc.out || changed != tc.changed {
			t.Errorf("%s: ApplyPathAlias(%q) = (%q, %v), want (%q, %v)", tc.name, tc.in, out, changed, tc.out, tc.changed)
		}
	}
}

func TestRestorePathAlias(t *testing.T) {
	r := testAliasRemote("/sharedfs/", "cfs-volume-a/")
	cases := []struct {
		name   string
		remote *Remote
		in     string
		out    string
	}{
		{"under prefix restores", r, "cfs-volume-a/a/b", "/sharedfs/a/b"},
		{"prefix root restores", r, "cfs-volume-a/", "/sharedfs/"},
		{"already alias stays", r, "/sharedfs/a", "/sharedfs/a"},
		{"outside prefix stays real", r, "other-bucket/z", "other-bucket/z"},
		{"empty stays empty", r, "", ""},
		{"unconfigured identity", &Remote{}, "cfs-volume-a/x", "cfs-volume-a/x"},
	}
	for _, tc := range cases {
		if got := tc.remote.RestorePathAlias(tc.in); got != tc.out {
			t.Errorf("%s: RestorePathAlias(%q) = %q, want %q", tc.name, tc.in, got, tc.out)
		}
	}
}

func TestApplyPathAliasRoundTrip(t *testing.T) {
	remotes := []*Remote{
		testAliasRemote("/sharedfs/", "cfs-volume-a/"),
		testAliasRemote("/mnt/public-data/", "/mnt/public-data-a1/"),
	}
	aliasInputs := []string{"/sharedfs/a", "/sharedfs/", "/mnt/public-data/shared/a", "/mnt/public-data/"}
	realInputs := []string{"cfs-volume-a/x", "/mnt/public-data-a1/user"}
	outside := []string{"/other/outside", "other-bucket/z"}
	for _, r := range remotes {
		for _, x := range aliasInputs {
			if !strings.HasPrefix(x, r.PathDisplayValue()) {
				continue
			}
			real, changed := r.ApplyPathAlias(x)
			if !changed || !strings.HasPrefix(real, r.PathActualValue()) {
				t.Fatalf("alias input %q did not map under real prefix: real=%q changed=%v", x, real, changed)
			}
			if got := r.RestorePathAlias(real); got != x {
				t.Errorf("Restore(Apply(%q)) = %q, want %q", x, got, x)
			}
			again, _ := r.ApplyPathAlias(x)
			if again != real {
				t.Errorf("Apply not idempotent for %q: %q then %q", x, real, again)
			}
		}
		for _, x := range realInputs {
			if !strings.HasPrefix(x, r.PathActualValue()) {
				continue
			}
			if got, changed := r.ApplyPathAlias(x); got != x || changed {
				t.Errorf("real input %q must pass through: (%q, %v)", x, got, changed)
			}
			if got := r.RestorePathAlias(x); !strings.HasPrefix(got, r.PathDisplayValue()) || got == x {
				t.Errorf("Restore(%q) = %q, want alias form under %q", x, got, r.PathDisplayValue())
			}
		}
		for _, x := range outside {
			if got, changed := r.ApplyPathAlias(x); got != x || changed {
				t.Errorf("outside input %q must pass through: (%q, %v)", x, got, changed)
			}
			if got := r.RestorePathAlias(x); got != x {
				t.Errorf("Restore(%q) = %q, want unchanged", x, got)
			}
		}
		if got, changed := r.ApplyPathAlias(""); got != r.PathActualValue() || !changed {
			t.Errorf("empty input must map to real prefix: (%q, %v)", got, changed)
		}
		if got := r.RestorePathAlias(r.PathActualValue()); got != r.PathDisplayValue() {
			t.Errorf("Restore(prefix) = %q, want alias %q", got, r.PathDisplayValue())
		}
	}
	unconfigured := &Remote{}
	for _, x := range []string{"", "/x", "cfs-volume-a/x"} {
		if got, changed := unconfigured.ApplyPathAlias(x); got != x || changed {
			t.Errorf("unconfigured Apply(%q) = (%q, %v)", x, got, changed)
		}
		if got := unconfigured.RestorePathAlias(x); got != x {
			t.Errorf("unconfigured Restore(%q) = %q", x, got)
		}
	}
}

func TestValidatePathActualWithinMountPoints(t *testing.T) {
	mk := func(prefix string, mounts ...string) *Remote {
		return &Remote{Type: "local", MountPoints: mounts, Params: map[string]string{
			PathDisplayParamKey: "/mnt/public-data/", PathActualParamKey: prefix,
		}}
	}
	cases := []struct {
		name   string
		remote *Remote
		want   bool
	}{
		{"not configured passes", &Remote{MountPoints: []string{"/anything"}}, true},
		{"prefix is common parent", mk("/mnt/", "/mnt/path1", "/mnt/path2"), true},
		{"fragment prefix allowed", mk("/mn", "/mnt/path1", "/mnt/path2"), true},
		{"root prefix allowed", mk("/", "/mnt/path1"), true},
		{"prefix equals one mount and parents the rest",
			mk("/mnt/public-data-a1/", "/mnt/public-data-a1/shared/public", "/mnt/public-data-a1/user", "/mnt/public-data-a1"), true},
		{"not a prefix", mk("/zz", "/mnt/path1"), false},
		{"bare word prefix is not a prefix", mk("/mntx", "/mnt/path1"), false},
		{"blank prefix disables alias instead of failing",
			&Remote{Type: "local", MountPoints: []string{"/m"}, Params: map[string]string{
				PathDisplayParamKey: "/a", PathActualParamKey: "  ",
			}}, true},
	}
	for _, tc := range cases {
		if got := tc.remote.ValidatePathActualWithinMountPoints(); got != tc.want {
			t.Errorf("%s: = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// A directory-style alias is configured with a trailing slash but users and the
// picker routinely omit it. Omitting it must still be treated as the alias root,
// while a sibling that merely shares the prefix must not be rewritten.
func TestApplyPathAliasTrailingSlashBoundary(t *testing.T) {
	r := testAliasRemote("/tmp-alias/", "/tmp/")

	if got, changed := r.ApplyPathAlias("/tmp-alias"); got != "/tmp/" || !changed {
		t.Errorf("ApplyPathAlias(%q) = (%q, %v), want (/tmp/, true)", "/tmp-alias", got, changed)
	}
	if got, changed := r.ApplyPathAlias("/tmp-aliasx"); got != "/tmp-aliasx" || changed {
		t.Errorf("sibling prefix must not be rewritten: (%q, %v)", got, changed)
	}
	// Restoring an alias-root path stays stable regardless of the trailing slash.
	for _, p := range []string{"/tmp-alias", "/tmp-alias/"} {
		if got := r.RestorePathAlias(p); got != p {
			t.Errorf("RestorePathAlias(%q) = %q, want unchanged", p, got)
		}
	}
	// Round-trip: the actual root maps back to the configured display form.
	if got := r.RestorePathAlias("/tmp/"); got != "/tmp-alias/" {
		t.Errorf("RestorePathAlias(/tmp/) = %q, want /tmp-alias/", got)
	}
}

// Object-storage remotes use an actual prefix with no leading or trailing
// slash ("cfs-volume-a"), unlike a local remote's absolute path. Matching must
// therefore be segment-bounded, not a plain string prefix: otherwise a sibling
// path that merely shares the display prefix is silently rewritten to a
// different bucket.
func TestApplyPathAliasObjectStorageBoundary(t *testing.T) {
	cases := []struct {
		name    string
		display string
		actual  string
		in      string
		want    string
		changed bool
	}{
		{"root", "/sharedfs", "cfs-volume-a",
			"/sharedfs", "cfs-volume-a", true},
		{"sub path", "/sharedfs", "cfs-volume-a",
			"/sharedfs/a/b", "cfs-volume-a/a/b", true},
		// The bug this guards: a plain prefix match turns this into
		// "cfs-volume-a-x", pointing at a different bucket prefix.
		{"sibling with dash", "/sharedfs", "cfs-volume-a",
			"/sharedfs-x", "/sharedfs-x", false},
		{"sibling with digit", "/sharedfs", "cfs-volume-a",
			"/sharedfs2", "/sharedfs2", false},
		{"actual passes through", "/sharedfs", "cfs-volume-a",
			"cfs-volume-a/a", "cfs-volume-a/a", false},
		{"other bucket", "/sharedfs", "cfs-volume-a",
			"other-bucket/z", "other-bucket/z", false},
		// A trailing slash on the configured display must behave the same.
		{"display with slash", "/sharedfs/", "cfs-volume-a",
			"/sharedfs/a", "cfs-volume-a/a", true},
		{"display with slash root", "/sharedfs/", "cfs-volume-a",
			"/sharedfs", "cfs-volume-a", true},
	}
	for _, tc := range cases {
		r := &Remote{Type: "s3", Params: map[string]string{
			PathDisplayParamKey: tc.display, PathActualParamKey: tc.actual,
		}}
		got, changed := r.ApplyPathAlias(tc.in)
		if got != tc.want || changed != tc.changed {
			t.Errorf("%s: ApplyPathAlias(%q) = (%q, %v), want (%q, %v)",
				tc.name, tc.in, got, changed, tc.want, tc.changed)
		}
	}
}

// Mixed trailing-slash styles must not lose the segment boundary when joining.
// display="/bucket/" + actual="bucket" would otherwise produce "bucket-x" for
// "/bucket/-x", colliding with a sibling and becoming impossible to restore.
func TestAliasJoinNeverLosesSegmentBoundary(t *testing.T) {
	for _, tc := range []struct{ display, actual string }{
		{"/bucket/", "bucket"},
		{"/bucket", "bucket/"},
		{"/bucket/", "bucket/"},
		{"/bucket", "bucket"},
	} {
		r := &Remote{Params: map[string]string{
			PathDisplayParamKey: tc.display, PathActualParamKey: tc.actual,
		}}
		got, changed := r.ApplyPathAlias("/bucket/-x")
		if !changed {
			t.Fatalf("display=%q actual=%q: /bucket/-x was not rewritten", tc.display, tc.actual)
		}
		if got != "bucket/-x" {
			t.Errorf("display=%q actual=%q: /bucket/-x -> %q, want bucket/-x (segment boundary kept)",
				tc.display, tc.actual, got)
		}
		if back := r.RestorePathAlias(got); back != "/bucket/-x" {
			t.Errorf("display=%q actual=%q: restore(%q) = %q, want /bucket/-x",
				tc.display, tc.actual, got, back)
		}
	}
}

// Restore must reproduce the configured display form, including its trailing
// slash, instead of inventing a form from the actual prefix.
func TestRestorePathAliasKeepsConfiguredDisplayForm(t *testing.T) {
	r := testAliasRemote("/sharedfs/", "cfs-volume-a")
	if got := r.RestorePathAlias("cfs-volume-a"); got != "/sharedfs/" {
		t.Errorf("root restore = %q, want the configured form with slash", got)
	}
	if got := r.RestorePathAlias("cfs-volume-a/a"); got != "/sharedfs/a" {
		t.Errorf("sub path restore = %q", got)
	}
}
