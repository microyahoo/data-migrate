package api

import (
	"testing"

	"github.com/microyahoo/dataflux/internal/config"
	"github.com/microyahoo/dataflux/internal/model"
)

// TestRestoreChecksumCapability covers the per-job override that keeps an
// explicit checksum comparison working on remotes whose sftp backend turned
// hash support off for throughput. Only an sftp endpoint that actually carries
// disable_hashcheck=true may be rewritten: everything else — s3, a plain
// filesystem remote, an sftp remote that already hashes, a bare local path —
// must be forwarded untouched.
func TestRestoreChecksumCapability(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	for _, remote := range []*model.Remote{
		{ID: "r1", Name: "sftp-on", Type: "local", MountPoints: []string{"/data"},
			Params: map[string]string{"sftp_enabled": "true", "disable_hashcheck": "true", "dm_region": "region-a"}},
		{ID: "r2", Name: "sftp-off", Type: "local", MountPoints: []string{"/data"},
			Params: map[string]string{"sftp_enabled": "true", "disable_hashcheck": "false", "dm_region": "region-a"}},
		{ID: "r3", Name: "sftp-unset", Type: "local", MountPoints: []string{"/data"},
			Params: map[string]string{"sftp_enabled": "true", "dm_region": "region-a"}},
		{ID: "r4", Name: "plain-local", Type: "local", MountPoints: []string{"/data"},
			Params: map[string]string{"dm_region": "region-a"}},
		{ID: "r5", Name: "bucket", Type: "s3",
			Params: map[string]string{"disable_hashcheck": "true", "dm_region": "region-a"}},
		{ID: "r6", Name: "sftp-bool", Type: "local", MountPoints: []string{"/data"},
			Params: map[string]string{"sftp_enabled": "true", "disable_hashcheck": "1", "dm_region": "region-a"}},
	} {
		if err := st.CreateRemote(remote); err != nil {
			t.Fatal(err)
		}
	}

	for _, tc := range []struct {
		name string
		in   string
		want string
	}{
		{"sftp with hashing off", "sftp-on:/data/a", "sftp-on,disable_hashcheck=false:/data/a"},
		{"sftp root only", "sftp-on:", "sftp-on,disable_hashcheck=false:"},
		{"sftp already hashing", "sftp-off:/data/a", "sftp-off:/data/a"},
		{"sftp without the switch", "sftp-unset:/data/a", "sftp-unset:/data/a"},
		{"rclone boolean spelling", "sftp-bool:/data/a", "sftp-bool,disable_hashcheck=false:/data/a"},
		{"plain filesystem remote", "plain-local:/data/a", "plain-local:/data/a"},
		{"s3 keeps its checksum default", "bucket:path/a", "bucket:path/a"},
		{"worker-local path", "/data/a", "/data/a"},
		{"unknown remote", "typo:/data/a", "typo:/data/a"},
		{"existing connection options preserved", "sftp-on,idle_timeout=0:/data/a",
			"sftp-on,idle_timeout=0,disable_hashcheck=false:/data/a"},
		{"already overridden", "sftp-on,disable_hashcheck=false:/data/a", "sftp-on,disable_hashcheck=false:/data/a"},
		{"existing true is flipped", "sftp-on,disable_hashcheck=true:/data/a",
			"sftp-on,disable_hashcheck=false:/data/a"},
		{"bare option is flipped", "sftp-on,disable_hashcheck:/data/a",
			"sftp-on,disable_hashcheck=false:/data/a"},
		{"uppercase false is kept", "sftp-on,disable_hashcheck=FALSE:/data/a",
			"sftp-on,disable_hashcheck=FALSE:/data/a"},
		{"flip preserves other options", "sftp-on,idle_timeout=0,disable_hashcheck=true:/data/a",
			"sftp-on,idle_timeout=0,disable_hashcheck=false:/data/a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := server.restoreSftpHashes(tc.in); got != tc.want {
				t.Fatalf("restoreSftpHashes(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}

	// Both endpoints are handled independently: the source is an sftp remote
	// with hashing off, the destination is s3 and must keep its own defaults.
	src, dst := server.RestoreChecksumCapability("sftp-on:/data/src", "bucket:dst")
	if src != "sftp-on,disable_hashcheck=false:/data/src" || dst != "bucket:dst" {
		t.Fatalf("RestoreChecksumCapability = (%q, %q)", src, dst)
	}

	// The override is scoped to the job: the remote's pushed configuration
	// still carries the fast default, so other tasks are unaffected.
	remote, _ := st.GetRemoteByName("sftp-on")
	if got := server.remoteRCParams(remote)["disable_hashcheck"]; got != "true" {
		t.Fatalf("pushed disable_hashcheck = %q, want the remote default to stay in effect", got)
	}
}
