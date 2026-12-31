package api

import (
	"testing"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestValidateRemoteRejectsIncompleteRemotes(t *testing.T) {
	tests := []struct {
		name    string
		remote  *model.Remote
		wantErr bool
	}{
		{
			name: "local without mount point",
			remote: &model.Remote{
				Type:   "local",
				Params: map[string]string{dmRegionParamKey: "idc"},
			},
			wantErr: true,
		},
		{
			name: "filesystem with sftp enabled but missing host",
			remote: &model.Remote{
				Type:        "local",
				Params:      map[string]string{dmRegionParamKey: "idc", sftpEnabledParamKey: "true", "user": "alice"},
				MountPoints: []string{"/mnt/sharedfs02/public-data"},
			},
			wantErr: true,
		},
		{
			name: "filesystem with sftp enabled but missing user",
			remote: &model.Remote{
				Type:        "local",
				Params:      map[string]string{dmRegionParamKey: "idc", sftpEnabledParamKey: "true", "host": "h"},
				MountPoints: []string{"/mnt/sharedfs02/public-data"},
			},
			wantErr: true,
		},
		{
			name: "filesystem with sftp enabled but no mount point",
			remote: &model.Remote{
				Type:   "local",
				Params: map[string]string{dmRegionParamKey: "idc", sftpEnabledParamKey: "true", "host": "h", "user": "alice"},
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateRemote(tc.remote)
			if tc.wantErr && err == nil {
				t.Fatalf("validateRemote(%s) returned nil, want error", tc.remote.Type)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("validateRemote(%s) returned %v, want nil", tc.remote.Type, err)
			}
		})
	}
}

func TestValidateRemoteAllowsCompleteRemotes(t *testing.T) {
	tests := []*model.Remote{
		{Type: "local", Params: map[string]string{dmRegionParamKey: "idc"}, MountPoints: []string{"/data"}},
		{Type: "s3", Params: map[string]string{dmRegionParamKey: "idc"}},
		// Filesystem remote with SFTP enabled: mount point + bare host/user.
		{Type: "local", Params: map[string]string{dmRegionParamKey: "idc", sftpEnabledParamKey: "true", "host": "h", "user": "alice"}, MountPoints: []string{"/mnt/sharedfs02/public-data"}},
	}
	for _, remote := range tests {
		if err := validateRemote(remote); err != nil {
			t.Fatalf("validateRemote(%s) = %v, want nil", remote.Type, err)
		}
	}
}
