package model

import (
	"testing"
	"time"
)

func localRemoteForMountTest(mounts ...string) *Remote {
	return &Remote{Name: "localbox", Type: "local", MountPoints: mounts}
}

// ConfirmedMissingMountForRemote must treat a snapshot as missing only when
// it is trustworthy: a successful probe, taken after the remote's latest
// update, within MountSnapshotMaxAge. Every other state is unknown.
func TestConfirmedMissingMountForRemoteStates(t *testing.T) {
	tests := []struct {
		name         string
		checked      *time.Time
		err          string
		remoteAt     time.Time
		remoteMounts []string
		mounts       []string
		want         bool
	}{
		{
			name:    "never probed",
			checked: nil,
			want:    false,
		},
		{
			name:     "failed probe",
			checked:  ptr(time.Now().UTC()),
			err:      "probe timed out",
			remoteAt: time.Time{},
			want:     false,
		},
		{
			name:     "confirmed missing with a fresh snapshot",
			checked:  ptr(time.Now().UTC()),
			remoteAt: time.Time{},
			want:     true,
		},
		{
			name:     "stale snapshot predating the remote update",
			checked:  ptr(time.Now().UTC().Add(-2 * time.Hour)),
			remoteAt: time.Now().UTC(),
			want:     false,
		},
		{
			name:     "expired snapshot beyond the max age",
			checked:  ptr(time.Now().UTC().Add(-2 * MountSnapshotMaxAge)),
			remoteAt: time.Time{},
			want:     false,
		},
		{
			name:     "mounts present with a fresh snapshot",
			checked:  ptr(time.Now().UTC()),
			remoteAt: time.Time{},
			mounts:   []string{"/data/localbox"},
			want:     false,
		},
		{
			name:         "empty remote mount entries never count as missing",
			checked:      ptr(time.Now().UTC()),
			remoteAt:     time.Time{},
			remoteMounts: []string{"", "/data/localbox"},
			mounts:       []string{"/data/localbox"},
			want:         false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			remoteMounts := tc.remoteMounts
			if len(remoteMounts) == 0 {
				remoteMounts = []string{"/data/localbox"}
			}
			probe := localRemoteForMountTest(remoteMounts...)
			probe.UpdatedAt = tc.remoteAt
			w := &Worker{
				LocalMountPoints:     tc.mounts,
				LocalMountCheckedAt:  tc.checked,
				LocalMountCheckError: tc.err,
			}
			if got := ConfirmedMissingMountForRemote(w, probe); got != tc.want {
				t.Fatalf("ConfirmedMissingMountForRemote = %v, want %v", got, tc.want)
			}
		})
	}
}

func ptr(t time.Time) *time.Time {
	return &t
}
