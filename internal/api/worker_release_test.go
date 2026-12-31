package api

import (
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestWorkerUpgradeAvailable(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	for _, tc := range []struct {
		name, current, latest, connection string
		want                              bool
	}{
		{"matching tag", "v0.4.7", "v0.4.7", "connected", false},
		{"matching hash", "7361d4912345", "7361d4912345", "connected", false},
		{"different hashes", "7361d4912345", "f11a912abcde", "connected", true},
		{"hash to tag", "7361d4912345", "v0.5.4", "connected", true},
		{"prerelease", "v0.5.4", "v0.5.5-rc.1", "connected", true},
		{"rollback", "v0.4.7-patch2", "v0.4.7-patch1", "connected", true},
		{"different spelling", "0.4.7", "v0.4.7", "connected", true},
		{"missing latest", "v0.4.7", "", "connected", false},
		{"missing current", "", "v0.4.7", "connected", false},
		{"offline", "v0.4.7", "v0.5.4", "disconnected", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			worker := &model.Worker{AgentVersion: tc.current, AvailableAgentVersion: tc.latest, ConnectionState: tc.connection}
			if got := server.workerView(worker, time.Now()).UpgradeAvailable; got != tc.want {
				t.Errorf("upgrade_available = %t, want %t", got, tc.want)
			}
		})
	}
}
