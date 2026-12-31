package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentstate"
	"github.com/microyahoo/dataflux/internal/faultinject"
)

func TestAgentUpgradeUsesDurableHelperReceipt(t *testing.T) {
	for _, tc := range []struct {
		name, published, outcome                string
		recorded, allowStart, wantStart, wantOK bool
	}{
		{"launch", "build-123", "succeeded", false, true, true, true},
		{"changed release", "build-other", "", false, true, false, false},
		{"expired first delivery", "build-123", "", false, false, false, false},
		{"reconnect after deadline", "", "succeeded", true, false, false, true},
		{"still running after deadline", "", "running", true, false, false, false},
		{"rollback", "", "rolled_back", true, false, false, false},
		{"interrupted", "", "interrupted", true, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			id := "0f798077-28eb-4a74-b67e-46ac607dfc64"
			helper := filepath.Join(dir, "helper")
			t.Setenv("TEST_UPGRADE_DIR", dir)
			t.Setenv("TEST_UPGRADE_OUTCOME", tc.outcome)
			if err := os.WriteFile(helper, []byte(`#!/bin/sh
set -eu
case "$1" in
 start) test "$DATAFLUX_AGENT_ARTIFACT_BASE_URL" = https://releases.test
        touch "$TEST_UPGRADE_DIR/started" "$TEST_UPGRADE_DIR/$2" ;;
 status) printf '{"request_id":"%s","target_version":"build-123","status":"%s"}\n' "$2" "$TEST_UPGRADE_OUTCOME" ;;
 *) exit 1 ;;
esac
`), 0700); err != nil {
				t.Fatal(err)
			}
			if tc.recorded {
				if err := os.WriteFile(filepath.Join(dir, id), nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			m := &ReleaseMonitor{}
			m.current.Store(&releaseObservation{tc.published, time.Now().Add(time.Hour)})
			u := &AgentUpgrade{m, "https://releases.test", helper, dir}
			err := u.run(t.Context(), id, "build-123", false, tc.allowStart)
			if (err == nil) != tc.wantOK {
				t.Fatalf("upgrade result: %v", err)
			}
			if _, err := os.Stat(filepath.Join(dir, "started")); (err == nil) != tc.wantStart {
				t.Fatalf("start invoked: %v", err)
			}
			if tc.outcome == "running" {
				if !errors.Is(err, errUpgradePending) {
					t.Fatalf("running receipt: %v", err)
				}
			} else if tc.recorded && !tc.wantOK {
				var outcome *upgradeResultError
				if !errors.As(err, &outcome) || outcome.status != tc.outcome {
					t.Fatalf("lost helper status: %v", err)
				}
			}
		})
	}
}

func TestUpgradeStatusTimeoutLeavesReceiptPending(t *testing.T) {
	dir := t.TempDir()
	id := "0f798077-28eb-4a74-b67e-46ac607dfc64"
	if err := os.WriteFile(filepath.Join(dir, id), nil, 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "helper")
	if err := os.WriteFile(path, []byte("#!/bin/sh\nsleep 60 &\nwait\n"), 0700); err != nil {
		t.Fatal(err)
	}
	u := AgentUpgrade{helper: path, results: dir}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	err := u.run(ctx, id, "release", false, false)
	if !errors.Is(err, errUpgradePending) || time.Since(started) > 2*time.Second {
		t.Fatalf("status probe took %s: %v", time.Since(started), err)
	}
}

func TestUpgradeResultPersistsAfterTransientFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dir := t.TempDir()
	const id = "0f798077-28eb-4a74-b67e-46ac607dfc64"
	helper := filepath.Join(dir, "helper")
	require.NoError(t, os.WriteFile(filepath.Join(dir, id), nil, 0600))
	require.NoError(t, os.WriteFile(helper, []byte(`#!/bin/sh
printf '%s\n' "$1" >> "$0.calls"
test "$1" = status || exit 1
printf '{"request_id":"%s","target_version":"release","status":"succeeded"}\n' "$2"
`), 0700))

	faults := faultinject.New()
	point := faultinject.AgentDurableEventBeforeCommit
	faults.Arm(point, 1, errors.New("transient SQLite write failure"))
	state, err := agentstate.Open(filepath.Join(dir, "agent.db"), agentstate.WithFaultInjector(faults))
	require.NoError(t, err)
	t.Cleanup(func() { _ = state.Close() })
	ledger, err := state.StateStoreID(ctx)
	require.NoError(t, err)
	executor, err := NewExecutor(ctx, state, &fakeRclone{}, ExecutorConfig{
		WorkerID: "worker", AgentEpoch: "epoch", NodeUID: "node", RcloneInstanceID: "rcd", WorkerDir: dir,
		IndependentRCD: true, Upgrade: &AgentUpgrade{helper: helper, results: dir},
	})
	require.NoError(t, err)
	command := &agentv1.Command{
		Deadline:       timestamppb.New(time.Now().Add(time.Minute)),
		SchedulerEpoch: 1,
		Action: &agentv1.Command_UpgradeAgent{UpgradeAgent: &agentv1.UpgradeAgent{
			NodeUid: "node", StateStoreId: ledger, TargetVersion: "release",
		}},
	}
	_, err = executor.HandleCommand(ctx, id, command)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return faults.HitCount(point) > 0 }, 2*time.Second, 5*time.Millisecond)
	duplicate, err := executor.HandleCommand(ctx, id, command)
	require.NoError(t, err)
	require.True(t, duplicate)
	waitCommandCompleted(t, state, id)

	events, err := state.ListEventsAfter(ctx, "epoch", 0, 10)
	require.NoError(t, err)
	require.Len(t, events, 1)
	var event agentv1.Event
	require.NoError(t, proto.Unmarshal(events[0].Payload, &event))
	require.Equal(t, id, event.GetCommandResult().GetCommandId())
	require.True(t, event.GetCommandResult().GetSuccess())
	calls, err := os.ReadFile(helper + ".calls")
	require.NoError(t, err)
	require.Equal(t, "status\n", string(calls))
}

func TestPlaintextUpgradeDisabledReason(t *testing.T) {
	u, err := NewAgentUpgrade(&ReleaseMonitor{}, "https://release.test", false)
	if u != nil || err == nil || !strings.Contains(err.Error(), "HTTPS") {
		t.Fatalf("plaintext upgrade: %v %v", u, err)
	}
}
