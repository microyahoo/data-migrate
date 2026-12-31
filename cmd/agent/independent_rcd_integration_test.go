package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/agentserver"
	"github.com/microyahoo/dataflux/internal/agentstate"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	dbmigrations "github.com/microyahoo/dataflux/migrations"
)

// Uses the release rclone and the built Agent. Only systemd MainPID lookup
// is substituted so this test can run in a container without a service manager.
func TestIndependentRCDProcessRestart(t *testing.T) {
	for _, scenario := range []string{"copy-running", "move-finished-offline", "stop-offline", "stop-offline-failover", "size-result", "empty-ledger", "rcd-replaced", "rcd-replaced-retry", "rcd-upgrade", "rcd-upgrade-pending-move-result", "partial-move", "copyfile-graceful", "copyfile-failover", "copyfile-rcd-replaced", "copyfile-rcd-replaced-without-job-id", "copyfile-manifest-cancel", "sample-failover", "move-stop-before-delivery", "move-start-expires-after-stop-receipt", "move-start-crossed-restart"} {
		t.Run(scenario, func(t *testing.T) { testIndependentRCDRestart(t, scenario) })
	}
}

func testIndependentRCDRestart(t *testing.T, scenario string) {
	dsn, agent, rcbin := os.Getenv("DATAFLUX_TEST_PG_DSN"), os.Getenv("DATAFLUX_TEST_AGENT_BINARY"), os.Getenv("RCLONE_BINARY")
	if dsn == "" || agent == "" || rcbin == "" {
		t.Skip("requires disposable DATAFLUX_TEST_PG_DSN, DATAFLUX_TEST_AGENT_BINARY and RCLONE_BINARY")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 70*time.Second)
	defer cancel()
	if err := dbmigrations.Up(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	pg, err := store.NewPG(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pg.Close)
	id := uuid.NewString()
	dir := t.TempDir()
	work, src, dst := filepath.Join(dir, "work"), filepath.Join(dir, "src"), filepath.Join(dir, "dst")
	for _, d := range []string{work, src, dst} {
		if err := os.Mkdir(d, 0750); err != nil {
			t.Fatal(err)
		}
	}
	dataSize := 2 << 20
	if scenario == "stop-offline-failover" || scenario == "copy-running" {
		dataSize = 8 << 20 // Keep the transfer running through the recovery sweep.
	}
	data := make([]byte, dataSize)
	if _, err := rand.Read(data); err != nil {
		t.Fatal(err)
	}
	if scenario == "sample-failover" {
		data = bytes.Repeat([]byte("some/path\n"), 200000)
	}
	if err := os.WriteFile(filepath.Join(src, "object"), data, 0600); err != nil {
		t.Fatal(err)
	}
	startProcess := func(name, bin string, args ...string) *exec.Cmd {
		t.Helper()
		f, err := os.Create(filepath.Join(dir, name+".log"))
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, bin, args...)
		cmd.Stdout, cmd.Stderr = f, f
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		f.Close()
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
			if t.Failed() {
				out, _ := os.ReadFile(f.Name())
				t.Logf("%s: %s", name, out)
			}
		})
		return cmd
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rcAddr := listener.Addr().String()
	listener.Close()
	pass := uuid.NewString()
	rconf := filepath.Join(dir, "rclone.conf")
	if err := os.WriteFile(rconf, []byte("[manifest]\ntype = local\n"), 0600); err != nil {
		t.Fatal(err)
	}
	startDaemon := func(label string) *exec.Cmd {
		t.Helper()
		daemon := startProcess(label, rcbin, "rcd", "--rc-addr", rcAddr, "--rc-user", "test", "--rc-pass", pass, "--config", rconf, "--disable", "Copy,Move", "--bwlimit", "256k", "--multi-thread-streams", "0")
		if err := os.WriteFile(filepath.Join(dir, "systemctl"), []byte(fmt.Sprintf("#!/bin/sh\necho %d\n", daemon.Process.Pid)), 0755); err != nil {
			t.Fatal(err)
		}
		return daemon
	}
	daemon := startDaemon("rcd")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	rc := rcloneclient.New("http://"+rcAddr, "test", pass)
	wait := func(name string, fn func() bool) {
		t.Helper()
		for !fn() {
			select {
			case <-ctx.Done():
				t.Fatal("timed out waiting for " + name)
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	var identity rcloneclient.DaemonIdentity
	wait("rcd", func() bool { identity, err = rc.DaemonIdentity(ctx); return err == nil })
	control, err := agentserver.New(pg, pg)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := pg.AcquireOrRenewLease(ctx, store.AcquireOrRenewLeaseParams{LeaseKey: id, Owner: id, TTL: 2 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	control.ActivateLease(lease)
	sch := scheduler.New(pg)
	sch.ConfigureAgentDispatch(pg)
	sch.ActivateAgentDispatch(lease)
	// The unprivileged fixture exercises a source-local transfer. Map its
	// test remote onto the destination directory owned by the test process.
	sch.FsRegionRewriter = func(a, b, _, _, _ string, _ scheduler.TransferMode) (string, string, error) {
		if b == "test-destination:" {
			b = dst
		}
		return a, b, nil
	}
	control.OnAttemptUpdate = sch.HandleAgentAttemptUpdate
	listen := func() net.Listener {
		t.Helper()
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		return l
	}
	var stopServer func()
	serve := func(primary *agentserver.Server, l net.Listener) string {
		grpcServer := grpc.NewServer()
		agentv1.RegisterAgentControlServiceServer(grpcServer, primary)
		t.Cleanup(grpcServer.GracefulStop)
		go grpcServer.Serve(l)
		stopServer = grpcServer.Stop
		return l.Addr().String()
	}
	deliver := func(primary *agentserver.Server) func() {
		deliveryCtx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			primary.RunDelivery(deliveryCtx, 20*time.Millisecond)
		}()
		shutdown := func() { stop(); <-done }
		t.Cleanup(shutdown)
		return shutdown
	}
	address := serve(control, listen())
	stopDelivery := deliver(control)
	adb := filepath.Join(dir, "agent.db")
	cfg := filepath.Join(dir, "agent.toml")
	if err := os.WriteFile(cfg, []byte("[agent]\nstate_dir = "+strconv.Quote(dir)+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	start := func(label, ledger string) *exec.Cmd {
		return startProcess(label, agent, "--config", cfg, "--independent-rcd", "--supervise-rclone=false", "--server", address, "--region", "idc", "--worker-id", id, "--node-uid", id, "--worker-dir", work, "--state", ledger, "--rc-addr", rcAddr, "--rc-user", "test", "--rc-pass", pass, "--rclone-config", rconf, "--rclone-log", filepath.Join(dir, "rc.log"), "--admin-addr", "127.0.0.1:0")
	}
	if err := checkIndependentServer(ctx, address); err != nil {
		t.Fatal(err)
	}
	first := start("first", adb)
	wait("connected Agent", func() bool {
		w, ok := pg.GetWorker(id)
		return ok && w.HealthState == "healthy" && w.ConnectionState == "connected" && w.RcloneInstanceID == identity.Generation
	})
	db, err := sql.Open("sqlite", "file:"+adb+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if strings.HasPrefix(scenario, "copyfile-") || scenario == "sample-failover" {
		done := make(chan error, 1)
		target := filepath.Join(dst, "object")
		var sample agentv1.MeasureSourceSizeResult
		go func() {
			cmd := &agentv1.Command{Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER, Action: &agentv1.Command_CopyFile{CopyFile: &agentv1.CopyFile{SourceFs: src, SourceRemote: "object", DestinationFs: dst, DestinationRemote: "object"}}}
			action := "copy_file"
			if scenario == "sample-failover" {
				action = "measure_source_size"
				cmd.Action = &agentv1.Command_MeasureSourceSize{MeasureSourceSize: &agentv1.MeasureSourceSize{TaskId: id, ListType: "file_list", ManifestFs: "manifest:" + src, ManifestPath: "object", SampleOnly: true, SampleSize: 2}}
			}
			if scenario == "copyfile-manifest-cancel" {
				action = "build_diff_manifest"
				cmd.Action = &agentv1.Command_BuildDiffManifest{BuildDiffManifest: &agentv1.BuildDiffManifest{
					JobId: id, Phase: agentcontract.DiffManifestPhaseStage,
					ManifestFs: "manifest:" + src, ManifestPath: "object",
					TargetInventoryFs: "manifest:" + src, TargetInventoryPath: "object",
				}}
			}
			result, err := control.Execute(ctx, id, "worker", action, cmd)
			if err == nil && scenario == "sample-failover" {
				err = json.Unmarshal(result.ResultData, &sample)
			}
			done <- err
		}()
		var group string
		var job int64
		wait("copyfile checkpoint", func() bool {
			return db.QueryRow("SELECT job_group,job_id FROM copy_steps WHERE job_id>0 AND finished=0").Scan(&group, &job) == nil
		})
		if scenario == "copyfile-manifest-cancel" {
			cmd := &agentv1.Command{Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER,
				Action: &agentv1.Command_CancelManifestOperation{CancelManifestOperation: &agentv1.CancelManifestOperation{JobId: id}}}
			if _, err := control.Execute(ctx, id, "worker", "cancel_manifest_operation", cmd); err != nil {
				t.Fatal(err)
			}
			status, err := rc.JobStatus(ctx, job)
			if err != nil || status.ExecuteID != identity.Generation || status.Group != group || !status.Finished || status.Success {
				t.Fatalf("cancel acknowledged before the original rcd job stopped: %+v %v", status, err)
			}
			if err := <-done; err == nil {
				t.Fatal("canceled manifest producer succeeded")
			}
			return
		}
		if err := first.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		if err := first.Wait(); err != nil {
			t.Fatal(err)
		}
		replacement := strings.HasPrefix(scenario, "copyfile-rcd-replaced")
		if scenario == "copyfile-rcd-replaced-without-job-id" {
			// Leave the journal in its commit-before-send state, as if the
			// first Agent exited before checkpointing the accepted job ID.
			journal, err := sql.Open("sqlite", "file:"+adb+"?mode=rw")
			if err != nil {
				t.Fatal(err)
			}
			_, err = journal.ExecContext(ctx, "UPDATE copy_steps SET job_id=0 WHERE job_group=?", group)
			closeErr := journal.Close()
			if err != nil {
				t.Fatal(err)
			}
			if closeErr != nil {
				t.Fatal(closeErr)
			}
			job = 0
		}
		if replacement {
			if err := daemon.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			_ = daemon.Wait()
			startDaemon("replacement")
		}
		if scenario == "copyfile-failover" || scenario == "sample-failover" {
			stopDelivery()
			control.Deactivate()
			ok, err := pg.ReleaseLease(ctx, store.ReleaseLeaseParams{LeaseKey: id, Owner: id, Epoch: lease.Epoch})
			if err != nil || !ok {
				t.Fatalf("release lease: %v %v", ok, err)
			}
			next, err := pg.AcquireOrRenewLease(ctx, store.AcquireOrRenewLeaseParams{LeaseKey: id, Owner: id + "-new", TTL: 2 * time.Minute})
			if err != nil || next.Epoch <= lease.Epoch {
				t.Fatalf("new lease: %+v %v", next, err)
			}
			primary, err := agentserver.New(pg, pg)
			if err != nil {
				t.Fatal(err)
			}
			primary.ActivateLease(next)
			address = serve(primary, listen())
			deliver(primary)
			// Persist exactly the fence an earlier command from this primary
			// establishes, before admitting the outstanding copyfile replay.
			state, err := agentstate.Open(adb)
			if err != nil {
				t.Fatal(err)
			}
			err = state.ObserveSchedulerEpoch(ctx, next.Epoch)
			state.Close()
			if err != nil {
				t.Fatal(err)
			}
		}
		start("second", adb)
		select {
		case err := <-done:
			if replacement {
				var failure string
				queryErr := db.QueryRow("SELECT failure FROM copy_steps WHERE job_group=? AND job_id=? AND generation=? AND finished=1", group, job, identity.Generation).Scan(&failure)
				if err == nil || queryErr != nil || !strings.Contains(failure, "verify destination") {
					t.Fatalf("command=%v checkpoint=%v failure=%q", err, queryErr, failure)
				}
				matches, err := rc.JobsByGroup(ctx, group)
				if err != nil || len(matches) != 0 {
					t.Fatalf("unexpected replacement jobs=%v err=%v", matches, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		matches, err := rc.JobsByGroup(ctx, group)
		if err != nil || len(matches) != 1 || matches[0].ID != job || matches[0].ExecuteID != identity.Generation || !matches[0].Success {
			t.Fatalf("copyfile jobs=%+v err=%v", matches, err)
		}
		if scenario == "sample-failover" {
			if sample.TotalEntries != 200000 || sample.SampledEntries == 0 {
				t.Fatalf("unexpected manifest sample: %v", &sample)
			}
			target = sample.MaterializedPath
		}
		copied, err := os.ReadFile(target)
		if err != nil || !bytes.Equal(copied, data) {
			t.Fatalf("copyfile data mismatch: %v", err)
		}
		return
	}
	task := &model.Task{ID: "task-" + id, Name: "restart", TaskType: model.TaskTypeSync, SourceFS: src, DestinationFS: "test-destination:", Status: model.TaskStatusRunning, CreatedAt: time.Now(), UpdatedAt: time.Now()}
	task.PinnedWorkers = []string{id}
	shard := &model.Shard{ID: "shard-" + id, TaskID: task.ID, Status: model.ShardStatusPending, CreatedAt: time.Now(), UpdatedAt: time.Now(), Paths: []string{"object"}, KnownFiles: true}
	const manifestFiles = 4096
	var manifestPaths []string
	if scenario == "copy-running" {
		manifestPaths = make([]string, 0, manifestFiles+1)
		manifestPaths = append(manifestPaths, "object")
		for i := 0; i < manifestFiles; i++ {
			name := fmt.Sprintf("manifest-copy-entry-%05d", i)
			if err := os.WriteFile(filepath.Join(src, name), []byte(name), 0600); err != nil {
				t.Fatal(err)
			}
			manifestPaths = append(manifestPaths, name)
		}
		task.FilterType, task.ManifestProducerWorkerID = model.FilterFileList, id
		shard.Paths = nil
		shard.TotalFiles = int64(len(manifestPaths))
		shard.ManifestPath = filepath.Join(work, "recovery-shard.txt")
		if err := os.WriteFile(shard.ManifestPath, []byte(strings.Join(manifestPaths, "\n")+"\n"), 0640); err != nil {
			t.Fatal(err)
		}
	}
	if scenario == "size-result" {
		task.TaskType = model.TaskTypeInsight
	}
	if scenario == "partial-move" {
		if err := os.WriteFile(filepath.Join(src, "small"), []byte("moved"), 0600); err != nil {
			t.Fatal(err)
		}
		shard.Paths = []string{"small", "object"}
	}
	if scenario == "move-finished-offline" || scenario == "rcd-upgrade-pending-move-result" || scenario == "partial-move" || strings.HasPrefix(scenario, "move-stop-before") || scenario == "move-start-expires-after-stop-receipt" || scenario == "move-start-crossed-restart" {
		task.TaskType = model.TaskTypeLanding
	}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := pg.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	if scenario == "move-stop-before-delivery" || scenario == "move-start-expires-after-stop-receipt" {
		stopDelivery()
	}
	if scenario == "move-start-crossed-restart" {
		// The Agent still has the old generation pinned. The new daemon
		// receives the actual Move before the next periodic identity probe.
		if err := daemon.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		_ = daemon.Wait()
		startDaemon("replacement-before-start")
		old := identity.Generation
		wait("replacement daemon ready", func() bool {
			identity, err = rc.DaemonIdentity(ctx)
			return err == nil && identity.Generation != old
		})
	}
	if err := sch.Dispatch(ctx, task, shard); err != nil {
		t.Fatal(err)
	}
	if scenario == "move-start-expires-after-stop-receipt" {
		current, _ := pg.GetShard(shard.ID)
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(ctx)
		tag, err := conn.Exec(ctx, `UPDATE agent_commands SET expires_at=now()-interval '1 second'
			WHERE attempt_id=$1 AND command_type='start_move' AND status='pending'`, current.AttemptID)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatalf("expire pending start rows=%d err=%v", tag.RowsAffected(), err)
		}
		task.Status = model.TaskStatusCanceling
		if err := pg.UpdateTask(task); err != nil {
			t.Fatal(err)
		}
		if n, err := sch.StopTask(task.ID, "stop before start expires"); err != nil || n != 1 {
			t.Fatalf("stops=%d err=%v", n, err)
		}
		stop := deliver(control)
		wait("stop intent in SQLite", func() bool {
			var present bool
			return db.QueryRow("SELECT EXISTS(SELECT 1 FROM stop_intents WHERE attempt_id=?)", current.AttemptID).Scan(&present) == nil && present
		})
		stop()
		count, err := pg.ExpireUnsentIndependentStarts(ctx, time.Now())
		if err != nil || count != 1 {
			t.Fatalf("expired starts=%d err=%v", count, err)
		}
		if err := first.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		_ = first.Wait()
		wait("original ledger offline", func() bool {
			w, ok := pg.GetWorker(id)
			return ok && w.ConnectionState == "disconnected"
		})
		if err := pg.DeleteShardsByTask(task.ID); err != nil {
			t.Fatal(err)
		}
		deliver(control)
		start("second", adb)
		wait("unsent start left no executing work after reconnect", func() bool {
			var attempts, executing int
			return db.QueryRow("SELECT COUNT(*) FROM task_attempts WHERE attempt_id=?", current.AttemptID).Scan(&attempts) == nil && attempts == 0 &&
				db.QueryRow("SELECT COUNT(*) FROM command_receipts WHERE status='executing'").Scan(&executing) == nil && executing == 0
		})
		jobs, err := rc.JobsByGroup(ctx, current.AttemptID)
		if err != nil || len(jobs) != 0 {
			t.Fatalf("obsolete Move executed after task deletion: jobs=%v err=%v", jobs, err)
		}
		return
	}
	if scenario == "move-stop-before-delivery" {
		if err := first.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		_ = first.Wait()
		wait("pending start disconnected", func() bool {
			w, ok := pg.GetWorker(id)
			return ok && w.ConnectionState == "disconnected"
		})
		task.Status = model.TaskStatusCanceling
		if err := pg.UpdateTask(task); err != nil {
			t.Fatal(err)
		}
		if n, err := sch.StopTask(task.ID, "offline before delivery"); err != nil || n != 1 {
			t.Fatalf("stops=%d err=%v", n, err)
		}
		deliver(control)
		start("second", adb)
		var attempt string
		wait("original Move canceled before starting", func() bool {
			s, ok := pg.GetShard(shard.ID)
			if !ok || s.Status != model.ShardStatusCanceled {
				return false
			}
			attempt = s.AttemptID
			return attempt != "" && s.AssignmentVersion == 1
		})
		jobs, err := rc.JobsByGroup(ctx, attempt)
		if err != nil || len(jobs) != 0 {
			t.Fatalf("unexpected Move jobs=%+v err=%v", jobs, err)
		}
		if source, err := os.ReadFile(filepath.Join(src, "object")); err != nil || !bytes.Equal(source, data) {
			t.Fatalf("original source changed: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dst, "object")); !os.IsNotExist(err) {
			t.Fatalf("unexpected destination, stat err=%v", err)
		}
		return
	}
	var attempt, command string
	var job int64
	wait("confirmed running job", func() bool {
		return db.QueryRow("SELECT attempt_id,command_id,rclone_job_id FROM task_attempts WHERE state='running'").Scan(&attempt, &command, &job) == nil
	})
	before, err := rc.JobStatus(ctx, job)
	if err != nil || (scenario != "size-result" && before.Finished) || before.Group != attempt {
		t.Fatalf("before restart: %+v %v", before, err)
	}
	upgradeConfig := filepath.Join(dir, "upgrade.toml")
	if scenario == "copy-running" || strings.HasPrefix(scenario, "rcd-upgrade") {
		// Verify the same configuration used by the installer.
		contents := fmt.Sprintf(`[agent]
server_addr = %q
state_dir = %q
node_uid = %q
region = "idc"
admin_addr = "0.0.0.0:19081"
[rclone]
independent = true
supervise = false
rc_addr = %q
rc_user = "test"
rc_password = %q
`, address, dir, id, rcAddr, pass)
		if err := os.WriteFile(upgradeConfig, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
		adminURL, err := exec.CommandContext(ctx, agent, "check-independent-upgrade", upgradeConfig).Output()
		if err != nil || string(adminURL) != "http://127.0.0.1:19081\n" {
			t.Fatalf("live Agent upgrade preflight: output=%q err=%v", adminURL, err)
		}
		duplicate := start("duplicate", adb)
		if err := duplicate.Wait(); err == nil {
			t.Fatal("second Agent acquired the same state directory")
		}
		output, err := os.ReadFile(filepath.Join(dir, "duplicate.log"))
		if err != nil || !bytes.Contains(output, []byte("lock Agent state directory")) {
			t.Fatalf("unexpected duplicate Agent result: %s %v", output, err)
		}
	}
	if scenario == "partial-move" {
		wait("small file moved before stop", func() bool {
			_, err := os.Stat(filepath.Join(src, "small"))
			return os.IsNotExist(err)
		})
	}
	if scenario == "rcd-upgrade-pending-move-result" {
		stopServer()
		wait("successful Move persisted in SQLite while the Server is offline", func() bool {
			var state string
			return db.QueryRow(`SELECT a.state FROM task_attempts a JOIN attempt_outcomes o USING(attempt_id)
				WHERE a.attempt_id=?`, attempt).Scan(&state) == nil && state == "succeeded"
		})
	}
	if err := first.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = first.Wait()
	wait("disconnected protected shard", func() bool {
		s, ok := pg.GetShard(shard.ID)
		return ok && s.AttemptID == attempt && s.Status == model.ShardStatusUnknown
	})
	for _, s := range pg.ListUnknownShards(100) {
		if s.ID == shard.ID {
			t.Fatal("original job was made eligible for redistribution")
		}
	}
	if scenario == "empty-ledger" {
		original, _ := pg.GetWorker(id)
		replacement := start("empty", filepath.Join(dir, "empty.db"))
		var connected *model.Worker
		wait("replacement with a fresh SQLite ledger", func() bool {
			var ok bool
			connected, ok = pg.GetWorker(id)
			return ok && connected.ConnectionState == "connected" && connected.StateStoreID != "" && connected.StateStoreID != original.StateStoreID
		})
		eligible, err := pg.ListCommandsForDelivery(ctx, store.ListCommandsForDeliveryParams{WorkerID: id, ConnectionID: connected.ConnectionID, Now: time.Now().Add(time.Hour)})
		if err != nil || len(eligible) != 0 {
			t.Fatalf("commands listed for replacement=%v err=%v", eligible, err)
		}
		claimed, err := pg.RecordCommandDelivery(ctx, store.RecordCommandDeliveryParams{CommandID: command, ConnectionID: connected.ConnectionID, NextRetryAt: time.Now()})
		if err != nil || claimed {
			t.Fatalf("replacement claimed original command=%v err=%v", claimed, err)
		}
		if err := replacement.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		_ = replacement.Wait()
	}
	want := model.ShardStatusSucceeded
	if scenario == "move-finished-offline" {
		wait("rcd to finish while Agent is offline", func() bool { j, err := rc.JobStatus(ctx, job); return err == nil && j.Finished && j.Success })
	}
	if scenario == "stop-offline-failover" {
		task.Status = model.TaskStatusCanceling
		if err := pg.UpdateTask(task); err != nil {
			t.Fatal(err)
		}
		stopDelivery()
		control.Deactivate()
		ok, err := pg.ReleaseLease(ctx, store.ReleaseLeaseParams{LeaseKey: id, Owner: id, Epoch: lease.Epoch})
		if err != nil || !ok {
			t.Fatalf("release lease: %v %v", ok, err)
		}
		if n, err := sch.StopTask(task.ID, "late old primary stop"); err != nil || n != 0 {
			t.Fatalf("old primary persisted %d stops, err=%v", n, err)
		}
		next, err := pg.AcquireOrRenewLease(ctx, store.AcquireOrRenewLeaseParams{LeaseKey: id, Owner: id + "-new", TTL: 2 * time.Minute})
		if err != nil || next.Epoch <= lease.Epoch {
			t.Fatalf("new lease: %+v %v", next, err)
		}
		primary, err := agentserver.New(pg, pg)
		if err != nil {
			t.Fatal(err)
		}
		primary.ActivateLease(next)
		newScheduler := scheduler.New(pg)
		newScheduler.ConfigureAgentDispatch(pg)
		newScheduler.ActivateAgentDispatch(next)
		primary.OnAttemptUpdate = newScheduler.HandleAgentAttemptUpdate
		background, stop := context.WithCancel(ctx)
		defer stop()
		newScheduler.RunBackground(background)
		wait("new primary persisted the offline stop", func() bool {
			queued, err := pg.HasActiveStopCommand(ctx, attempt)
			return err == nil && queued
		})
		address = serve(primary, listen())
		deliver(primary)
		want = model.ShardStatusCanceled
	}
	if scenario == "stop-offline" || scenario == "partial-move" || scenario == "rcd-replaced" || scenario == "move-start-crossed-restart" {
		task.Status = model.TaskStatusCanceling
		if err := pg.UpdateTask(task); err != nil {
			t.Fatal(err)
		}
		if count, err := sch.StopTask(task.ID, "stop during restart"); err != nil || count != 1 {
			t.Fatalf("persisted stops=%d err=%v", count, err)
		}
		want = model.ShardStatusCanceled
	}
	if strings.HasPrefix(scenario, "rcd-upgrade") {
		if output, err := exec.CommandContext(ctx, agent, "record-rclone-upgrade", upgradeConfig).CombinedOutput(); err != nil {
			t.Fatalf("record rclone generation: %v\n%s", err, output)
		}
		if err := daemon.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		_ = daemon.Wait()
		startDaemon("upgraded-rcd")
		if scenario == "rcd-upgrade-pending-move-result" {
			address = serve(control, listen())
		}
		start("upgraded-agent", adb)
		if scenario == "rcd-upgrade-pending-move-result" {
			wait("upgrade preserved the successful Move and acknowledged its result", func() bool {
				s, shardOK := pg.GetShard(shard.ID)
				w, workerOK := pg.GetWorker(id)
				var pending int
				err := db.QueryRow("SELECT COUNT(*) FROM attempt_outcomes WHERE attempt_id=?", attempt).Scan(&pending)
				return err == nil && pending == 0 && shardOK && workerOK && s.Status == model.ShardStatusSucceeded &&
					s.AttemptID == attempt && s.AssignmentVersion == 1 && !s.RCDAssignmentHeld && w.ActiveShards == 0
			})
			if _, err := os.Stat(filepath.Join(src, "object")); !os.IsNotExist(err) {
				t.Fatalf("Move source is still present: %v", err)
			}
			if moved, err := os.ReadFile(filepath.Join(dst, "object")); err != nil || !bytes.Equal(moved, data) {
				t.Fatalf("Move destination differs: %v", err)
			}
			return
		}
		wait("upgrade failed the shard and released capacity", func() bool {
			s, shardOK := pg.GetShard(shard.ID)
			w, workerOK := pg.GetWorker(id)
			return shardOK && workerOK && s.Status == model.ShardStatusFailed && s.Retries == 0 &&
				s.NextRetryAt == nil && !s.RCDAssignmentHeld && w.ActiveShards == 0 &&
				w.RcloneInstanceID != identity.Generation && w.ConnectionState == "connected"
		})
		wait("task finalized without a retry", func() bool {
			task, ok := pg.GetTask(task.ID)
			return ok && task.Status == model.TaskStatusFailed
		})
		result, err := pg.RetryTaskShards(ctx, task.ID, shard.ID, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if err := sch.Dispatch(ctx, result.Task, result.Shard); err != nil {
			t.Fatal(err)
		}
		wait("manual retry completed", func() bool {
			s, ok := pg.GetShard(shard.ID)
			return ok && s.Status == model.ShardStatusSucceeded && s.AssignmentVersion == 2
		})
		if copied, err := os.ReadFile(filepath.Join(dst, "object")); err != nil || !bytes.Equal(copied, data) {
			t.Fatalf("retry destination differs: %v", err)
		}
		return
	}
	if scenario == "rcd-replaced" || scenario == "rcd-replaced-retry" {
		filesFrom, err := filepath.Glob(filepath.Join(work, "independent-files-from-*.txt"))
		if err != nil || len(filesFrom) != 1 {
			t.Fatalf("temporary files-from lists=%v err=%v", filesFrom, err)
		}
		if err := daemon.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		_ = daemon.Wait()
		startDaemon("new-rcd")
		wait("new rcd listener", func() bool {
			conn, err := net.DialTimeout("tcp", rcAddr, 100*time.Millisecond)
			if err != nil {
				return false
			}
			conn.Close()
			return true
		})
		// rclone assigns an ID even to synchronous RC requests.
		for i := int64(1); i < job; i++ {
			if err := rc.Ping(ctx); err != nil {
				t.Fatal(err)
			}
		}
		other, err := rc.AsyncCopy(ctx, src, filepath.Join(dir, "unrelated"), "", "other-group", rcloneclient.JobConfig{})
		if err != nil || other != job {
			t.Fatalf("reused ID=%d want=%d err=%v", other, job, err)
		}
		start("second", adb)
		wait("Agent reconnected to new rcd", func() bool {
			w, ok := pg.GetWorker(id)
			return ok && w.ConnectionState == "connected" && w.RcloneInstanceID != identity.Generation
		})
		wait("original execution failed in the Agent ledger", func() bool {
			var state, stage string
			return db.QueryRow(`SELECT state,stage FROM task_attempts WHERE attempt_id=?`, attempt).Scan(&state, &stage) == nil &&
				state == "failed" && stage == "result_lost"
		})
		wait("old files-from list removed", func() bool {
			_, err := os.Stat(filesFrom[0])
			return os.IsNotExist(err)
		})
		wait("unrelated transfer with the reused job ID", func() bool { j, err := rc.JobStatus(ctx, job); return err == nil && j.Finished })
		j, err := rc.JobStatus(ctx, job)
		if err != nil || !j.Success || j.ExecuteID == identity.Generation || j.Group != "other-group" {
			t.Fatalf("unrelated job=%+v err=%v", j, err)
		}
		want := model.ShardStatusFailed
		if scenario == "rcd-replaced-retry" {
			want = model.ShardStatusPending
		}
		wait("replacement released the original assignment", func() bool {
			s, _ := pg.GetShard(shard.ID)
			w, _ := pg.GetWorker(id)
			return s.Status == want && s.AttemptID == attempt && !s.RCDAssignmentHeld && w.ActiveShards == 0
		})
		if scenario == "rcd-replaced-retry" {
			s, _ := pg.GetShard(shard.ID)
			w, _ := pg.GetWorker(id)
			if s.Status != model.ShardStatusPending || s.RCDAssignmentHeld || s.Retries != 1 || s.NextRetryAt == nil || w.ActiveShards != 0 {
				t.Fatalf("original execution was not released into backoff: shard=%+v capacity=%d", s, w.ActiveShards)
			}
			conn, err := pgx.Connect(ctx, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close(ctx)
			if _, err := conn.Exec(ctx, "UPDATE shards SET next_retry_at=NOW() WHERE id=$1", s.ID); err != nil {
				t.Fatal(err)
			}
			if err := sch.Dispatch(ctx, task, s); err != nil {
				t.Fatal(err)
			}
			wait("retry to complete on the replacement rcd", func() bool {
				s, _ = pg.GetShard(shard.ID)
				return s != nil && s.Status == model.ShardStatusSucceeded && s.AttemptID != attempt && s.AssignmentVersion == 2
			})
			if jobs, err := rc.JobsByGroup(ctx, attempt); err != nil || len(jobs) != 0 {
				t.Fatalf("original group restarted in replacement rcd: %v %v", jobs, err)
			}
			if copied, err := os.ReadFile(filepath.Join(dst, "object")); err != nil || !bytes.Equal(copied, data) {
				t.Fatalf("retry destination differs: %v", err)
			}
		}
		return
	}
	if scenario == "copy-running" {
		// Recreate the crash window after rcd accepted the start and before
		// SQLite recorded its job ID. The original daemon keeps transferring.
		journal, err := sql.Open("sqlite", "file:"+adb+"?mode=rw")
		if err != nil {
			t.Fatal(err)
		}
		defer journal.Close()
		for _, table := range []string{"execution_intents", "task_attempts"} {
			res, err := journal.ExecContext(ctx, "UPDATE "+table+" SET state='starting', rclone_job_id=NULL WHERE attempt_id=?", attempt)
			if err != nil {
				t.Fatal(err)
			}
			if n, err := res.RowsAffected(); err != nil || n != 1 {
				t.Fatalf("restore %s before checkpoint: rows=%d err=%v", table, n, err)
			}
		}
		original, ok := pg.GetWorker(id)
		if !ok || original.AgentEpoch == "" {
			t.Fatal("missing original Agent epoch")
		}
		// Hold ServerHello until the restarted Agent has rediscovered and
		// committed the original job ID. No timing assumption about startup.
		l := listen()
		address = l.Addr().String()
		start("second", adb)
		wait("job ID recovered before handshake", func() bool {
			var recovered int64
			return db.QueryRow("SELECT rclone_job_id FROM task_attempts WHERE attempt_id=? AND state='running'", attempt).Scan(&recovered) == nil && recovered == job
		})
		var payload []byte
		err = db.QueryRow("SELECT payload FROM event_outbox WHERE attempt_id=? AND agent_epoch<>? AND event_type='job_started' LIMIT 1", attempt, original.AgentEpoch).Scan(&payload)
		if err == nil {
			var event agentv1.Event
			if err := proto.Unmarshal(payload, &event); err != nil {
				t.Fatal(err)
			}
			t.Fatalf("queued job_started before handshake: connection=%q job=%d", event.GetJobEvent().GetConnectionId(), event.GetJobEvent().GetRcloneJobId())
		}
		if err != sql.ErrNoRows {
			t.Fatal(err)
		}
		serve(control, l)
		wait("reconnected Agent reported the original running attempt", func() bool {
			s, ok := pg.GetShard(shard.ID)
			return ok && s.AttemptID == attempt && s.Status == model.ShardStatusRunning && s.RCDAssignmentHeld
		})
	} else {
		start("second", adb)
	}
	wait("original attempt reached "+string(want), func() bool {
		s, ok := pg.GetShard(shard.ID)
		return ok && s.AttemptID == attempt && s.Status == want && s.AssignmentVersion == 1
	})
	wait("terminal report confirmed", func() bool {
		var n int
		return db.QueryRow("SELECT COUNT(*) FROM attempt_outcomes").Scan(&n) == nil && n == 0
	})
	matches, err := rc.JobsByGroup(ctx, attempt)
	if err != nil || len(matches) != 1 || matches[0].ID != job || matches[0].ExecuteID != identity.Generation || !matches[0].Finished || matches[0].Success != (want == model.ShardStatusSucceeded) {
		t.Fatalf("reconciled jobs=%+v err=%v", matches, err)
	}
	t.Logf("rcd_pid=%d execute_id=%s job=%d attempt=%s assignment=1 status=%s", identity.PID, identity.Generation, job, attempt, want)
	if scenario == "size-result" {
		outcome, err := pg.GetAgentCommandOutcome(ctx, command)
		var size struct{ Count, Bytes int64 }
		if err != nil || !outcome.Complete || json.Unmarshal(outcome.ResultData, &size) != nil || size.Count != 1 || size.Bytes != int64(len(data)) {
			t.Fatalf("size outcome=%+v err=%v", outcome, err)
		}
		return
	}
	if scenario == "partial-move" {
		w, _ := pg.GetWorker(id)
		moved, err := os.ReadFile(filepath.Join(dst, "small"))
		if err != nil || string(moved) != "moved" || w.ActiveShards != 0 {
			t.Fatalf("partial move content=%q capacity=%d err=%v", moved, w.ActiveShards, err)
		}
	}
	if scenario == "stop-offline-failover" {
		w, ok := pg.GetWorker(id)
		if !ok || w.ActiveShards != 0 {
			t.Fatalf("canceled assignment did not release capacity: worker=%+v", w)
		}
		if _, err := os.Stat(filepath.Join(dst, "object")); !os.IsNotExist(err) {
			t.Fatalf("unexpected finalized destination after cancellation: %v", err)
		}
		return
	}
	if scenario == "stop-offline" || scenario == "partial-move" || scenario == "move-start-crossed-restart" {
		return
	}
	if scenario == "move-finished-offline" {
		if _, err := os.Stat(filepath.Join(src, "object")); !os.IsNotExist(err) {
			t.Fatalf("move left source, stat err=%v", err)
		}
	}
	copied, err := os.ReadFile(filepath.Join(dst, "object"))
	if err != nil || !bytes.Equal(copied, data) {
		t.Fatal("copied content differs", err)
	}
	if scenario == "copy-running" {
		entries, err := os.ReadDir(dst)
		if err != nil || len(entries) != len(manifestPaths) {
			t.Fatalf("destination file count=%d, want %d: %v", len(entries), len(manifestPaths), err)
		}
		for _, name := range manifestPaths[1:] {
			data, err := os.ReadFile(filepath.Join(dst, name))
			if err != nil || string(data) != name {
				t.Fatalf("manifest entry %s content differs: %v", name, err)
			}
		}
	}
}
