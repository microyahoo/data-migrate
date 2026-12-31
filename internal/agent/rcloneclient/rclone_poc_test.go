package rcloneclient

import (
	"bytes"
	"context"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

const rcloneBaselineVersion = "rclone v1.74.4"

func TestSharedRCDJobGroupPoC(t *testing.T) {
	if os.Getenv("DATAFLUX_RCLONE_POC") != "1" {
		t.Skip("set DATAFLUX_RCLONE_POC=1 to run the real-rclone PoC")
	}
	rclone, err := exec.LookPath("rclone")
	if err != nil {
		t.Fatal("rclone is required for the shared rcd PoC")
	}
	version, err := exec.Command(rclone, "version").Output()
	if err != nil {
		t.Fatalf("rclone version: %v", err)
	}
	if first := strings.SplitN(string(version), "\n", 2)[0]; first != rcloneBaselineVersion {
		t.Fatalf("rclone baseline mismatch: got %q, want %q", first, rcloneBaselineVersion)
	}

	addr := freeTCPAddr(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var rcloneLog bytes.Buffer
	cmd := exec.CommandContext(ctx, rclone, "rcd",
		"--rc-addr="+addr,
		"--rc-no-auth",
		"--rc-job-expire-duration=1h",
		"--log-level=INFO",
	)
	cmd.Stdout = &rcloneLog
	cmd.Stderr = &rcloneLog
	if err := cmd.Start(); err != nil {
		t.Fatalf("start rclone rcd: %v", err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	})

	client := New("http://"+addr, "", "")
	waitForRclone(t, ctx, client, &rcloneLog)

	root := t.TempDir()
	src := root + "/src"
	dst := root + "/dst"
	if err := os.MkdirAll(src, 0o700); err != nil {
		t.Fatalf("create source: %v", err)
	}
	if err := os.MkdirAll(dst, 0o700); err != nil {
		t.Fatalf("create destination: %v", err)
	}
	if err := os.WriteFile(src+"/payload", bytes.Repeat([]byte("dataflux"), 1024), 0o600); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	rejections := []struct{ name, file, message string }{
		{"missing", root + "/missing.txt", "no such file or directory"},
	}
	if os.Geteuid() != 0 {
		unreadable := root + "/unreadable.txt"
		if err := os.WriteFile(unreadable, []byte("payload\n"), 0); err != nil {
			t.Fatal(err)
		}
		rejections = append(rejections, struct{ name, file, message string }{"unreadable", unreadable, "permission denied"})
	}
	for _, op := range []struct {
		name  string
		start func(context.Context, string, string, string, string, JobConfig) (int64, error)
	}{{"copy", client.AsyncCopy}, {"move", client.AsyncMove}} {
		for _, rejection := range rejections {
			t.Run(op.name+"-"+rejection.name+"-files-from", func(t *testing.T) {
				group := t.Name()
				_, err := op.start(ctx, src, dst, "", group, JobConfig{FilesFromRaw: rejection.file})
				if !StartNotSubmitted(err) || !strings.Contains(err.Error(), rejection.message) {
					t.Fatalf("files-from error did not prove pre-job rejection: %v", err)
				}
				if jobs, err := client.JobsByGroup(ctx, group); err != nil || len(jobs) != 0 {
					t.Fatalf("rejected start created a job: %v, error: %v", jobs, err)
				}
			})
		}
	}

	const attemptID = "attempt-poc-001"
	jobID, err := client.AsyncCopy(ctx, src, dst, "", attemptID, JobConfig{})
	if err != nil {
		t.Fatalf("start async copy: %v", err)
	}
	discovered, err := client.UniqueJobByGroup(ctx, attemptID)
	if err != nil {
		t.Fatalf("discover job by attempt group: %v", err)
	}
	if discovered.ID != jobID {
		t.Fatalf("discovered job %d, want %d", discovered.ID, jobID)
	}
	if discovered.Group != attemptID {
		t.Fatalf("discovered group %q, want %q", discovered.Group, attemptID)
	}
}

func freeTCPAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve local address: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("release local address: %v", err)
	}
	return addr
}

func waitForRclone(t *testing.T, ctx context.Context, client *Client, log *bytes.Buffer) {
	t.Helper()
	deadline := time.NewTicker(50 * time.Millisecond)
	defer deadline.Stop()
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		err := client.Ping(pingCtx)
		cancel()
		if err == nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("rclone rcd did not become ready: %v\n%s", ctx.Err(), log.String())
		case <-deadline.C:
		}
	}
}

func TestRclonePoCBaselineIsExplicit(t *testing.T) {
	if !strings.HasPrefix(rcloneBaselineVersion, "rclone v") {
		t.Fatalf("invalid rclone baseline %q", rcloneBaselineVersion)
	}
}

func TestS3AndSFTPRemoteProvisioningPoC(t *testing.T) {
	if os.Getenv("DATAFLUX_RCLONE_POC") != "1" {
		t.Skip("set DATAFLUX_RCLONE_POC=1 to run the real-rclone PoC")
	}
	rclone, err := exec.LookPath("rclone")
	if err != nil {
		t.Fatal("rclone is required for the remote provisioning PoC")
	}
	version, err := exec.Command(rclone, "version").Output()
	if err != nil || strings.SplitN(string(version), "\n", 2)[0] != rcloneBaselineVersion {
		t.Fatalf("remote provisioning requires %s: version=%q err=%v", rcloneBaselineVersion, version, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	addr := freeTCPAddr(t)
	configPath := t.TempDir() + "/rclone.conf"
	var rcloneLog bytes.Buffer
	cmd := exec.CommandContext(ctx, rclone, "rcd", "--rc-addr="+addr, "--rc-no-auth", "--config="+configPath)
	cmd.Stdout = &rcloneLog
	cmd.Stderr = &rcloneLog
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	})
	client := New("http://"+addr, "", "")
	waitForRclone(t, ctx, client, &rcloneLog)

	if err := client.ConfigCreate(ctx, "test-s3", "s3", map[string]string{
		"provider": "Other", "access_key_id": "test-key", "secret_access_key": "test-secret",
		"endpoint": "http://127.0.0.1:19000", "env_auth": "false",
	}); err != nil {
		t.Fatalf("create S3 remote: %v\n%s", err, rcloneLog.String())
	}
	if err := client.ConfigCreate(ctx, "test-sftp", "sftp", map[string]string{
		"host": "127.0.0.1", "user": "dataflux", "pass": "test-password", "port": "22",
	}); err != nil {
		t.Fatalf("create SFTP remote: %v\n%s", err, rcloneLog.String())
	}
	// Reapplying the same authoritative snapshot must be idempotent.
	if err := client.ConfigCreate(ctx, "test-sftp", "sftp", map[string]string{
		"host": "127.0.0.1", "user": "dataflux", "pass": "test-password", "port": "22",
	}); err != nil {
		t.Fatalf("reapply SFTP remote: %v", err)
	}
	remotes, err := client.ConfigListRemotes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(remotes, ",") != "test-s3,test-sftp" {
		t.Fatalf("provisioned remotes=%v", remotes)
	}
}
