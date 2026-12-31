package rcloneclient

import (
	"bytes"
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestRcloneJobBandwidthIsolation(t *testing.T) {
	binary := os.Getenv("DATAFLUX_TEST_RCLONE")
	if binary == "" {
		t.Skip("DATAFLUX_TEST_RCLONE is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	root := t.TempDir()
	logFile, err := os.Create(filepath.Join(root, "rclone.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	command := exec.CommandContext(ctx, binary, "rcd", "--rc-addr", address, "--rc-no-auth", "--config", filepath.Join(root, "rclone.conf"), "--rc-job-expire-duration", "5m")
	command.Stdout, command.Stderr = logFile, logFile
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cancel()
		command.Wait()
	}()
	client := New("http://"+address, "", "")
	ready := false
	for attempt := 0; attempt < 100; attempt++ {
		if err := client.call(ctx, "rc/noop", map[string]any{}, nil); err == nil {
			ready = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !ready {
		logs, _ := os.ReadFile(logFile.Name())
		t.Fatalf("rclone did not start: %s", logs)
	}
	for _, name := range []string{"limited-source", "limited-destination", "unlimited-source", "unlimited-destination"} {
		if err := os.Mkdir(filepath.Join(root, name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	payload := bytes.Repeat([]byte("bandwidth-isolation"), (8<<20)/19+1)[:8<<20]
	for _, name := range []string{"first.bin", "second.bin"} {
		if err := os.WriteFile(filepath.Join(root, "limited-source", name), payload, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "unlimited-source", "fast.bin"), payload, 0600); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	limited, err := client.AsyncCopy(ctx, filepath.Join(root, "limited-source"), filepath.Join(root, "limited-destination"), "", "limited", JobConfig{BWLimit: "1M", Transfers: 2, MultiThreadCutoff: "1M", MultiThreadStreams: 4})
	if err != nil {
		t.Fatal(err)
	}
	unlimited, err := client.AsyncCopy(ctx, filepath.Join(root, "unlimited-source"), filepath.Join(root, "unlimited-destination"), "", "unlimited", JobConfig{Transfers: 2})
	if err != nil {
		t.Fatal(err)
	}
	for {
		status, err := client.JobStatus(ctx, unlimited)
		if err != nil {
			t.Fatal(err)
		}
		if status.Finished {
			if !status.Success {
				t.Fatalf("unlimited job failed: %+v", status)
			}
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(50 * time.Millisecond)
	}
	unlimitedElapsed := time.Since(started)
	limitedStatus, err := client.JobStatus(ctx, limited)
	if err != nil || limitedStatus.Finished {
		t.Fatalf("limited job must still be running when unlimited finishes: %+v err=%v", limitedStatus, err)
	}
	for !limitedStatus.Finished {
		time.Sleep(100 * time.Millisecond)
		limitedStatus, err = client.JobStatus(ctx, limited)
		if err != nil {
			t.Fatal(err)
		}
	}
	elapsed := time.Since(started)
	if !limitedStatus.Success || elapsed < 12*time.Second {
		t.Fatalf("16MiB job did not honor its 1MiB/s cap: elapsed=%s status=%+v", elapsed, limitedStatus)
	}
	for _, name := range []string{"first.bin", "second.bin"} {
		actual, err := os.ReadFile(filepath.Join(root, "limited-destination", name))
		if err != nil || !bytes.Equal(actual, payload) {
			t.Fatalf("copied file %s mismatch: %v", name, err)
		}
	}
	var global struct {
		BytesPerSecond int64 `json:"bytesPerSecond"`
	}
	if err := client.call(ctx, "core/bwlimit", map[string]any{}, &global); err != nil || global.BytesPerSecond > 0 {
		t.Fatalf("job changed global bandwidth: %+v err=%v", global, err)
	}
	t.Logf("limited 16MiB=%s, concurrent unlimited 8MiB=%s, global bandwidth remains unlimited", elapsed, unlimitedElapsed)
}
