//go:build linux || darwin

package dmctl

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestUnsafeConfigRejected(t *testing.T) {
	for _, target := range []string{"config.yaml", "config.yaml.tmp", "config.lock"} {
		t.Run(target, func(t *testing.T) {
			store := testStore(t)
			ctx := context.Background()
			if err := os.Mkdir(store.dir, 0700); err != nil {
				t.Fatal(err)
			}
			outside := filepath.Join(t.TempDir(), "outside")
			if err := os.WriteFile(outside, []byte("unchanged"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(outside, filepath.Join(store.dir, target)); err != nil {
				t.Fatal(err)
			}
			if _, err := store.access(ctx, nil); err == nil {
				t.Fatal("symlink accepted")
			}
			data, err := os.ReadFile(outside)
			if err != nil || string(data) != "unchanged" {
				t.Fatal("followed symlink")
			}
		})
	}
	store := testStore(t)
	ctx := context.Background()
	if _, err := store.access(ctx, func(*config) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(store.dir, "config.yaml"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := store.access(ctx, nil); err == nil {
		t.Fatal("permissive config accepted")
	}
}

func TestCLIHealthcheckRejectsUnsafeConfig(testContext *testing.T) {
	for _, scenario := range []string{"directory permissions", "file permissions", "symlink"} {
		testContext.Run(scenario, func(testContext *testing.T) {
			store := testStore(testContext)
			if _, err := store.access(context.Background(), func(*config) error { return nil }); err != nil {
				testContext.Fatal(err)
			}
			file := filepath.Join(store.dir, "config.yaml")
			switch scenario {
			case "directory permissions":
				if err := os.Chmod(store.dir, 0755); err != nil {
					testContext.Fatal(err)
				}
			case "file permissions":
				if err := os.Chmod(file, 0644); err != nil {
					testContext.Fatal(err)
				}
			case "symlink":
				outside := filepath.Join(testContext.TempDir(), "outside.yaml")
				if err := os.Rename(file, outside); err != nil {
					testContext.Fatal(err)
				}
				if err := os.Symlink(outside, file); err != nil {
					testContext.Fatal(err)
				}
			}
			if err := store.checkHealth(); err == nil || err.Error() != "unsafe_config_permissions" {
				testContext.Fatalf("unsafe config accepted: %v", err)
			}
		})
	}
}

func TestConcurrentConfigUpdates(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	done := make(chan error, 2)
	for _, name := range []string{"local", "prod"} {
		go func() {
			_, err := store.access(ctx, func(cfg *config) error { cfg.Environment = name; return nil })
			done <- err
		}()
	}
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := store.access(ctx, nil)
	if err != nil || environmentServer(cfg.Environment) == "" || cfg.Revision != 2 {
		t.Fatalf("lost concurrent update: %v", err)
	}
}

func TestConfigLockAcrossProcesses(t *testing.T) {
	if len(os.Args) >= 3 && os.Args[len(os.Args)-2] == "--dmctl-lock-probe" {
		store := configStore{dir: os.Args[len(os.Args)-1]}
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, err := store.access(ctx, func(*config) error { return nil })
		if err == nil || err.Error() != "config_lock_timeout" {
			t.Fatalf("child process bypassed lock: %v", err)
		}
		return
	}
	store := testStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := store.access(ctx, func(*config) error {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestConfigLockAcrossProcesses$", "--", "--dmctl-lock-probe", store.dir)
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("lock probe: %v: %s", err, output)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := store.access(ctx, nil)
	if err != nil || cfg.Revision != 1 {
		t.Fatalf("unexpected revision after lock release: %d, %v", cfg.Revision, err)
	}
}
