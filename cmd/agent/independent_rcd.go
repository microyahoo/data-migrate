package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"go.uber.org/zap"

	"google.golang.org/grpc"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agent"
	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
	"github.com/microyahoo/dataflux/internal/agentconfig"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/agentstate"
	"github.com/microyahoo/dataflux/internal/logging"
)

func validateIndependentRCD(c *agentRunConfig) error {
	host, _, err := net.SplitHostPort(c.rcAddr)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		return fmt.Errorf("independent rcd requires a numeric loopback RC address")
	}
	if c.supervise || strings.TrimSpace(c.nodeUID) == "" || c.rcUser == "" || c.rcPass == "" {
		return errors.New("independent rcd requires supervise=false, a stable node_uid and RC credentials")
	}
	return nil
}

func lockStateDirectory(dir string, exclusive bool) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, "agent.lock"), os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	how := syscall.LOCK_SH
	if exclusive {
		how = syscall.LOCK_EX
	}
	if err = syscall.Flock(int(f.Fd()), how|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("lock Agent state directory %s: %w", dir, err)
	}
	return f, nil
}

func inspectIndependentRCD(ctx context.Context, c *rcloneclient.Client) (rcloneclient.DaemonIdentity, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	id, err := c.DaemonIdentity(ctx)
	if err != nil {
		return id, err
	}
	output, err := exec.CommandContext(ctx, "systemctl", "show", "--property=MainPID", "--value", "dataflux-rcd.service").Output()
	if err != nil {
		return id, fmt.Errorf("read dataflux-rcd.service MainPID: %w", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(output)))
	if err != nil || pid != id.PID {
		return id, fmt.Errorf("rcd PID %d does not match systemd MainPID %q", id.PID, strings.TrimSpace(string(output)))
	}
	return id, nil
}

// Read the verified daemon's effective capabilities. The Agent runs under a
// different UID and its own privileges say nothing about destination writes.
func canPreserveLocalOwnership(pid int) bool {
	status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(status), "\n") {
		if mask, ok := strings.CutPrefix(line, "CapEff:"); ok {
			bits, err := strconv.ParseUint(strings.TrimSpace(mask), 16, 64)
			// chown, access across owner changes, chmod/times and set-ID bits.
			const required = 1<<0 | 1<<1 | 1<<3 | 1<<4
			return err == nil && bits&required == required
		}
	}
	return false
}

func monitorIndependentRCD(ctx context.Context, logger *zap.Logger, c *rcloneclient.Client, expected rcloneclient.DaemonIdentity) <-chan error {
	done := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		const maxProbeFailures = 3
		var failures int
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				id, err := inspectIndependentRCD(ctx, c)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					failures++
					if failures == maxProbeFailures {
						done <- fmt.Errorf("independent rcd probe failed %d times in a row: %w", failures, err)
						return
					}
					logger.Warn("independent rcd identity probe failed", zap.Int("failures", failures), zap.Int("max_failures", maxProbeFailures), logging.Err(err))
					continue
				}
				failures = 0
				if id != expected {
					done <- errors.New("independent rcd identity changed")
					return
				}
			}
		}
	}()
	return done
}

func awaitIndependentRCD(ctx context.Context, logger *zap.Logger, c *rcloneclient.Client) (rcloneclient.DaemonIdentity, error) {
	delay := time.Second
	for {
		id, err := inspectIndependentRCD(ctx, c)
		if err == nil {
			return id, nil
		}
		logger.Warn("waiting for dataflux-rcd.service", logging.Err(err))
		select {
		case <-ctx.Done():
			return id, ctx.Err()
		case <-time.After(delay):
		}
		delay = min(2*delay, 30*time.Second)
	}
}

func checkIndependentServer(ctx context.Context, address string) error {
	ep, err := agent.ResolveServerEndpoint(address)
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient(ep.Target, grpc.WithTransportCredentials(ep.Credentials))
	if err != nil {
		return err
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	caps, err := agentv1.NewAgentControlServiceClient(conn).GetCapabilities(ctx, &agentv1.GetCapabilitiesRequest{})
	if err != nil {
		return err
	}
	if !slices.Contains(caps.Capabilities, agentcontract.IndependentRCDCapability) {
		return errors.New("primary Server does not support independent rcd assignments")
	}
	return nil
}

func loadIndependentInstallConfig(path string) (*agentconfig.Config, error) {
	if _, err := os.Stat(path); err != nil {
		return nil, fmt.Errorf("read installed Agent configuration: %w", err)
	}
	cfg, err := agentconfig.Load(path)
	if err != nil {
		return nil, err
	}
	if !cfg.Rclone.Independent {
		return nil, errors.New("expected an independently managed rcd")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := validateIndependentRCD(&agentRunConfig{supervise: cfg.Rclone.Supervise, nodeUID: cfg.Agent.NodeUID,
		rcAddr: cfg.Rclone.RCAddress, rcUser: cfg.Rclone.RCUser, rcPass: cfg.Rclone.RCPassword}); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// Called with the Agent stopped so no new RC requests can race with the
// installer stopping the recorded daemon.
func recordRcloneUpgrade(ctx context.Context, path string) error {
	cfg, err := loadIndependentInstallConfig(path)
	if err != nil {
		return err
	}
	database := cfg.StatePath()
	lock, err := lockStateDirectory(filepath.Dir(database), true)
	if err != nil {
		return err
	}
	defer lock.Close()
	rc := rcloneclient.New("http://"+cfg.Rclone.RCAddress, cfg.Rclone.RCUser, cfg.Rclone.RCPassword)
	id, err := inspectIndependentRCD(ctx, rc)
	if err != nil {
		return err
	}
	if err := agentstate.CheckUpgradeSchema(ctx, database); err != nil {
		return err
	}
	state, err := agentstate.Open(database)
	if err != nil {
		return err
	}
	defer state.Close()
	return state.RecordRcloneUpgrade(ctx, id.Generation)
}

func independentAdminURL(address string) (string, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return "", fmt.Errorf("parse Agent admin address: %w", err)
	}
	switch host {
	case "", "0.0.0.0":
		host = "127.0.0.1"
	case "::":
		host = "::1"
	}
	return "http://" + net.JoinHostPort(host, port), nil
}

func writeIndependentInstallInfo(w io.Writer, path string, includeLogs bool) error {
	cfg, err := loadIndependentInstallConfig(path)
	if err != nil {
		return err
	}
	admin, err := independentAdminURL(cfg.Agent.AdminAddress)
	if err != nil {
		return err
	}
	fields := []string{cfg.StatePath(), cfg.Agent.WorkerDir, admin, cfg.Agent.ServerAddress}
	if includeLogs {
		fields = append(fields, cfg.Agent.AttemptLogDir)
	}
	for _, value := range fields {
		if _, err := fmt.Fprintf(w, "%s\x00", value); err != nil {
			return err
		}
	}
	return nil
}

func checkIndependentUpgrade(ctx context.Context, path string) (string, error) {
	cfg, err := loadIndependentInstallConfig(path)
	if err != nil {
		return "", err
	}
	if err := agentstate.CheckUpgradeSchema(ctx, cfg.StatePath()); err != nil {
		return "", err
	}
	rc := rcloneclient.New("http://"+cfg.Rclone.RCAddress, cfg.Rclone.RCUser, cfg.Rclone.RCPassword)
	if _, err := inspectIndependentRCD(ctx, rc); err != nil {
		return "", fmt.Errorf("verify running rcd: %w", err)
	}
	admin, err := independentAdminURL(cfg.Agent.AdminAddress)
	if err != nil {
		return "", err
	}
	if err := checkIndependentServer(ctx, cfg.Agent.ServerAddress); err != nil {
		return "", err
	}
	return admin, nil
}
