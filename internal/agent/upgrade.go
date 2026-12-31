package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/microyahoo/dataflux/internal/agentcontract"
)

const upgradeHelper = "/usr/local/sbin/dataflux-agent-upgrade"
const installRecord = "/etc/dataflux/independent-install"

// AgentUpgrade hands a pinned, locally observed release to the installed helper.
// Only the host configuration supplies the artifact origin and executable.
type AgentUpgrade struct {
	releases              *ReleaseMonitor
	base, helper, results string
}

func NewAgentUpgrade(releases *ReleaseMonitor, base string, secureControl bool) (*AgentUpgrade, error) {
	switch {
	case releases == nil:
		return nil, errors.New("release monitoring is disabled")
	case !secureControl:
		return nil, errors.New("Agent control connection requires HTTPS")
	case os.Geteuid() != 0:
		return nil, errors.New("Agent service is not running as root")
	case !strings.HasPrefix(base, "https://"):
		return nil, errors.New("artifact source requires HTTPS")
	}
	phase, err := os.ReadFile(filepath.Join(installRecord, "phase"))
	if err != nil {
		return nil, err
	}
	// First boot participates in the readiness check that commits the ready
	// marker. The helper checks that marker again before starting any request.
	switch phase := strings.TrimSpace(string(phase)); phase {
	case "ready", "provisioned", "reinstall-provisioned":
	default:
		return nil, fmt.Errorf("independent installation is in phase %q", phase)
	}
	info, err := os.Stat(upgradeHelper)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0100 == 0 {
		return nil, fmt.Errorf("upgrade helper is not executable: %s", upgradeHelper)
	}
	if _, err := exec.LookPath("systemd-run"); err != nil {
		return nil, err
	}
	return &AgentUpgrade{releases: releases, base: base, helper: upgradeHelper, results: filepath.Join(installRecord, "upgrade-results")}, nil
}

func (u *AgentUpgrade) recorded(id string) bool {
	if u == nil || !validUpgradeID(id) {
		return false
	}
	_, err := os.Stat(filepath.Join(u.results, id))
	return err == nil
}

func validUpgradeID(id string) bool {
	v, err := uuid.Parse(id)
	return err == nil && v.String() == id
}

type upgradeResultError struct{ status, detail string }

func (e *upgradeResultError) Error() string { return e.detail }

// Probe at most once per durable command delivery. The Server backs off
// redelivery while the detached unit owns the installation, even after expiry.
var errUpgradePending = errors.New("Agent upgrade result pending")

func (u *AgentUpgrade) helperCommand(ctx context.Context, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, u.helper, args...)
	// A helper waiting on flock/systemctl can have children holding its pipes
	// and locks. The detached systemd service is outside this process group.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = time.Second
	return cmd
}

func (u *AgentUpgrade) run(ctx context.Context, id, target string, includeRclone bool, allowStart bool) error {
	if u == nil || !validUpgradeID(id) || agentcontract.ReleaseTag(target) == "" {
		return errors.New("invalid or unsupported Agent upgrade")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if !u.recorded(id) {
		if !allowStart || target != u.releases.Version() {
			return errors.New("requested release is no longer advertised by this Agent")
		}
		args := []string{"start", id, target}
		if includeRclone {
			args = append(args, "rclone")
		}
		cmd := u.helperCommand(ctx, args...)
		cmd.Env = append(os.Environ(), "DATAFLUX_AGENT_ARTIFACT_BASE_URL="+u.base)
		if err := cmd.Run(); err != nil && !u.recorded(id) {
			if ctx.Err() != nil {
				return errUpgradePending
			}
			return fmt.Errorf("launch Agent upgrade %s: %w", id, err)
		}
	}
	output, err := u.helperCommand(ctx, "status", id).Output()
	if err != nil {
		return fmt.Errorf("%w: read helper receipt: %v", errUpgradePending, err)
	}
	var result struct {
		IncludeRclone bool   `json:"include_rclone"`
		RequestID     string `json:"request_id"`
		Version       string `json:"target_version"`
		Status        string `json:"status"`
	}
	if json.Unmarshal(output, &result) != nil || result.RequestID != id || result.Version != target || result.IncludeRclone != includeRclone {
		return errors.New("Agent upgrade receipt does not match request")
	}
	switch result.Status {
	case "succeeded":
		return nil
	case "running":
		return errUpgradePending
	case "rolled_back", "failed", "interrupted":
		return &upgradeResultError{result.Status, fmt.Sprintf("Agent upgrade %s: %s (journalctl -u dataflux-agent-upgrade-%s)", target, result.Status, id)}
	default:
		return fmt.Errorf("unrecognized Agent upgrade status %q", result.Status)
	}
}
