package agent

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
	"github.com/microyahoo/dataflux/internal/logging"
)

type SupervisorConfig struct {
	Binary              string
	RCAddr              string
	RCUser              string
	RCPass              string
	ConfigFile          string
	LogFile             string
	LogLevel            string
	LogMaxAge           string
	LogMaxBackups       int
	LogMaxSize          string
	LogCompress         bool
	MaxStatsGroups      int
	RCJobExpireDuration string
	// Logger is the injected process logger (etcd-style). A missing logger panics
	// once logging.Setup has run; before Setup it falls back to Nop. cmd/agent
	// always passes logging.L().
	Logger *zap.Logger
}

// Supervisor owns one shared rclone rcd process generation.
type Supervisor struct {
	InstanceID string
	lg         *zap.Logger
	cmd        *exec.Cmd
	done       chan error
	stopOnce   sync.Once
}

func StartSupervisor(ctx context.Context, cfg SupervisorConfig) (*Supervisor, error) {
	if cfg.Binary == "" {
		cfg.Binary = "rclone"
	}
	if cfg.RCAddr == "" {
		cfg.RCAddr = "127.0.0.1:5572"
	}
	if cfg.LogLevel == "" {
		cfg.LogLevel = "INFO"
	}
	args := []string{"rcd", "--rc-addr=" + cfg.RCAddr, "--log-level=" + cfg.LogLevel}
	if cfg.ConfigFile != "" {
		args = append(args, "--config="+cfg.ConfigFile)
	}
	if cfg.RCUser != "" {
		args = append(args, "--rc-user="+cfg.RCUser, "--rc-pass="+cfg.RCPass, "--rc-no-auth=false")
	} else {
		args = append(args, "--rc-no-auth")
	}
	if cfg.LogFile != "" {
		args = append(args, "--log-file="+cfg.LogFile)
	}
	if cfg.LogMaxAge != "" {
		args = append(args, "--log-file-max-age="+cfg.LogMaxAge)
	}
	if cfg.LogMaxBackups > 0 {
		args = append(args, fmt.Sprintf("--log-file-max-backups=%d", cfg.LogMaxBackups))
	}
	if cfg.LogMaxSize != "" {
		args = append(args, "--log-file-max-size="+cfg.LogMaxSize)
	}
	if cfg.LogCompress {
		args = append(args, "--log-file-compress")
	}
	if cfg.MaxStatsGroups > 0 {
		args = append(args, fmt.Sprintf("--max-stats-groups=%d", cfg.MaxStatsGroups))
	}
	if cfg.RCJobExpireDuration != "" {
		args = append(args, "--rc-job-expire-duration="+cfg.RCJobExpireDuration)
	}
	instanceID := uuid.NewString()
	supervisor := &Supervisor{lg: logging.ResolveLogger("agent supervisor", cfg.Logger), InstanceID: instanceID}
	supervisor.logCtx(ctx).Info("rclone supervisor starting",
		zap.String("instance", instanceID),
		zap.String("binary", cfg.Binary),
		zap.String("rc_addr", cfg.RCAddr),
		zap.String("config_file", cfg.ConfigFile),
		zap.String("log_file", cfg.LogFile),
		zap.String("log_max_age", cfg.LogMaxAge),
		zap.Int("log_max_backups", cfg.LogMaxBackups),
		zap.String("log_max_size", cfg.LogMaxSize),
		zap.Bool("log_compress", cfg.LogCompress),
		zap.Int("max_stats_groups", cfg.MaxStatsGroups),
		zap.String("rc_job_expire_duration", cfg.RCJobExpireDuration),
		zap.Bool("auth", cfg.RCUser != ""))
	cmd := exec.Command(cfg.Binary, args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		supervisor.logCtx(ctx).Error("rclone supervisor start failed",
			zap.String("instance", instanceID),
			logging.Err(err))
		return nil, fmt.Errorf("start rclone rcd: %w", err)
	}
	supervisor.cmd = cmd
	supervisor.done = make(chan error, 1)
	supervisor.logCtx(ctx).Info("rclone supervisor process started",
		zap.String("instance", instanceID),
		zap.Int("pid", cmd.Process.Pid))
	go func() {
		err := cmd.Wait()
		if err != nil {
			supervisor.logCtx(ctx).Error("rclone supervisor process exited",
				zap.String("instance", instanceID),
				zap.Int("pid", cmd.Process.Pid),
				logging.Err(err))
		} else {
			supervisor.logCtx(ctx).Info("rclone supervisor process exited",
				zap.String("instance", instanceID),
				zap.Int("pid", cmd.Process.Pid))
		}
		supervisor.done <- err
	}()
	go func() {
		<-ctx.Done()
		supervisor.Stop()
	}()
	return supervisor, nil
}

func (s *Supervisor) WaitReady(ctx context.Context, client *rcloneclient.Client) error {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		pingCtx, cancel := context.WithTimeout(ctx, time.Second)
		err := client.Ping(pingCtx)
		cancel()
		if err == nil {
			s.logCtx(ctx).Info("rclone supervisor ready",
				zap.String("instance", s.InstanceID))
			return nil
		}
		select {
		case processErr := <-s.done:
			return fmt.Errorf("rclone rcd exited before readiness: %w", processErr)
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (s *Supervisor) Stop() {
	s.stopOnce.Do(func() {
		if s.cmd != nil && s.cmd.Process != nil {
			s.log().Info("rclone supervisor stopping",
				zap.String("instance", s.InstanceID),
				zap.Int("pid", s.cmd.Process.Pid),
				zap.String("signal", "SIGTERM"))
			if err := s.cmd.Process.Signal(syscall.SIGTERM); err != nil {
				s.log().Error("rclone supervisor stop signal failed",
					zap.String("instance", s.InstanceID),
					zap.Int("pid", s.cmd.Process.Pid),
					logging.Err(err))
			}
		}
	})
}

func (s *Supervisor) Done() <-chan error { return s.done }

// log returns the injected logger, falling back to a no-op logger so a
// Supervisor built without a Config.Logger never panics.
func (s *Supervisor) log() *zap.Logger {
	if s.lg == nil {
		return zap.NewNop()
	}
	return s.lg
}

// logCtx returns the injected logger with ctx's request fields attached. A
// logger carried in ctx (logging.WithLogger) still takes precedence.
func (s *Supervisor) logCtx(ctx context.Context) *zap.Logger {
	return logging.FromContextOf(ctx, s.log())
}

func (s *Supervisor) PID() int {
	if s == nil || s.cmd == nil || s.cmd.Process == nil {
		return 0
	}
	return s.cmd.Process.Pid
}
