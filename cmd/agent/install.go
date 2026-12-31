package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/agentconfig"
	"github.com/spf13/cobra"
)

func addInstallCommands(root *cobra.Command) {
	var includeLogs bool
	info := &cobra.Command{Use: "independent-install-info CONFIG", Hidden: true, Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return writeIndependentInstallInfo(cmd.OutOrStdout(), args[0], includeLogs)
		}}
	info.Flags().BoolVar(&includeLogs, "include-attempt-logs", false, "Include the configured attempt log directory")
	root.AddCommand(info,
		idleAgentCommand(),
		&cobra.Command{Use: "rcd-log-stats-env CONFIG", Hidden: true, Args: cobra.ExactArgs(1),
			RunE: func(cmd *cobra.Command, args []string) error {
				cfg, err := agentconfig.Load(args[0])
				if err != nil {
					return err
				}
				return writeRCDLogStatsEnv(cmd.OutOrStdout(), cfg.Rclone)
			}},
	)
}

func writeRCDLogStatsEnv(w io.Writer, cfg agentconfig.RcloneConfig) error {
	if cfg.LogLevel == "" {
		cfg.LogLevel = "INFO"
	}
	settings := [][2]string{
		{"RCLONE_LOG_LEVEL", cfg.LogLevel},
		{"RCLONE_LOG_FILE_MAX_AGE", cfg.LogMaxAge},
		{"RCLONE_LOG_FILE_MAX_SIZE", cfg.LogMaxSize},
		{"RCLONE_LOG_FILE_COMPRESS", strconv.FormatBool(cfg.LogCompress)},
	}
	if cfg.LogMaxBackups > 0 {
		settings = append(settings, [2]string{"RCLONE_LOG_FILE_MAX_BACKUPS", strconv.Itoa(cfg.LogMaxBackups)})
	}
	if cfg.MaxStatsGroups > 0 {
		settings = append(settings, [2]string{"RCLONE_MAX_STATS_GROUPS", strconv.Itoa(cfg.MaxStatsGroups)})
	}
	escape := strings.NewReplacer(`\`, `\\`, `"`, `\"`)
	for _, setting := range settings {
		key, value := setting[0], setting[1]
		if value == "" {
			continue
		}
		if strings.ContainsAny(value, "\r\n\x00") {
			return fmt.Errorf("%s must be a single-line value", key)
		}
		if _, err := fmt.Fprintf(w, "%s=\"%s\"\n", key, escape.Replace(value)); err != nil {
			return err
		}
	}
	return nil
}

func idleAgentCommand() *cobra.Command {
	var waitValue string
	cmd := &cobra.Command{Use: "check-independent-uninstall DB", Hidden: true, Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			wait, err := time.ParseDuration(waitValue)
			if err != nil || wait < 0 {
				return fmt.Errorf("invalid DATAFLUX_AGENT_DRAIN_TIMEOUT (--wait) %q: use a non-negative duration such as 30m or 1h", waitValue)
			}
			if wait == 0 {
				return checkIdleAgent(cmd.Context(), args[0])
			}
			return waitForIdleAgent(cmd.Context(), cmd.ErrOrStderr(), args[0], wait)
		}}
	cmd.Flags().StringVar(&waitValue, "wait", "0", "maximum time to wait for the Agent to become idle")
	return cmd
}

var errAgentBusy = errors.New("Agent is still draining")

func waitForIdleAgent(ctx context.Context, w io.Writer, path string, maxWait time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, maxWait)
	defer cancel()
	err := checkIdleAgent(ctx, path)
	if !errors.Is(err, errAgentBusy) {
		return err
	}
	fmt.Fprintf(w, "Waiting up to %s for local Agent work to finish (%v)\n", maxWait, err)
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for Agent to drain: %w (%v)", ctx.Err(), err)
		case <-ticker.C:
			err = checkIdleAgent(ctx, path)
			if !errors.Is(err, errAgentBusy) {
				return err
			}
		}
	}
}

func checkIdleAgent(ctx context.Context, path string) error {
	if !filepath.IsAbs(path) {
		return fmt.Errorf("expected an absolute SQLite path")
	}
	// The live Agent can have committed frames in its WAL. Read the live DB
	// in read-only mode, with SQLite's normal locking and WAL processing.
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro&_pragma=busy_timeout(5000)"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return err
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var active bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM task_attempts WHERE state NOT IN ('succeeded', 'failed', 'canceled', 'interrupted')
		UNION ALL
		SELECT 1 FROM command_receipts c WHERE status = 'executing'
		AND NOT EXISTS (SELECT 1 FROM task_attempts a WHERE a.command_id = c.command_id)
	)`).Scan(&active); err != nil {
		return fmt.Errorf("read Agent SQLite: %w", err)
	}
	if active {
		return fmt.Errorf("%w: an active attempt or command remains", errAgentBusy)
	}
	var pending bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS (
			SELECT 1 FROM copy_steps WHERE finished=0
			UNION ALL SELECT 1 FROM event_outbox
			UNION ALL SELECT 1 FROM result_outbox
			UNION ALL SELECT 1 FROM attempt_outcomes
		)`).Scan(&pending); err != nil {
		return fmt.Errorf("read pending Agent work: %w", err)
	}
	if pending {
		return fmt.Errorf("%w: unfinished copy steps or pending reports remain", errAgentBusy)
	}
	return nil
}
