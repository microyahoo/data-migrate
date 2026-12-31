// Command migrate applies the embedded, versioned PostgreSQL schema.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/spf13/cobra"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/microyahoo/dataflux/internal/logging"
	dbmigrations "github.com/microyahoo/dataflux/migrations"
)

func main() {
	var dsn string

	// Configure logging first so every later line (including cobra's own error
	// output path below) is structured. An invalid setting falls back to the
	// default and is reported, but does not stop a migration.
	if err := logging.Setup(logging.Config{
		Format:  logging.ParseFormat(os.Getenv("DATAFLUX_LOG_FORMAT"), logging.FormatJSON),
		Level:   logging.ParseLevel(os.Getenv("DATAFLUX_LOG_LEVEL"), zapcore.InfoLevel),
		Service: "migrate",
		Version: fmt.Sprintf("%d", dbmigrations.LatestVersion),
	}); err != nil {
		fmt.Fprintln(os.Stderr, "configure logging:", err)
	}
	defer logging.Sync()
	logger := logging.L()

	rootCmd := &cobra.Command{
		Use:           "dataflux-db",
		Short:         "Apply PostgreSQL schema migrations",
		Long:          "Apply the embedded, versioned PostgreSQL schema to the database",
		SilenceUsage:  true,
		SilenceErrors: true,
	}

	upCmd := &cobra.Command{
		Use:   "up",
		Short: "Migrate up to the latest version",
		RunE: func(cmd *cobra.Command, args []string) error {
			if dsn == "" {
				dsn = os.Getenv("DATAFLUX_PG_DSN")
			}
			if dsn == "" {
				return fmt.Errorf("PostgreSQL DSN is required via --pg-dsn or DATAFLUX_PG_DSN")
			}

			ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
			defer stop()
			if err := dbmigrations.Up(ctx, dsn); err != nil {
				return fmt.Errorf("migrate PostgreSQL: %w", err)
			}
			logger.Info("PostgreSQL schema version", zap.Uint("version", dbmigrations.LatestVersion))
			return nil
		},
	}

	downCmd := &cobra.Command{
		Use:   "down VERSION",
		Short: "Migrate down to a specific version",
		Long:  "Migrate down to a specific version. Crossing below schema 62 removes batch upgrade history and progress. Finish or withdraw waiting targets first. Submitted Agent upgrade commands remain in the command history.",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if dsn == "" {
				dsn = os.Getenv("DATAFLUX_PG_DSN")
			}
			if dsn == "" {
				return fmt.Errorf("PostgreSQL DSN is required via --pg-dsn or DATAFLUX_PG_DSN")
			}

			targetVersion, err := strconv.ParseUint(args[0], 10, 32)
			if err != nil {
				return fmt.Errorf("invalid version: %w", err)
			}

			ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
			defer stop()
			if targetVersion < 62 {
				logger.Info("downgrading below schema 62 drops batch upgrade history and progress while retaining submitted Agent upgrade commands")
			}
			if err := dbmigrations.Down(ctx, dsn, uint(targetVersion)); err != nil {
				return fmt.Errorf("migrate PostgreSQL: %w", err)
			}
			logger.Info("PostgreSQL schema version", zap.Uint64("version", targetVersion))
			return nil
		},
	}

	rootCmd.PersistentFlags().StringVar(&dsn, "pg-dsn", "", "PostgreSQL DSN (defaults to DATAFLUX_PG_DSN)")
	rootCmd.AddCommand(upCmd, downCmd,
		lostCommand("resolve-lost-manifest-cancel", "Close a manifest cancellation bound to a permanently lost Agent ledger",
			"Verify the original manifest writes have stopped and cannot restart. Closing the cancellation does not change task state.", dbmigrations.ResolveLostManifestCancellation, logger),
		lostCommand("resolve-lost-worker-upgrade", "Close a 工作节点升级 bound to a permanently lost Agent ledger",
			"Verify the original installation and upgrade helper have stopped and cannot restart. Closing the request does not establish whether the upgrade succeeded.", dbmigrations.ResolveLostWorkerUpgrade, logger),
	)

	// Default to "up" if no subcommand is provided
	if len(os.Args) == 1 || (len(os.Args) > 1 && os.Args[1][0] == '-') {
		os.Args = append([]string{os.Args[0], "up"}, os.Args[1:]...)
	}

	if err := rootCmd.Execute(); err != nil {
		logging.ReportStartupError(err)
		os.Exit(1)
	}
}

func lostCommand(name, short, instructions string, resolve func(context.Context, string, string, string, string, bool) error, logger *zap.Logger) *cobra.Command {
	var lostStateStore, executionFence string
	var dryRun bool
	cmd := &cobra.Command{
		Use:   name + " COMMAND_ID",
		Short: short,
		Long:  instructions + " The command records the evidence and marks the request expired. Use --dry-run to preview.",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			dsn, err := cmd.Flags().GetString("pg-dsn")
			if err != nil {
				return err
			}
			if dsn == "" {
				dsn = os.Getenv("DATAFLUX_PG_DSN")
			}
			if dsn == "" {
				return fmt.Errorf("PostgreSQL DSN is required via --pg-dsn or DATAFLUX_PG_DSN")
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, syscall.SIGINT)
			defer stop()
			if err := resolve(ctx, dsn, args[0], lostStateStore, executionFence, dryRun); err != nil {
				return err
			}
			message := "Lost command closed"
			if dryRun {
				message = "Dry run: would expire command"
			}
			logger.Info(message, zap.String("command_id", args[0]), zap.String("state_store_id", lostStateStore))
			return nil
		},
	}
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Validate and print the selected command without expiring it")
	cmd.Flags().StringVar(&lostStateStore, "state-store-id", "", "ID of the permanently lost SQLite ledger bound to the command")
	cmd.Flags().StringVar(&executionFence, "execution-fence", "", "Evidence that the ledger is permanently lost and the original execution has stopped and cannot restart")
	return cmd
}
