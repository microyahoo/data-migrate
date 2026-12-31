package dmctl

import (
	"net/http"

	"github.com/spf13/cobra"

	"github.com/microyahoo/dataflux/internal/loglevel"
)

var operationalLogLevels = loglevel.Operational()

func (app *application) logLevelCommands() *cobra.Command {
	group := app.authenticatedGroup("log-level", "查看或修改 Server 运行时日志级别（仅管理员）")
	group.Example = "  dmctl log-level show\n  dmctl log-level set --level debug --yes"

	show := leaf("show", "查看 Server 当前运行时日志级别（仅管理员）", 0, func(cmd *cobra.Command, _ []string) error {
		result, err := app.request(cmd.Context(), http.MethodGet, "/api/admin/log-level", nil)
		if err != nil {
			return err
		}
		return app.emit(result, "log_level", "level")
	})
	show.Example = "  dmctl log-level show\n  dmctl log-level show -o json"

	set := leaf("set", "修改 Server 运行时日志级别（仅管理员；重启后回落到启动配置）", 0, func(cmd *cobra.Command, _ []string) error {
		level, err := operationalLogLevel(cmd)
		if err != nil {
			return err
		}
		return app.mutate(cmd, http.MethodPut, "/api/admin/log-level", record{"level": level}, "action_result", "log-level", "set")
	})
	requireTargetFlag(set, "level")
	addYes(set)
	set.RegisterFlagCompletionFunc("level", cobra.FixedCompletions(operationalLogLevels, cobra.ShellCompDirectiveNoFileComp))
	set.Example = "  dmctl log-level set --level debug --yes\n  dmctl log-level set --level info --yes"

	group.AddCommand(show, set)
	return group
}

func operationalLogLevel(cmd *cobra.Command) (string, error) {
	value, _ := cmd.Flags().GetString("level")
	if normalized, ok := loglevel.Normalize(value); ok {
		return normalized, nil
	}
	return "", failure(2, "unsupported_log_level")
}
