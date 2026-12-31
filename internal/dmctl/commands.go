package dmctl

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"

	"github.com/mattn/go-isatty"
	"github.com/spf13/cobra"
	"go.yaml.in/yaml/v3"
)

var namePatternID = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,256}$`)

type application struct {
	store         configStore
	http          *http.Client
	token, format string
	jsonOutput    bool
	in, errOut    *os.File
	out           io.Writer
	reader        *bufio.Reader
}

func Run(ctx context.Context, args []string, in *os.File, out io.Writer, errOut *os.File) int {
	app := application{http: newHTTP(), in: in, out: out, errOut: errOut, reader: bufio.NewReader(in)}
	return app.execute(ctx, args)
}

func (app *application) execute(ctx context.Context, args []string) int {
	root := app.root()
	root.SetArgs(args)
	root.SetOut(app.out)
	root.SetErr(app.errOut)
	err := root.ExecuteContext(ctx)
	if err == nil {
		return 0
	}
	status := code(err)
	message := "local_error"
	detail := ""
	var p *problem
	if errors.As(err, &p) {
		message = p.message
		detail = p.detail
	} else if strings.HasPrefix(err.Error(), "unknown command") {
		status = 2
		message = "unknown_command"
	}
	if errors.Is(ctx.Err(), context.Canceled) && status != 8 {
		status = 130
		message = "interrupted"
	}
	payload := record{"error": message, "exit_code": status}
	if detail != "" {
		payload["detail"] = detail
	}
	if app.format == "yaml" && !app.jsonOutput {
		encoder := yaml.NewEncoder(app.errOut)
		encoder.SetIndent(2)
		_ = encoder.Encode(payload)
		_ = encoder.Close()
	} else if app.format == "json" || app.format == "ndjson" || app.jsonOutput {
		_ = json.NewEncoder(app.errOut).Encode(payload)
	} else {
		fmt.Fprintln(app.errOut, "错误:", humanError(message))
		if detail != "" {
			fmt.Fprintln(app.errOut, "详情:", detail)
		}
	}
	return status
}
func (app *application) prompt(ctx context.Context, text string, secret bool) (string, error) {
	if app.in == nil || app.errOut == nil || !isatty.IsTerminal(app.in.Fd()) || !isatty.IsTerminal(app.errOut.Fd()) {
		return "", failure(2, "interactive_terminal_required")
	}
	if secret {
		restore, err := disableEcho(app.in)
		if err != nil {
			return "", failure(6, "password_input_unavailable")
		}
		defer restore()
		defer fmt.Fprintln(app.errOut)
	}
	fmt.Fprint(app.errOut, text)
	type answer struct {
		line string
		err  error
	}
	done := make(chan answer, 1)
	go func() {
		line, err := app.reader.ReadSlice('\n')
		done <- answer{strings.TrimSuffix(strings.TrimSuffix(string(line), "\n"), "\r"), err}
	}()
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case value := <-done:
		if value.err != nil {
			return "", failure(2, "input_cancelled_or_too_long")
		}
		return value.line, nil
	}
}
func leaf(use, short string, nargs int, run func(*cobra.Command, []string) error) *cobra.Command {
	return &cobra.Command{Use: use, Short: short, Args: func(_ *cobra.Command, args []string) error {
		if len(args) != nargs {
			return failure(2, "invalid_arguments")
		}
		return nil
	}, ValidArgsFunction: cobra.NoFileCompletions, RunE: run}
}
func requireTargetFlag(command *cobra.Command, flag string) {
	command.Flags().String(flag, "", flagHelp[flag])
	command.MarkFlagRequired(flag)
	command.RegisterFlagCompletionFunc(flag, cobra.NoFileCompletions)
	command.Args = func(cmd *cobra.Command, args []string) error {
		if len(args) != 0 {
			return failure(2, "invalid_arguments")
		}
		value, _ := cmd.Flags().GetString(flag)
		if strings.TrimSpace(value) == "" {
			return failure(2, strings.ReplaceAll(flag, "-", "_")+"_required")
		}
		return nil
	}
}

func targetLeaf(name, description, flag string, run func(*cobra.Command, string) error) *cobra.Command {
	command := leaf(name, description, 0, func(cmd *cobra.Command, _ []string) error {
		value, _ := cmd.Flags().GetString(flag)
		return run(cmd, value)
	})
	requireTargetFlag(command, flag)
	return command
}

func (app *application) root() *cobra.Command {
	root := &cobra.Command{
		Use: "dmctl", Short: "DataFlux 数据流转与任务管理命令行工具", SilenceUsage: true, SilenceErrors: true,
		Long: `dmctl 是 DataFlux 的命令行工具，用于管理同步、落盘、预热和洞察任务，
查看任务进度、分片日志，以及管理远端存储、工作节点和区域。

命令按资源归属组织：
  task           创建、查看和控制任务
  task shard     查看任务分片、跟踪进度、读取日志和重试
  remote         管理远端存储配置
  remote fs      查看远端路径、目录和文件
  worker/region  查看资源并管理调度或区域设置
  pool           管理资源池、成员和工作节点分配（仅管理员）

默认使用 local 环境；env list 列出支持的环境，env switch --name prod 切换环境，login 登录后执行操作。
分页列表只读取当前指定页，不自动翻页；分片日志可通过 logs --export 文件名导出同一次执行的全部可用内容。
使用 -o json 或 -o yaml 获取结构化结果。
使用 <命令> --help 查看参数说明；写操作请先确认环境和目标资源。`,
		Example: "  dmctl env list\n  dmctl env switch --name prod\n  dmctl login\n  dmctl version\n  dmctl task list --mine\n  dmctl task detail --task-id task_123\n  dmctl task shard list --task-id task_123\n  dmctl remote fs list-files --fs archive:data/ --region aliyun",
	}
	root.SetOut(app.out)
	root.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		return &problem{status: 2, message: "invalid_flag", detail: err.Error()}
	})
	root.PersistentFlags().StringVarP(&app.format, "output", "o", "table", "Output: table, json, yaml, ndjson (watch only)")
	root.PersistentFlags().BoolVar(&app.jsonOutput, "json", false, flagHelp["json"])
	root.RegisterFlagCompletionFunc("output", cobra.FixedCompletions([]string{"table", "json", "yaml", "ndjson"}, cobra.ShellCompDirectiveNoFileComp))
	root.PersistentPreRunE = func(cmd *cobra.Command, _ []string) error {
		if app.jsonOutput {
			if cmd.Flags().Changed("output") && app.format != "json" {
				return failure(2, "conflicting_output_formats")
			}
			app.format = "json"
		}
		if cmd.Flags().Changed("token") && (strings.TrimSpace(app.token) == "" || strings.ContainsAny(app.token, "\r\n")) {
			return failure(2, "invalid_token")
		}
		switch app.format {
		case "json", "table", "yaml":
			if cmd.Name() == "watch" && app.format != "table" {
				return failure(2, "watch_requires_table_or_ndjson")
			}
			return nil
		case "ndjson":
			if cmd.Name() == "watch" {
				return nil
			}
		}
		return failure(2, "invalid_output_format")
	}
	version := leaf("version", "显示 CLI 和当前环境的 DataFlux Server 版本", 0, app.versionCommand)
	version.Long = "显示本地 CLI 版本，并查询当前环境的 DataFlux Server 版本，无需登录。查询失败时静默降级，仅显示 CLI 版本；--client-only 或 --json 完全离线，仅查看 CLI 版本。"
	version.Flags().Bool("client-only", false, flagHelp["client-only"])
	version.Flags().Bool("meta", false, "离线输出 CLI 协议元数据 JSON，不读取配置、不访问 Server")
	version.Flags().MarkHidden("meta")
	healthcheck := leaf("healthcheck", "离线检查本地配置格式、权限和 local 地址", 0, app.healthcheckCommand)
	healthcheck.Long = "只读检查已有本地配置的格式、安全权限，以及当前环境为 local 时的 DMCTL_LOCAL_SERVER 地址；不创建或修改配置、不登录、不访问 Server。未配置或已退出登录不视为异常；健康时退出 0 且无输出，异常时退出 1 并在 stderr 给出原因。此检查不代表服务端、存储或业务任务健康。"
	environment := leaf("env", "查看和切换 DataFlux 环境", 0, func(cmd *cobra.Command, _ []string) error { return cmd.Help() })
	environment.Example = "  dmctl env list\n  dmctl env switch --name prod\n  dmctl env switch --name local"
	listEnvironments := leaf("list", "列出所有环境、服务地址并标记当前环境", 0, app.environmentCommand)
	listEnvironments.Example = "  dmctl env list\n  dmctl env list -o json"
	switchEnvironment := leaf("switch", "切换当前环境（prod、local）并清除旧环境的缓存登录信息；local 地址可用 DMCTL_LOCAL_SERVER 覆盖", 0, app.environmentCommand)
	switchEnvironment.Flags().String("name", "", "目标环境名称")
	switchEnvironment.MarkFlagRequired("name")
	switchEnvironment.Args = func(cmd *cobra.Command, args []string) error {
		selected, _ := cmd.Flags().GetString("name")
		if len(args) != 0 || environmentServer(selected) == "" {
			return failure(2, "invalid_environment")
		}
		if isLocalEnvironment(selected) {
			if err := validateLocalServer(environmentServer(selected)); err != nil {
				return err
			}
		}
		return nil
	}
	switchEnvironment.RegisterFlagCompletionFunc("name", cobra.FixedCompletions(environmentNames(), cobra.ShellCompDirectiveNoFileComp))
	switchEnvironment.Example = "  dmctl env switch --name prod\n  dmctl env switch --name local"
	environment.AddCommand(listEnvironments, switchEnvironment)
	root.AddCommand(environment, version, healthcheck)
	login := leaf("login", "交互登录，或使用 DMCTL_USERNAME/DMCTL_PASSWORD 登录", 0, func(cmd *cobra.Command, _ []string) error { return app.loginCommand(cmd.Context()) })
	who := leaf("whoami", "验证当前登录身份", 0, func(cmd *cobra.Command, _ []string) error {
		selected, err := app.selectAuthorization(cmd.Context())
		if err != nil {
			return err
		}
		var identity record
		err = selected.authorized(cmd.Context(), true, func(client api, token string) error {
			identity, err = client.me(cmd.Context(), token)
			return err
		})
		if err != nil {
			return err
		}
		return app.emitIdentity(selected.config.Environment, identity["username"].(string), identity["email"].(string), false)
	})
	logout := leaf("logout", "清除缓存会话，不阻止环境变量自动登录，也不撤销服务端令牌", 0, func(cmd *cobra.Command, _ []string) error {
		cfg, err := app.store.access(cmd.Context(), func(cfg *config) error {
			cfg.Session = nil
			return nil
		})
		if err != nil {
			return err
		}
		if app.format == "" || app.format == "table" {
			return app.writeOutput([]byte("✓ 已清除登录缓存（" + cfg.Environment + "）\n"))
		}
		return app.emit(record{"session_cleared": true, "environment": cfg.Environment})
	})
	root.AddCommand(login, who, logout)
	root.AddCommand(app.taskCommands(), app.workerCommands(), app.regionCommands(), app.remoteCommands(), app.poolCommands(), app.logLevelCommands())
	who.Flags().StringVar(&app.token, "token", "", "One-shot Bearer token")
	who.RegisterFlagCompletionFunc("token", cobra.NoFileCompletions)
	root.ValidArgsFunction = cobra.NoFileCompletions
	root.RunE = func(cmd *cobra.Command, args []string) error {
		if len(args) != 0 {
			return failure(2, "unknown_command")
		}
		return cmd.Help()
	}
	configureCommandHelp(root)
	return root
}
func (app *application) environmentCommand(cmd *cobra.Command, _ []string) error {
	var change func(*config) error
	if cmd.Name() == "switch" {
		selected, _ := cmd.Flags().GetString("name")
		change = func(cfg *config) error {
			if cfg.Environment == selected {
				return unchanged
			}
			cfg.Environment = selected
			cfg.Session = nil
			return nil
		}
	}
	cfg, err := app.store.access(cmd.Context(), change)
	if err != nil {
		return err
	}
	items := []record{}
	invalid := false
	for _, name := range environmentNames() {
		server := environmentServer(name)
		item := record{"environment": name, "server": server, "current": name == cfg.Environment}
		if isLocalEnvironment(name) {
			if err := validateLocalServer(server); err != nil {
				item["invalid"] = true
				invalid = true
			}
		}
		items = append(items, item)
	}
	if app.format == "" || app.format == "table" {
		columns := []string{"current", "environment", "server"}
		if invalid {
			columns = append(columns, "invalid")
		}
		return app.emit(items, columns...)
	}
	return app.emit(record{"environment": cfg.Environment, "server": environmentServer(cfg.Environment), "items": items}, "current", "environment", "server")
}
func (app *application) loginCommand(ctx context.Context) error {
	before, name, client, err := app.target(ctx)
	if err != nil {
		return err
	}
	if isLocalEnvironment(name) {
		return failure(2, "local_environment_uses_no_login")
	}
	user, pass := os.Getenv("DMCTL_USERNAME"), os.Getenv("DMCTL_PASSWORD")
	if user == "" {
		user, err = app.prompt(ctx, "用户名: ", false)
		if err != nil {
			return err
		}
	}
	if pass == "" {
		pass, err = app.prompt(ctx, "密码: ", true)
		if err != nil {
			return err
		}
	}
	if user == "" || pass == "" {
		return failure(2, "credentials_required")
	}
	return app.finishLogin(ctx, before, name, client, user, pass)
}

func (app *application) finishLogin(ctx context.Context, before config, name string, client api, user, pass string) error {
	if before.Environment != name {
		return failure(6, "config_changed")
	}
	_, identity, err := app.loginSession(ctx, before, client, user, pass)
	if err != nil {
		return err
	}
	return app.emitIdentity(name, identity["username"].(string), identity["email"].(string), true)
}
