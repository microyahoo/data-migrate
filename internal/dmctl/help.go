package dmctl

import (
	"fmt"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

var flagHelp = map[string]string{
	"client-only":           "只显示本地 CLI 版本，不读取环境配置、不请求 Server，也不需要登录",
	"level":                 "必填：目标日志级别：debug、info、warn 或 error",
	"task-id":               "必填：目标任务 ID，例如 --task-id task_123；不自动查找或枚举任务",
	"worker-id":             "必填：目标工作节点 ID，例如 --worker-id worker_123；原样使用，不按名称搜索",
	"remote-id":             "必填：目标远端存储 ID，例如 --remote-id remote_123；不是 remote:path 中的名称",
	"region-id":             "必填：目标自定义区域 ID，例如 --region-id region_123；不是区域编码",
	"pool-id":               "必填：目标资源池 ID，例如 --pool-id pool_123；不是资源池编码；默认池详情使用 builtin:default",
	"pool":                  "需管理员或对应工作节点管理授权：将工作节点移入指定资源池，填写编码而非名称或 ID，例如 --pool biz_a；--pool default 移回默认池，不停止已有分片",
	"fs":                    "必填：远端路径，格式 remote:path，例如 --fs archive:data/；remote 为远端存储名称",
	"help":                  "显示当前命令的用法、参数说明与示例，不发送业务请求",
	"output":                "输出格式：table 为可读展示，json 为 JSON，yaml 为分层缩进的 YAML；json/yaml 均保留原始字段，ndjson 仅供 task watch 逐行输出",
	"json":                  "以 JSON 输出，等价于 -o json；version 使用时只显示本地版本，不访问 Server；不能与其他 -o 格式混用",
	"token":                 "仅本次请求使用的 Bearer token，覆盖缓存身份，不写入本地配置；注意命令行可能进入 shell 历史",
	"page":                  "读取第几页，从 1 开始，最大 1000000；只读取指定页，绝不自动翻页",
	"size":                  "本页最多返回多少条记录，范围 1–100；默认 10，例如 --page 2 --size 20",
	"yes":                   "跳过交互确认并执行写操作；非交互脚本必须显式提供，请先用 dmctl env list 确认当前环境",
	"share":                 "登录后使用只读任务分享凭据读取非本人任务及分片，例如 --share '凭据'；不是创建分享链接，注意 shell 历史泄露风险",
	"type":                  "任务类型：sync 同步、landing 落盘、warmup 预热、insight 洞察；列表不指定则返回可见的全部类型，detail/watch 指定后会校验类型",
	"name":                  "任务或资源名称；创建时必填，例如 --name '上海训练数据同步'",
	"source":                "源端完整路径，格式 remote:path，例如 --source 'source:dataset/2026/'；洞察任务将其作为唯一数据源",
	"destination":           "目标端完整路径，例如 --destination 'backup:archive/2026/'；同步/预热必填，落盘可省略（使用源端区域默认目标端），洞察任务不接受此项",
	"bw-limit":              "每个分片的带宽上限，例如 --bw-limit 10M；多个并发分片会分别限速，空字符串、0 或 off 表示不限速",
	"conflict-policy":       "目标已存在时：overwrite 强制覆盖（默认）、newest 仅源端更新时覆盖、skip 跳过、checksum 校验和不同时覆盖",
	"filter-type":           "传输范围：all 整个源路径（默认）、file_list 精确文件清单、dir_list 目录清单并递归；后两者配合重复 --path 或清单上传",
	"schedule":              "创建时指定上海时区的五段 cron，例如 --schedule '0 2 * * *' 每天 02:00；不能和延迟/清单流水线同时使用",
	"transfers":             "每个分片并发传输的文件数，范围 1–64；未指定或 0 时由服务端使用默认值 4，不是整个任务的总并发",
	"checkers":              "每个分片并发检查文件的数量，范围 1–256；未指定或 0 时由服务端按 transfers × checkers_ratio 计算，默认比例 2",
	"multi-thread-streams":  "单个大文件的分块并行流数；未指定或 0 使用服务端全局配置（默认 8），与同时传输文件数 transfers 不同",
	"dirs-per-shard":        "每片包含的目录数；内联目录默认 1、上传目录清单默认 1000，自动扫描按全局分片上限（默认 200）合并；洞察固定为 1，例如 --dirs-per-shard 20，不是文件并发数",
	"files-per-shard":       "文件清单中每个分片包含的文件数量；未指定或 0 默认 500000，例如 --files-per-shard 10000，不是传输并发数",
	"delay-hours":           "延迟多少小时后才开始执行，范围 0–168；例如 --delay-hours 2，不能同时指定 --schedule",
	"min-age-days":          "仅传输修改时间至少已有 N 天的文件；例如 7 排除最近 7 天修改的文件，每次执行重新计算；0 关闭按天过滤",
	"priority":              "任务调度优先级，整数越大越优先，可为负数；不指定时 sync/insight 为 0，landing/warmup 为 -1（低），例如 --priority 10；只影响后续分配，不抢占正在运行的分片",
	"max-shards-per-worker": "本任务在每个工作节点上最多同时运行的分片数，范围 0–100000；0 表示不额外限制，仍受工作节点总容量约束",
	"dry-run":               "仅模拟传输、过滤和日志，不实际写入目标数据；此设置会保留到重跑和定时执行，不是仅预览创建请求",
	"feishu-notify":         "任务开始和结束时向创建人发送飞书通知；需要服务端已启用飞书通知能力",
	"public":                "是否向所有已登录用户公开只读详情；--public=true 公开，--public=false 私有，仅同步和归档任务支持；不授予修改权限",
	"links":                 "同区域文件系统同步时保留符号链接本身，不复制它指向的内容；默认关闭，其他存储类型不适用",
	"manifest-file":         "本机 UTF-8 路径清单文件，每行一个路径；创建时校验并流式上传，与 --manifest-source 二选一；--file 仍用于任务 JSON/YAML 配置",
	"manifest-source":       "远端清单文件，格式 remote:path；与 --manifest-file 二选一，必须指定 --region，由工作节点读取",
	"list-first-copy":       "先由源端列举生成文件清单，再按清单分片复制；仅同步任务支持，列举时即可开始传输，不能设置 cron",
	"diff-precheck":         "仅同步任务：复制前比较源/目标，仅传输目标缺失的数据；要求 --conflict-policy skip，不能设置 cron",
	"path":                  "源路径下的文件或目录清单条目，可重复；例如 --filter-type dir_list --path data/a/ --path data/b/",
	"worker":                "只允许指定工作节点执行，可重复，例如 --worker worker-a --worker worker-b；未指定时由调度器选择",
	"file":                  "从最多 1 MiB 的 JSON/YAML 对象读取请求字段，例如 --file task.yaml；不能与同一请求的其他字段 flag 混用，不是路径清单文件",
	"interactive":           "逐项询问任务名称、源端和目标端；不能与创建参数、--file 或 --yes 混用，洞察任务不询问目标端",
	"max-shards":            "工作节点的总并发分片上限；正整数覆盖全局配置，0 表示继承服务端全局值（未配置时为 8），不是无上限",
	"region":                "区域编码（不是显示名称），例如 aliyun 或 idc；必须已在 regions 中定义",
	"code":                  "创建自定义区域的唯一编码，例如 --code sz-idc；创建后不可修改",
	"param":                 "远端后端参数 KEY=VALUE，可重复，例如 --param dm_region=aliyun；更新会替换整个 params，请使用权限 0600 的 --file 传入密钥",
	"mount":                 "本地远端的挂载点，可重复，例如 --mount /mnt/data --mount /mnt/archive；更新时替换整个挂载点列表",
	"allow-user":            "允许使用该远端的用户名，可重复；更新时替换整个白名单，未设置则保持原值；清空限制请在 --file 中传 allowed_users: []",
	"remote":                "远端根目录下的子路径；使用时 --fs 必须是裸 remote:，例如 remote fs list-dirs --fs store: --remote data/2026 --region aliyun",
	"search":                "仅返回文件名包含指定文本的条目，例如 --search '.parquet'；不是正则，不自动翻页",
	"q":                     "按任务名称或任务 ID 做不区分大小写的包含搜索，例如 --q '长城ADC'",
	"time-field":            "时间筛选字段：created 创建时间（默认）；finished 目前由接口按最后更新时间筛选，并非真实执行完成时间；需配合 --time-from/--time-to",
	"time-from":             "UTC 日期下界（包含当天），使用 YYYY-MM-DD，例如 --time-from 2026-11-01；接口不支持精确时分秒，作用于 --time-field 指定的字段",
	"time-to":               "UTC 日期上界（包含当天全天），使用 YYYY-MM-DD，例如 --time-to 2026-11-09；不要传带时分秒的时间戳",
	"mine":                  "只查看当前登录用户创建的任务，不是按本机用户名筛选",
	"with-times":            "可读输出补充最新执行的开始/完成时间；每次展示每个已执行任务最多额外读取一条记录，--with-times=false 可减少请求；JSON/YAML/NDJSON 不额外请求",
	"status":                "按分片状态筛选：pending、assigned、dispatched、running、unknown、succeeded、failed、interrupted、canceled；succeeded 表示成功，可重复，例如 --status failed --status interrupted",
	"shard-id":              "必填：目标分片 ID，例如 --shard-id shard_123；不自动查找或枚举分片",
	"run":                   "选择指定时间的洞察执行快照；不指定则读取最近一次，值使用历史响应返回的执行时间",
	"interval":              "两次状态轮询的间隔，范围 2s–1h，例如 --interval 10s；不会订阅全局事件流",
	"timeout":               "本次操作的总超时，必须大于 0 且不超过 24h，例如 --timeout 30m；不是每次轮询独立的超时",
	"list-type":             "路径清单每行条目的类型，必填：file 精确文件或 dir 递归目录；例如 --list-type file",
	"limit":                 "每个日志窗口的最多行数，默认 100、范围 1–200，例如 --limit 50；查看只读一个窗口，--export 会继续读取后续窗口",
	"attempt":               "指定一次分片执行 ID；不指定时选择服务端最新执行，续读旧日志时必须指定同一个执行 ID",
	"cursor":                "上次日志响应的 next_cursor 原样值；必须同时提供对应 --attempt，例如 --attempt attempt_123 --cursor '原样游标'",
	"no-descriptions":       "生成 shell 补全脚本时不包含命令/参数描述",
}

var taskFilterHelp = map[string]string{
	"status":        "按任务状态筛选，可重复匹配任一值；pending/importing/running/canceling/deleting/completed/failed/canceled 或派生 waiting/scanning，例如 --status running --status waiting；failed 也包括已取消",
	"priority":      "按优先级精确筛选，可重复，例如 --priority 0 --priority 10；这不是修改优先级",
	"owner":         "按创建人姓名或用户名精确筛选，不区分大小写，例如 --owner xxxx；可重复匹配任一人，同名历史账号一并匹配；只看自己请用 --mine",
	"scope":         "同步任务的传输范围：all 全部数据、manifest 文件/目录或上传清单；可重复，例如 --scope manifest",
	"flag":          "按任务属性筛选：scheduled 定时任务、dry_run 试运行、public 已公开；可重复匹配任一属性，例如 --flag public --flag scheduled",
	"source-region": "按源端所在区域编码筛选，可重复，例如 --source-region aliyun --source-region idc",
	"dest-region":   "按目标端所在区域编码筛选，可重复，例如 --dest-region volcengine；洞察任务没有目标端",
}

const commandUsageTemplate = `用法：{{if .Runnable}}
  {{.UseLine}}{{end}}{{if .HasAvailableSubCommands}}
  {{.CommandPath}} [command]{{end}}{{if .HasAvailableSubCommands}}

{{if .HasParent}}Actions:{{else}}Resources:{{end}}（可用命令：）{{range .Commands}}{{if (or .IsAvailableCommand (eq .Name "help"))}}
  {{rpad .Name .NamePadding}} {{.Short}}{{end}}{{end}}{{end}}{{if .Aliases}}

别名：
  {{.NameAndAliases}}{{end}}{{if .HasExample}}

Examples:（示例：）
{{.Example}}{{end}}{{if .HasAvailableLocalFlags}}

参数：
{{.LocalFlags.FlagUsages | trimTrailingWhitespaces}}{{end}}{{if .HasAvailableInheritedFlags}}

全局参数：
{{.InheritedFlags.FlagUsages | trimTrailingWhitespaces}}{{end}}{{if .HasAvailableSubCommands}}

使用 "{{.CommandPath}} [command] --help" 查看指定命令的详细说明。{{end}}

Use "dmctl{{slice .CommandPath (len .Root.Name)}}{{if .HasAvailableSubCommands}}{{if .HasParent}} [action]{{else}} [resource]{{end}}{{end}} --help" 查看命令的参数说明与示例。
`

var completionHelp = map[string]string{
	"bash": `生成 bash 自动补全脚本，需要先通过系统包管理器安装 bash-completion。

在当前终端加载：
  source <(dmctl completion bash)

为后续终端会话安装（可能需要相应目录写权限）：
  Linux: dmctl completion bash > /etc/bash_completion.d/dmctl
  macOS: dmctl completion bash > $(brew --prefix)/etc/bash_completion.d/dmctl
安装后重新打开终端。`,
	"zsh": `生成 zsh 自动补全脚本。如未启用补全，先在 ~/.zshrc 中加入：
  autoload -U compinit; compinit

在当前终端加载：
  source <(dmctl completion zsh)

为后续终端会话安装（可能需要相应目录写权限）：
  Linux: dmctl completion zsh > "${fpath[1]}/_dmctl"
  macOS: dmctl completion zsh > $(brew --prefix)/share/zsh/site-functions/_dmctl
安装后重新打开终端。`,
	"fish": `生成 fish 自动补全脚本。

在当前终端加载：
  dmctl completion fish | source

为后续终端会话安装：
  dmctl completion fish > ~/.config/fish/completions/dmctl.fish
安装后重新打开终端。`,
	"powershell": `生成 PowerShell 自动补全脚本。

在当前终端加载：
  dmctl completion powershell | Out-String | Invoke-Expression

如需每次启动自动加载，将上述命令加入 PowerShell 配置文件。`,
}

func configureCommandHelp(root *cobra.Command) {
	root.SetUsageTemplate(commandUsageTemplate)
	root.InitDefaultHelpCmd()
	root.InitDefaultCompletionCmd()
	var visit func(*cobra.Command)
	visit = func(command *cobra.Command) {
		switch command.CommandPath() {
		case "dmctl help":
			command.Short = "查看任意命令的帮助"
			command.Long = "使用 dmctl help [command] 查看指定命令的用法、参数说明与示例，例如 dmctl help task create。"
		case "dmctl completion":
			command.Short = "生成指定终端的自动补全脚本"
			command.Long = "为 bash、zsh、fish 或 PowerShell 生成自动补全脚本。使用对应子命令的 --help 查看安装和加载方式。"
		}
		if command.Parent() != nil && command.Parent().Name() == "completion" {
			command.Short = "生成 " + command.Name() + " 自动补全脚本"
			command.Long = completionHelp[command.Name()]
		}
		if command.Example == "" {
			command.Example = commandExamples[command.CommandPath()]
		}
		command.InitDefaultHelpFlag()
		update := func(flag *pflag.Flag) {
			if usage, ok := flagHelp[flag.Name]; ok {
				flag.Usage = usage
			}
			if command.CommandPath() == "dmctl env switch" && flag.Name == "name" {
				flag.Usage = "必填：目标环境名称，local 本地环境（默认）、prod 生产环境；例如 --name local；切换后清除旧环境的缓存登录信息，重复选择当前环境不清除"
			}
			if command.CommandPath() == "dmctl workers update" && flag.Name == "file" {
				flag.Usage = "从 JSON/YAML 读取工作节点更新字段，最大 1 MiB；只接受 max_shards、region、pool，不能与对应字段参数混用；启停调度使用 worker enable/disable"
			}
			if command.Parent() != nil && command.Parent().Name() == "shard" && flag.Name == "shard-id" {
				flag.Usage = "必填：目标分片 ID，例如 --shard-id shard_123；不自动查找或枚举分片"
				if command.Name() == "logs" {
					flag.Usage = "必填：目标分片 ID，例如 --shard-id shard_123；结果按 --limit 分窗口返回，用 --cursor 续读，不自动查找或枚举分片"
				}
				if command.Name() == "progress-batch" {
					flag.Usage = "必填：重复指定 1–100 个分片 ID，例如 --shard-id shard_1 --shard-id shard_2"
				}
			}
			if command.CommandPath() == "dmctl tasks list" {
				if usage, ok := taskFilterHelp[flag.Name]; ok {
					flag.Usage = usage
				}
			}
			if command.CommandPath() == "dmctl tasks errors" && flag.Name == "shard-id" {
				flag.Usage = "只查看指定分片的错误事件，例如 --shard-id shard_123；不指定则查看整个任务，不自动查找或枚举分片"
			}
			if command.Parent() != nil && command.Parent().Name() == "remotes" {
				switch flag.Name {
				case "name":
					flag.Usage = "远端名称，create/confirm 必填；作为 remote:path 中的 remote 使用，例如 --name archive"
				case "type":
					flag.Usage = "rclone 存储后端类型，例如 local 本地文件系统、s3 对象存储、sftp SSH 文件系统；更新时应与参数一并提供"
				case "file":
					flag.Usage = "从 JSON/YAML 读取完整远端请求（最大 1 MiB）；含密钥时使用权限 0600，不能与 name/type/param/mount/allow-user 混用"
				}
			}
			if command.Parent() != nil && command.Parent().Name() == "regions" && flag.Name == "name" {
				flag.Usage = "自定义区域的显示名称，创建和重命名时必填，例如 --name '深圳机房'；内置区域不可修改"
			}
			if command.Parent() != nil && command.Parent().Name() == "regions" && flag.Name == "file" {
				flag.Usage = "从 JSON/YAML 读取区域请求，最大 1 MiB，不能与 name/code 混用；创建包含 code 和 name，重命名只包含 name"
			}
			if command.Parent() != nil && command.Parent().Name() == "pools" {
				switch flag.Name {
				case "name":
					flag.Usage = "资源池显示名称，创建和重命名时必填，最长 64 个字符，例如 --name '测试资源池'"
				case "code":
					flag.Usage = "必填：资源池编码，以字母或数字开头，仅含小写字母、数字、点、下划线和短横线，最长 64 位；例如 --code biz_a；创建后不可修改，default 保留"
				case "file":
					flag.Usage = "从 JSON/YAML 读取资源池请求，最大 1 MiB，不能与 name/code 混用；创建包含 code 和 name，重命名只包含 name"
				case "worker-id":
					flag.Usage = "要保留的完整工作节点 ID 列表；可重复，例如 --worker-id worker_1 --worker-id worker_2；未列出的原工作节点回到 default，列出的工作节点从其他池移入，不是追加"
				}
			}
			if command.CommandPath() == "dmctl tasks create" {
				switch flag.Name {
				case "name":
					flag.Usage = fmt.Sprintf("必填，任务名称最多 %d 个字符（按 Unicode 码点计数），例如 --name '上海训练数据同步'", model.MaxTaskNameLength)
				case "region":
					flag.Usage = "远端清单所在区域，使用 --manifest-source 时必填，本地清单不接受此参数"
				case "timeout":
					flag.Usage = "清单上传请求超时，默认 10m，范围大于 0 且不超过 24h；仅在提供清单时使用"
				}
			}
			if command.Parent() != nil && command.Parent().Name() == "fs" && flag.Name == "region" {
				flag.Usage = "必填：选择执行文件查询的工作节点区域编码，例如 --region aliyun；必须与存储访问区域匹配"
			}
			if command.Name() == "list" && command.Parent() != nil && command.Parent().Name() == "shard" && (flag.Name == "path" || flag.Name == "worker") {
				flag.Usage = map[string]string{"path": "按分片路径的包含文本筛选，例如 --path '2026/11/'，不是清单输入", "worker": "只查看指定工作节点的分片，例如 --worker worker_123"}[flag.Name]
			}
		}
		command.LocalNonPersistentFlags().VisitAll(update)
		command.PersistentFlags().VisitAll(update)
		for _, child := range command.Commands() {
			visit(child)
		}
	}
	visit(root)
}
