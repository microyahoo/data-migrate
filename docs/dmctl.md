# dmctl

DataFlux 命令行工具，用于管理任务、分片、Worker 和远端存储。参数和示例见 `dmctl <命令> --help`。
示例中的任务 ID、用户名和存储路径需替换为实际值；写操作使用 `--yes` 前，请确认环境和目标。

## 安装与卸载

Linux/macOS 安装（Bash/zsh）：

```bash
curl -fsS https://downloads.example.com/dmctl/prod/latest/install.sh | bash && source "$HOME/.dmctl/env"
```

默认安装到 `~/.local/bin/dmctl`，命令和补全在当前终端立即生效。
自定义目录使用 `DMCTL_INSTALL_DIR`。

卸载：

```bash
curl -fsS https://downloads.example.com/dmctl/prod/latest/install.sh | bash -s -- uninstall
```

卸载会删除二进制、`~/.dmctl`（含登录凭据）和安装脚本添加的 PATH/补全配置，不影响服务端任务。
卸载后重新打开终端，避免继续使用当前会话中已加载的补全或命令缓存。
自定义安装目录时，卸载也需指定 `DMCTL_INSTALL_DIR`。

安装指定版本（含临时版）时，将版本号写入 URL 路径，并运行对应版本目录中的安装脚本：

```bash
release_version='<替换为已发布的版本名>'
curl -fsS "https://downloads.example.com/dmctl/prod/${release_version}/install.sh" | bash && source "$HOME/.dmctl/env"
```

Windows PowerShell 安装：

```powershell
irm https://downloads.example.com/dmctl/prod/latest/install.ps1 | iex
```

默认安装到 `%LOCALAPPDATA%\dmctl\bin`，配置用户 PATH 和 PowerShell 补全。
指定版本（含临时版）时，将版本号写入 URL 路径，并运行对应版本目录中的安装脚本：

```powershell
$releaseVersion = '<替换为已发布的版本名>'
irm "https://downloads.example.com/dmctl/prod/$releaseVersion/install.ps1" | iex
```

自定义目录时增加 `-Destination <目录>`。

Windows 卸载（无需先安装）：

```powershell
& ([scriptblock]::Create((irm https://downloads.example.com/dmctl/prod/latest/install.ps1))) -Uninstall
```

## 环境、登录与版本

```bash
dmctl env list
dmctl env switch --name local      # 配合 DMCTL_LOCAL_SERVER 指向本地/临时部署
dmctl env switch --name prod
dmctl login
dmctl whoami
dmctl logout
dmctl version
```

环境为 `local`（本地，默认）和 `prod`（生产）。`local` 默认指向
`http://127.0.0.1:8080`，可用 `DMCTL_LOCAL_SERVER` 覆盖（例如
`DMCTL_LOCAL_SERVER=http://192.168.1.10:8443`）。切换到不同环境会清除缓存登录信息。

`local` 环境通常以 `DATAFLUX_AUTH_DISABLED=true` 运行，无需 `dmctl login`，命令直接发送；
local **不会**使用缓存会话或 `DMCTL_USERNAME`/`DMCTL_PASSWORD`，只有显式 `--token` 才认证。
`DMCTL_LOCAL_SERVER` 必须是有效的 http/https 地址（不能带 path/query/userinfo）；不能指向 prod 只是防误配置，不是安全边界（DNS 别名/IP 不拦）。`env list` 会把无效的 local 地址标记为“无效”；`healthcheck` 在当前环境为 local 时会报告该错误。
登录 token 保存在 `~/.dmctl/config.yaml`，不保存密码。

认证优先使用本次命令的 `--token`，其次使用缓存 token。缓存缺失、过期或收到 HTTP 401 时，
可使用环境变量 `DMCTL_USERNAME`、`DMCTL_PASSWORD` 自动登录并保存新 token；HTTP 403 不会触发重新登录。
显式 `--token` 不保存，也不会被自动登录替换。
`logout` 只清除本地会话，不撤销服务端 token；要停止自动登录，还需移除这两个环境变量。
不要将 token 写入公共日志或聊天。

`version` 查询 CLI 和服务端版本；服务端查询失败时仅显示 CLI 版本。
`version --client-only` 和 `version --json` 只查本地版本；查询双方版本的 JSON 使用 `version -o json`。

## 命令与权限

```text
dmctl task
  list / detail / errors / filter-paths / create / watch / stop / rerun / delete / visibility / share
  shard
    list / detail / progress / progress-batch / logs / retry
dmctl worker
  list / detail / resources / update / enable / disable / delete
dmctl remote
  list / detail / create / update / confirm / delete
  fs
    stat / list-dirs / list-files
dmctl region
  list / create / update / delete
dmctl pool
  list / detail / create / update / delete / members / workers
dmctl log-level
  show / set
```

资源详情统一用 `detail`。单个资源使用 `--task-id`、`--shard-id`、`--worker-id`、
`--remote-id`、`--region-id` 或 `--pool-id` 指定，不使用位置参数。

普通用户可读取本人及公开的同步任务，持分享凭据可读取对应任务；创建和控制本人同步任务需相应授权。
管理员可管理其他任务，warmup、insight 仅管理员可创建；landing 的创建由 IAM `dataflux_landing:Create` 授权，读列表/详情由所有权或公开状态决定。修改公开状态仍仅限创建人。
Worker 查询允许普通登录用户使用，修改需管理员或对应管理授权。
Remote 查询受白名单限制，修改需管理员或对应管理授权；区域写操作仅限管理员。
资源池的所有命令仅限管理员；调整 Worker 资源池需管理员或对应 Worker 管理授权。
普通用户查询 Worker 时资源池显示 `-`，不代表默认池。

## 查询任务与分片

```bash
dmctl task list --mine --page 1 --size 10
dmctl task list --status running --status waiting --q dataset
dmctl task list --owner USERNAME
dmctl task list --time-field created --time-from 2026-11-01 --time-to 2026-11-09
dmctl task detail --task-id task_123
dmctl task errors --task-id task_123 --shard-id shard_123 --page 1 --size 10
dmctl task filter-paths --task-id task_123 --page 1 --size 100
dmctl task watch --task-id task_123 --interval 5s --timeout 10m
dmctl task shard list --task-id task_123 --status failed --page 1 --size 10
dmctl task shard detail --shard-id shard_123
dmctl task shard progress --shard-id shard_123
dmctl task shard progress-batch --shard-id shard_123 --shard-id shard_456
dmctl task shard logs --shard-id shard_123 --limit 100
dmctl task shard logs --shard-id shard_123 --export shard_123.log
dmctl task shard logs --shard-id shard_123 --attempt attempt_123 --export shard_123.log
```

日志查看默认读取一个窗口（100 条，`--limit` 最多 200），消息列宽为 96；JSON/YAML 不做列宽截断。
`--export` 从头读取同一次执行的全部可用日志，保存为 UTF-8 文本，不截短消息、不覆盖已有文件。
不指定 `--attempt` 时选择最新执行并固定该执行 ID；导出到日志末尾即结束，不持续跟踪新增日志。
导出默认总超时 5 分钟，可用 `--export-timeout 10m` 调整（最长 24 小时）；不能与 `--cursor` 同用。
日志查询限流时会在总超时内自动重试，不切换执行或跳过日志。
失败或取消会删除本次未完成的文件。Agent 已截断或清理的内容无法恢复，服务端返回截断标记时会明确提示。

任务列表默认每页 10 条，最多 100 条，不自动翻页；显示任务 ID、完整名称、类型、状态、创建人和进度。
名称过长会换行，不截断。详情展示配置、源端/目标端、传输范围、时间、进度和任务级错误；
分片错误查看分片详情。用 `task errors` 查看跨执行的错误历史，省略 `--shard-id` 可查看整个任务的错误。
用 `task filter-paths` 查询内联筛选路径，上传或引用远端清单的条目请查阅原始清单文件。两个命令每次读取一页，默认 10 条，最多 100 条，均支持 `--share`。

`--owner` 填用户名或姓名，不区分大小写、精确匹配；同名历史账号一并筛选。
`--status`、`--owner` 等多值筛选可重复传入，匹配任一值；不同筛选项需同时满足。
日期按 UTC 计算，包含首尾日期。注意：`--time-field finished` 当前按最后更新时间筛选，
不能作为准确的完成时间查询。

开始/结束时间取自执行记录，最近触发时间不等于开始时间。详情和 watch 默认补查最新执行时间，
可用 `--with-times=false` 跳过；时间缺失显示 `-`。JSON/YAML/NDJSON 不补查时间。
“有未结束分片”为“否”不代表全部成功，也可能尚无分片。

`watch` 超时只结束观察，不停止任务；脚本读取可使用 `-o ndjson`，不接受 `--json`。
批量进度最多指定 100 个分片，只返回有权查看的活动分片。
日志默认 100 行、最多 200 行；继续读取同次执行的日志需传返回的 `--attempt` 和 `--cursor`。

## 创建任务

```bash
dmctl task create --name '目录同步' --source 'src:data/' --destination 'dst:backup/' \
  --filter-type dir_list --path a/ --path b/ --yes
dmctl task create --type insight --name '数据洞察' --source 'src:data/' --yes
dmctl task create --file task.yaml --yes
```

任务名称（`--name` 或配置文件中的 `name`）最多 64 个字符，按 Unicode 码点计数。
源端、目标端使用 `Remote名称:路径`。任务配置在创建时指定。

`task.yaml` 示例（最大 1 MiB，不能与同一请求的字段 flag 混用）：

```yaml
name: 每日同步
source_fs: src:data/
destination_fs: dst:backup/
filter_type: all
priority: 10
schedule: '0 2 * * *'
```

`--schedule` 使用上海时区的五段 cron。`--min-age-days 7` 表示只复制至少 7 天前修改的文件，
不是最近 7 天。`--transfers` 是每个分片同时传输的文件数；`--max-shards-per-worker` 是本任务
在每台 Worker 的并发分片上限，0 表示不增加任务级限制，仍受 Worker 总上限约束。
`--priority` 是调度优先级，整数越大越优先，可为负数；不指定时 sync/insight 为 0，
landing/warmup 为 -1（低），避免批量归档或预热任务挤占 sync 的调度机会。显式传入的值
（包括 0）不会被类型默认值覆盖。
`--dry-run` 会保留到后续重跑和定时执行，并非只预览本次请求。

### 清单上传

```bash
dmctl task create --name '清单同步' --source 'src:data/' --destination 'dst:backup/' \
  --manifest-file paths.txt --list-type file --yes
dmctl task create --name '远端清单同步' --source 'src:data/' --destination 'dst:backup/' \
  --manifest-source 'store:paths.txt' --list-type dir --region aliyun --yes
```

清单每行一个相对源端的文件或目录路径。`--manifest-file` 和 `--manifest-source` 二选一，
均需指定 `--list-type file|dir`；远端清单还需指定读取它的 `--region`。
可与 `--file` 配置组合，但不要在配置中设置 `manifest_mode`。
不能与 `--path`、先列举、差异预检、定时或延迟创建混用。

本地清单须为非空普通文件，小于 10 GiB（需预留 64 KiB 表单开销）。
`--timeout` 仅限制清单提交时间，默认 10 分钟、最大 24 小时，不代表后台导入完成。
创建和提交清单分两步：若返回退出码 8，先按输出的任务 ID 查详情，不要重复创建或提交。

## 任务控制与分享

```bash
dmctl task stop --task-id task_123 --yes
dmctl task rerun --task-id task_123 --yes
dmctl task delete --task-id task_123 --yes
dmctl task shard retry --shard-id shard_123 --yes
dmctl task visibility --task-id task_123 --public=true --yes
dmctl task visibility --task-id task_123 --public=false --yes
dmctl task share --task-id task_123 --yes
```

`rerun` 重跑整个任务并保留 ID，清单任务也可能重跑已成功分片；执行、停止或删除中的任务不能重跑。
只重试某个失败或中断分片用 `task shard retry`。

`visibility` 修改公开状态，仅创建人可操作；取消公开不会撤销已有分享链接。
`share` 每次生成新链接，旧链接立即失效；接收人仍需登录且只能读取，不支持匿名访问。
分享读取在任务详情、watch 或分片列表/详情/日志命令中使用 `--share`，不要公开分享凭据。

写操作默认要求交互确认，脚本需显式加 `--yes`；非交互环境缺少 `--yes` 时返回
`confirmation_requires_yes`（exit 2）。成功回执可能仅表示请求已受理，执行结果请查详情。
写请求不会自动重试；退出码 8 表示写入结果需要核实，确认服务端状态前不要直接重试。

## Worker、远端存储与区域

```bash
dmctl worker detail --worker-id worker_123
dmctl worker resources --worker-id worker_123
dmctl worker update --worker-id worker_123 --max-shards 8 --yes
dmctl worker disable --worker-id worker_123 --yes
dmctl worker enable --worker-id worker_123 --yes
dmctl worker delete --worker-id worker_123 --yes
dmctl remote list --page 1 --size 10
dmctl remote detail --remote-id remote_123
dmctl remote fs stat --fs archive:data/file.parquet --region aliyun
```

Worker 列表和详情包含 IP、区域、资源池编码、Agent/rclone 版本和调度信息；resources 查看 CPU、内存、磁盘、网络及 rclone 指标。
`disable` 只暂停新分片调度，不停止已有分片。`--max-shards 0` 是继承全局配置，不等于无上限；
展示的有效分片上限为 0 时才表示“无上限”，未返回有效值时显示“未知”。
`update` 修改分片上限、区域或资源池，不改变调度开关；启停调度使用 `enable`、`disable`。
`update --file worker.yaml` 只接受 `max_shards`、`region`、`pool`，不能混用同一请求的字段参数。
`delete` 只删除掉线 Worker 的注册记录，在线 Worker 不能删除；不是卸载 Agent，Agent 恢复连接后可以重新注册。

文件查询的 `--fs` 使用 Remote 名称，`--region` 使用区域编码，不能填资源 ID。
Remote 更新可能整体替换参数、挂载点和白名单，不要把脱敏查询结果直接回写；含密钥的配置文件应设为私有权限。
`remote confirm` 只校验配置，不保存；内置区域不能修改或删除。

任务、分片、Remote 和资源池列表按页查询；Worker、区域及目录浏览接口不分页。
自动化查询优先使用明确 ID、文件路径或一页结果，不通过全量枚举查找资源。

## 资源池（管理员）

```bash
dmctl pool list --page 1 --size 10
dmctl pool detail --pool-id pool_123
dmctl pool create --code biz_a --name '测试资源池' --yes
dmctl pool update --pool-id pool_123 --name '新资源池名称' --yes
dmctl pool members --pool-id pool_123 --member xxxx --yes
dmctl worker update --worker-id worker_123 --pool biz_a --yes
dmctl worker update --worker-id worker_123 --pool default --yes
dmctl pool workers --pool-id pool_123 --worker-id worker_1 --worker-id worker_2 --yes
dmctl pool delete --pool-id pool_123 --yes
```

`--pool-id` 使用资源池 ID；Worker 的 `--pool` 使用编码，创建后不能改编码。
`members`、`workers` **替换完整列表，不是追加**：未列出的成员被移出，未列出的原 Worker 回到默认池；
列出的 Worker 会从其他池移入。清空需显式使用 `--clear`，不能同时指定成员或 Worker。
只调整单台 Worker 用 `worker update --pool`，不影响已有分片。

成员填写实际用户名，每人只能加入一个专属池；专属池资源不足时可使用默认池。
`default` 是内置默认池，详情 ID 为 `builtin:default`，不能重命名、删除或整体设置成员和 Worker。
删除专属池前需清空成员并移走 Worker。Worker 批量分配失败可能部分生效，应先查详情核实。

资源池接口见服务端 `/api/docs` 和 `/openapi.json`；分页列表和详情需部署包含本次接口更新的 Server。

## 日志级别（管理员）

查看和修改 Server 进程的运行时日志级别，无需重启；变更只作用于当前进程，
重启后回落到启动配置（`--debug` / `DATAFLUX_LOG_LEVEL`）。只接受
`debug`、`info`、`warn`、`error`。

```bash
dmctl log-level show
dmctl log-level show -o json
dmctl log-level set --level debug --yes
dmctl log-level set --level info --yes
```

`set` 是写操作：交互终端会要求输入 `yes`，脚本必须加 `--yes`；非交互环境不加会返回
`confirmation_requires_yes`。

命令对应 `GET/PUT /api/admin/log-level`，需要管理员权限。Agent 的本地 admin
（默认 `127.0.0.1:9081`）也有同样的 `GET/PUT /log-level`，dmctl 暂不代管。

## 输出与自检

默认中文表格，详情分区标题独占一行。容量和速率使用 1000 进制单位，缺失值显示 `-`，零值保留。
`-o json` 输出 JSON，`-o yaml` 输出分层缩进的 YAML，均保留原始字段、单位和精度。
`--json` 等同 `-o json`，版本和 watch 的例外见前文。

`dmctl healthcheck` 检查本地配置格式、权限，以及当前环境为 local 时的 `DMCTL_LOCAL_SERVER` 地址；正常时退出 0 且无输出，不检查服务端、Worker 或存储健康。
`dmctl version --meta` 输出离线 CLI 协议元数据，模块名为 `dataflux`、二进制为 `dmctl`，目前未注册。

## 构建与发布

本地构建：

```bash
make dmctl-build
./dist/dmctl/local/dmctl --help
```

准备 Go、已登录的 `webfile`、`curl` 和 `jq`。一条命令打包、校验并发布
Linux/macOS 的 amd64、arm64 以及 Windows amd64 二进制和安装/卸载脚本：

```bash
make dmctl-publish
```

默认版本取当前提交的 Git 标签，自动去掉 `dmctl-` 前缀：标签 `dmctl-v0.1.0` 发布为 `v0.1.0` 并更新 `latest/`。
没有标签时取提交短哈希；存在未提交修改时自动附加 `-dirty`，按临时版本发布。
也可指定临时或正式版本：

```bash
make dmctl-publish VERSION=dev-test.1
make dmctl-publish VERSION=v1.2.3
```

临时版本只发布独立版本目录；正式版本 `v主版本.次版本.补丁版本`（可附加 `+构建标识`）
还会更新 `latest/` 下的各平台二进制、校验文件和安装入口，并要求工作区和构建包均无未提交修改。
已有本地包仅在当前工作区和构建来源均干净、提交一致时复用；否则换一个临时版本号重新构建。
远端同版本不覆盖。
发布失败先检查远端状态，不要直接重试覆盖。
