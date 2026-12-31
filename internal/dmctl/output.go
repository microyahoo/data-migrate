package dmctl

import (
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mattn/go-runewidth"
)

var displayWidthCondition = newDisplayWidthCondition(os.Getenv)

func newDisplayWidthCondition(getenv func(string) string) *runewidth.Condition {
	condition := runewidth.NewCondition()
	if condition.EastAsianWidth {
		return condition
	}
	for _, key := range []string{"LANG", "LANGUAGE"} {
		if isCJKLocale(getenv(key)) {
			condition.EastAsianWidth = true
			break
		}
	}
	return condition
}

func isCJKLocale(value string) bool {
	for _, locale := range strings.Split(strings.ToLower(value), ":") {
		if index := strings.IndexAny(locale, "_-.@"); index >= 0 {
			locale = locale[:index]
		}
		switch locale {
		case "zh", "ja", "ko":
			return true
		}
	}
	return false
}

func displayWidth(value string) int {
	return displayWidthCondition.StringWidth(value)
}

func truncateDisplay(value string, width int, tail string) string {
	return displayWidthCondition.Truncate(value, width, tail)
}

func (app *application) emitIdentity(environment, username, email string, signedIn bool) error {
	identity := record{"environment": environment, "username": username}
	if email = strings.TrimSpace(email); email != "" {
		identity["email"] = email
	}
	if app.format != "" && app.format != "table" {
		return app.emit(identity)
	}
	var data []byte
	if signedIn {
		data = []byte("✓ 登录成功\n")
	}
	width := displayWidth(fieldLabel("username") + ":")
	for _, key := range []string{"environment", "username", "email"} {
		if value, exists := identity[key]; exists {
			label := fieldLabel(key) + ":"
			data = append(data, []byte(label+strings.Repeat(" ", width-displayWidth(label)+2)+tableCell(key, value)+"\n")...)
		}
	}
	return app.writeOutput(data)
}

var fieldLabels = map[string]string{
	"environment": "环境", "username": "用户名", "email": "邮箱", "server": "服务地址", "version": "CLI 版本",
	"server_version": "Server 版本", "current": "当前",
	"id": "ID", "name": "名称", "code": "编码", "status": "状态", "task_type": "任务类型",
	"region": "区域", "scheduling_state": "调度状态", "shard_id": "分片 ID", "worker_id": "工作节点 ID",
	"attempt_id": "执行 ID", "occurred_at": "发生时间", "level": "级别", "stage": "阶段", "message": "消息", "previous": "原级别",
	"error.code": "错误码", "error.user_message": "错误信息", "error.technical_message": "错误详情",
	"full_path": "完整路径", "source_fs": "源路径", "destination_fs": "目标路径", "progress_pct": "进度 (%)",
	"shards_done": "完成分片", "shards_total": "总分片", "bytes_done": "完成字节", "speed": "速度",
	"has_live":   "有未结束分片",
	"run_number": "执行序号", "started_at": "开始时间", "finished_at": "结束时间", "duration_ms": "耗时 (ms)",
	"total": "总数", "page": "页码", "size": "每页条数", "params": "参数",
	"next_cursor": "下一页游标", "truncated": "已截断", "has_more": "还有更多",
	"ip_address": "IP", "connection_state": "连接", "health_state": "健康", "active_shards": "活跃分片",
	"max_shards": "配置分片上限", "effective_max_shards": "分片上限", "agent_version": "Agent 版本",
	"rclone_version": "rclone 版本", "last_seen": "最后心跳", "rc_addr": "RC 地址",
	"owner_display_name": "创建人", "data_source": "数据源", "transfer_scope": "传输范围",
	"share_url": "分享链接", "share_token": "分享凭据",
	"type": "类型", "params.dm_region": "区域", "updated_at": "更新时间", "created_at": "创建时间",
	"built_in": "内置", "display_name": "显示名称", "invalid": "无效",
	"pool": "资源池", "pool_id": "资源池 ID", "pool_member_count": "成员数", "pool_worker_count": "工作节点数",
	"read_only": "只读访问", "is_public": "公开任务", "feishu_notify": "飞书通知",
	"source_remote": "源端存储", "destination_remote": "目标端存储",
	"filter_type": "范围类型", "filter_paths": "所选路径", "filter_paths_count": "路径总数", "list_first_type": "原始范围类型",
	"bw_limit": "分片带宽上限", "transfers": "分片文件传输并发", "checkers": "分片检查并发",
	"multi_thread_streams": "单文件并行流数", "conflict_policy": "同名文件处理策略", "dry_run": "模拟执行",
	"links": "保留符号链接", "list_first_copy": "先列举再传输", "diff_precheck": "差异预检", "pinned_workers": "指定工作节点",
	"priority": "优先级", "max_shards_per_worker": "任务级单工作节点分片上限", "dirs_per_shard": "每分片目录数",
	"files_per_shard": "每分片文件数", "schedule": "定时表达式", "min_age_days": "最小文件年龄 (天)",
	"min_age_date": "文件修改时间上界", "scheduled_start_at": "计划启动时间", "next_run_at": "下次执行时间",
	"shards_running": "运行分片", "shards_failed": "失败分片", "total_files": "文件总数", "files_done": "完成文件数",
	"avg_speed": "平均速度", "shard_bytes_done": "分片累计完成字节", "shard_files_done": "分片累计完成文件数",
	"transferred_bytes": "历史传输字节", "transferred_files": "历史传输文件数", "finished_runs": "历史完成次数",
	"insight_runs": "洞察执行次数", "run_count": "执行记录总数", "latest_run": "最新执行", "last_run_at": "最近触发时间", "phase": "执行阶段",
	"manifest_mode": "清单模式", "manifest_state": "清单生成状态", "manifest_source": "清单来源",
	"manifest_file_name": "清单文件名", "manifest_lines": "清单行数", "manifest_shards": "清单分片数",
	"manifest_produced_shards": "已生成清单分片", "manifest_version": "清单版本", "manifest_storage_fs": "旧版清单存储路径",
	"manifest_commit_marker": "清单提交标记", "manifest_producer_worker_id": "清单生成工作节点",
	"diff_precheck_task_id": "预检子任务 ID", "diff_precheck_missing_path": "预检缺失路径", "diff_precheck_missing_lines": "预检缺失行数",
	"last_error": "最近错误", "error_detail": "错误详情", "error_occurred_at": "错误发生时间",
	"error_worker_id": "错误工作节点 ID", "error_shard_id": "错误分片 ID", "error_attempt_id": "错误执行 ID",
	"task_id": "任务 ID", "retries": "重试次数", "path_prefix": "分片路径", "dest_full_path": "完整目标路径",
	"manifest_path": "清单文件路径", "total_bytes": "预期字节数", "assignment_version": "分配版本",
	"scheduler_epoch": "调度器代次", "agent_epoch": "Agent 代次", "job_id": "传输作业 ID",
	"user_message": "错误说明", "technical_message": "技术详情", "retryable": "可重试",
	"value": "值", "exists": "路径存在", "is_dir": "目录", "entry_type": "类型", "path": "路径",
	"mount_points": "挂载点", "allowed_users": "允许使用的用户", "dm_region": "区域", "sync": "配置下发状态",
	"deadline": "截止时间", "workers": "工作节点", "error": "错误", "state": "日志状态", "expired": "已过期",
	"checks": "检查数", "errors": "错误数", "eta": "预计剩余时间", "total_transfers": "文件总数",
	"created": "已创建", "error_code": "错误码", "mod_time": "修改时间", "size_bytes": "大小",
}

func fieldLabel(field string) string {
	if label, ok := fieldLabels[field]; ok {
		return label
	}
	return cell(field)
}

func columnWidth(column string) int {
	switch column {
	case "name":
		return 32
	case "id", "task_id", "shard_id", "worker_id", "attempt_id":
		return 64
	case "message":
		return 96
	default:
		return 48
	}
}

func tableCell(column string, value any) string {
	if value == nil || value == "" {
		if column == "effective_max_shards" {
			return "未知"
		}
		return "-"
	}
	text := cell(value)
	if strings.HasSuffix(column, "_at") || column == "last_seen" || column == "deadline" {
		if timestamp, err := time.Parse(time.RFC3339Nano, text); err == nil {
			if timestamp.IsZero() {
				return "-"
			}
			return timestamp.Format("2006-01-02 15:04:05Z07:00")
		}
	}
	switch column {
	case "bytes_done", "bytes_total", "total_bytes", "shard_bytes_done", "transferred_bytes", "bytes_done_prev":
		return formatByteCount(text)
	case "speed", "avg_speed":
		return formatByteRate(value)
	case "eta":
		return formatMetricNumber(value, 1, " 秒")
	}
	if column == "current" {
		if value == true {
			return "当前"
		}
		return "-"
	}
	if column == "progress_pct" {
		return text + "%"
	}
	if column == "status" {
		statuses := map[string]string{
			"pending": "待执行", "waiting": "等待中", "importing": "导入中", "running": "运行中",
			"canceling": "停止中", "deleting": "删除中", "completed": "已完成", "failed": "失败", "canceled": "已取消",
			"success": "成功", "succeeded": "成功", "online": "在线", "offline": "离线", "timed_out": "超时", "skipped": "已跳过",
		}
		if label, ok := statuses[text]; ok {
			return label
		}
	}
	if column == "connection_state" || column == "scheduling_state" || column == "health_state" {
		states := map[string]string{
			"connected": "已连接", "disconnected": "已断开", "enabled": "启用", "disabled": "禁用",
			"healthy": "正常", "unhealthy": "异常", "unknown": "未知", "draining": "排空中",
		}
		if label, ok := states[text]; ok {
			return label
		}
	}
	if column == "effective_max_shards" && text == "0" {
		return "无上限"
	}
	if boolean, ok := value.(bool); ok {
		if boolean {
			return "是"
		}
		return "否"
	}
	if column == "task_type" {
		kinds := map[string]string{"sync": "同步", "landing": "落盘", "warmup": "预热", "insight": "洞察"}
		if label, ok := kinds[text]; ok {
			return label
		}
	}
	return text
}

func formatMetricNumber(value any, scale float64, unit string) string {
	number, err := strconv.ParseFloat(cell(value), 64)
	if err != nil || math.IsNaN(number) || math.IsInf(number, 0) {
		return "-"
	}
	text := strconv.FormatFloat(number*scale, 'f', 2, 64)
	return strings.TrimRight(strings.TrimRight(text, "0"), ".") + unit
}

func formatByteRate(value any) string {
	number, err := strconv.ParseFloat(cell(value), 64)
	if err != nil || number < 0 || math.IsNaN(number) || math.IsInf(number, 0) {
		return "-"
	}
	units := []string{"B/s", "KB/s", "MB/s", "GB/s", "TB/s", "PB/s", "EB/s"}
	index := 0
	for math.Round(number*100)/100 >= 1000 && index < len(units)-1 {
		number /= 1000
		index++
	}
	return formatMetricNumber(number, 1, " "+units[index])
}

func formatByteCount(text string) string {
	amount, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return text
	}
	units := []string{"B", "KB", "MB", "GB", "TB", "PB", "EB"}
	unit := 0
	divisor := uint64(1)
	for unit < len(units)-1 && amount/divisor >= 1000 {
		divisor *= 1000
		unit++
	}
	if unit == 0 {
		return strconv.FormatUint(amount, 10) + " B"
	}
	whole := amount / divisor
	fraction := (amount%divisor + divisor/200) / (divisor / 100)
	if fraction == 100 {
		whole++
		fraction = 0
	}
	if whole == 1000 && unit < len(units)-1 {
		whole = 1
		unit++
	}
	number := strconv.FormatUint(whole, 10)
	if fraction != 0 {
		digits := strconv.FormatUint(fraction+100, 10)[1:]
		number += "." + strings.TrimRight(digits, "0")
	}
	return number + " " + units[unit]
}

func humanError(message string) string {
	messages := map[string]string{
		"task_created_manifest_incomplete_do_not_recreate":   "任务已创建，但清单提交未确认成功；请根据输出的任务 ID 查看详情，不要直接重复创建",
		"invalid_environment":                                "环境参数无效；使用 dmctl env list 列出环境，或 dmctl env switch --name local|prod 切换",
		"unsupported_log_level":                              "日志级别只支持 debug、info、warn、error",
		"local_environment_uses_no_login":                    "local 环境默认不启用认证，直接执行命令即可；若该服务端启用了认证，请用 --token",
		"local_authentication_required":                      "local 服务端启用了认证，请用 --token 指定令牌",
		"confirmation_requires_yes":                          "非交互环境需要通过 --yes 确认写操作",
		"invalid_local_server":                               "DMCTL_LOCAL_SERVER 必须是有效的 http/https 地址，且不能指向 prod",
		"level_required":                                     "请通过 --level 指定日志级别（debug、info、warn、error）",
		"conflicting_output_formats":                         "--json 不能与非 JSON 的 --output/-o 格式同时使用",
		"task_id_required":                                   "请通过 --task-id 指定任务 ID",
		"shard_id_required":                                  "请通过 --shard-id 指定分片 ID",
		"worker_id_required":                                 "请通过 --worker-id 指定工作节点 ID",
		"worker_update_fields_required":                      "请指定 --max-shards、--region 或 --pool，或用 --file 提供这些字段",
		"remote_id_required":                                 "请通过 --remote-id 指定远端存储 ID",
		"region_id_required":                                 "请通过 --region-id 指定区域 ID",
		"fs_required":                                        "请通过 --fs 指定 remote:path 格式的远端路径",
		"invalid_owner_filter":                               "创建人姓名不能为空或包含换行，请使用 --owner xxxx",
		"owner_names_unavailable":                            "任务接口未返回创建人姓名映射，无法可靠按姓名筛选；只看自己的任务可使用 --mine",
		"too_many_task_owners":                               "创建人筛选或匹配到的账号过多，请缩小筛选范围",
		"login_required":                                     "尚未登录，请运行 dmctl login",
		"incomplete_credentials":                             "请同时设置 DMCTL_USERNAME 和 DMCTL_PASSWORD，或运行 dmctl login",
		"unauthenticated":                                    "身份验证失败，请重新运行 dmctl login",
		"forbidden":                                          "无权执行此操作",
		"interactive_terminal_required":                      "需要交互式终端；非交互环境请设置 DMCTL_USERNAME 和 DMCTL_PASSWORD",
		"credentials_required":                               "用户名和密码不能为空",
		"output_failed":                                      "无法写入命令输出",
		"invalid_log_export_options":                         "导出需要有效文件名和大于 0、最长 24h 的超时，不能与 --cursor 同用",
		"log_export_required":                                "--export-timeout 仅用于 --export 文件导出",
		"log_export_file_exists":                             "导出文件已存在，请更换文件名；不会覆盖已有文件",
		"log_export_write_failed":                            "无法写入日志导出文件，请检查路径、权限和可用空间",
		"log_export_timeout":                                 "日志导出超时，未完成的文件已删除；可增大 --export-timeout 后重试",
		"invalid_log_cursor":                                 "日志接口返回的分页游标无效或重复，导出已中止",
		"logs_unavailable_see_state":                         "日志不可用，执行可能尚未开始、Agent 离线或日志已过期；请查看分片状态后重试",
		"config_changed":                                     "配置已被其他命令修改，请重试",
		"invalid_flag":                                       "命令参数无效，请使用 <命令> --help 查看参数说明",
		"invalid_credentials":                                "用户名或密码错误，或账号不可用，请重新输入；也可检查 DMCTL_USERNAME/DMCTL_PASSWORD",
		"unknown_command":                                    "命令不存在，请使用 dmctl --help 查看可用命令",
		"interrupted":                                        "操作已被中断",
		"local_error":                                        "本地执行出错",
		"not_found":                                          "目标资源不存在或无权查看，请检查 ID 是否正确",
		"network_error":                                      "无法连接服务端，请检查网络、代理和服务地址（dmctl env list）",
		"invalid_filter_type":                                "--filter-type 只支持 all、file_list、dir_list",
		"incomplete_response":                                "服务端响应尚未读取完整，连接已中断",
		"request_timeout":                                    "服务端报告请求超时",
		"response_too_large":                                 "服务端响应超过 CLI 大小上限",
		"unexpected_http_status":                             "服务端返回了异常的 HTTP 状态码",
		"unexpected_no_content":                              "服务端未返回此命令所需的响应内容",
		"invalid_request":                                    "请求构造失败，请检查参数取值",
		"invalid_response":                                   "服务端响应格式无效，请确认 CLI 与 Server 版本匹配",
		"invalid_arguments":                                  "命令不接受位置参数，请使用 <命令> --help 查看用法",
		"invalid_token":                                      "--token 不能为空或包含换行",
		"invalid_output_format":                              "输出格式只支持 table、json、yaml；ndjson 仅供 task watch 使用",
		"watch_requires_table_or_ndjson":                     "task watch 只支持 table 或 ndjson 输出",
		"invalid_watch_duration":                             "--interval 需在 2s–1h 之间，--timeout 需大于 0 且不超过 24h",
		"watch_timeout":                                      "等待超时，任务仍未达到目标状态；可增大 --timeout 后继续观察",
		"invalid_pagination":                                 "--page 从 1 开始且不超过 1000000，--size 范围 1–100",
		"invalid_page_response":                              "服务端返回的分页信息无效，请确认 Server 版本",
		"invalid_task_response":                              "服务端返回的任务数据无效，请确认 CLI 与 Server 版本匹配",
		"invalid_shard_response":                             "服务端返回的分片数据无效，请确认 CLI 与 Server 版本匹配",
		"invalid_logs_response":                              "服务端返回的日志数据无效，请确认 CLI 与 Server 版本匹配",
		"invalid_task_status":                                "任务状态筛选值无效，请使用 dmctl tasks list --help 查看可用状态",
		"invalid_task_type":                                  "任务类型只支持 sync、landing、warmup、insight",
		"invalid_time_field":                                 "--time-field 只支持 created 或 finished",
		"invalid_shard_id":                                   "分片 ID 无效，只能包含字母、数字、点、下划线和短横线",
		"invalid_resource_id":                                "资源 ID 无效，只能包含字母、数字、点、下划线和短横线",
		"invalid_cursor":                                     "--cursor 必须是上次日志响应返回的 next_cursor 原样值",
		"cursor_requires_attempt":                            "使用 --cursor 续读日志时必须同时提供对应的 --attempt",
		"log_attempt_mismatch":                               "日志响应与指定的 --attempt 不一致，请检查执行 ID",
		"log_limit_must_be_1_to_200":                         "--limit 范围 1–200",
		"invalid_upload_timeout":                             "清单上传 --timeout 需大于 0 且不超过 24h",
		"invalid_or_oversized_request":                       "请求字段无效或超过 1 MiB 上限",
		"invalid_input_object":                               "--file 内容必须是单个 JSON/YAML 对象",
		"unsupported_input_field":                            "--file 包含不支持的字段，请使用 <命令> --help 查看可用字段",
		"input_file_must_be_regular":                         "输入必须是普通文件，不能是目录、管道或设备",
		"input_file_must_be_regular_and_at_most_1MiB":        "--file 必须是普通文件且不超过 1 MiB",
		"input_file_unreadable":                              "无法读取输入文件，请检查路径和权限",
		"input_file_unreadable_or_too_large":                 "无法读取输入文件或文件过大",
		"input_cancelled_or_too_long":                        "输入被中断或单行过长",
		"file_list_requires_paths":                           "--filter-type file_list 必须同时用 --path 指定至少一个文件；否则会变成全量同步",
		"filter_type_all_cannot_include_paths":               "--filter-type all 是全量同步，不能与 --path 混用；只同步指定路径请改用 file_list 或 dir_list",
		"filter_type_required_with_paths":                    "使用 --path 时必须同时指定 --filter-type file_list（文件）或 dir_list（目录），否则任务会按全量记录",
		"file_and_payload_flags_are_exclusive":               "--file 不能与同一请求的其他字段参数混用",
		"interactive_and_payload_flags_are_exclusive":        "--interactive 不能与创建参数、--file 或 --yes 混用",
		"fs_and_region_required":                             "请同时提供 --fs 和 --region",
		"pool_id_required":                                   "请通过 --pool-id 指定资源池 ID；默认池详情使用 builtin:default",
		"confirmation_required":                              "写操作已取消；确认执行请重新运行并按提示确认，或使用 --yes",
		"credentials_changed":                                "登录期间环境变量凭据发生变化，请重试",
		"config_durability_unknown":                          "配置已写入但无法确认落盘，请检查磁盘状态后重试",
		"config_lock_timeout":                                "本地配置被其他 dmctl 进程占用，请稍后重试",
		"invalid_config":                                     "本地配置格式无效，请检查 ~/.dmctl/config.yaml 或运行 dmctl healthcheck",
		"unsafe_config_owner":                                "本地配置属主不是当前用户，请检查 ~/.dmctl 目录归属",
		"unsafe_config_permissions":                          "本地配置权限不安全，目录需 0700、文件需 0600",
		"password_input_unavailable":                         "当前终端无法关闭密码回显，请改用 DMCTL_USERNAME/DMCTL_PASSWORD 登录",
		"invalid_token_response":                             "服务端返回的登录令牌无效，请确认 Server 版本与认证配置",
		"invalid_identity_response":                          "服务端返回的身份信息无效，请确认 Server 版本",
		"unsupported_progress_response":                      "服务端返回的进度数据缺少必需字段，请确认 CLI 与 Server 版本匹配",
		"duplicate_remote_param":                             "--param 存在重复的 KEY",
		"param_requires_key_equals_value":                    "--param 需要 KEY=VALUE 格式",
		"remote_config_required":                             "请提供远端配置字段，或使用 --file",
		"remote_fields_cannot_be_null":                       "远端配置字段不能为 null；清空列表请传 []",
		"invalid_remote_field_types":                         "远端配置字段类型无效，请使用 --help 查看字段说明",
		"redacted_remote_config_cannot_be_written":           "详情输出中的密钥已脱敏，不能直接回写；请提供完整参数",
		"region_requires_remote_source":                      "--manifest-source 必须同时指定 --region",
		"remote_manifest_requires_path_and_region":           "远端清单需要 remote:path 格式路径和 --region",
		"list_first_copy_requires_sync":                      "--list-first-copy 仅同步任务支持",
		"manifest_input_required":                            "请通过 --manifest-file 或 --manifest-source 提供清单",
		"choose_manifest_file_or_source_and_list_type":       "请提供 --list-type，并在 --manifest-file 与 --manifest-source 中二选一",
		"manifest_cannot_include_inline_paths":               "上传清单时不能同时使用 --path 内联路径",
		"manifest_conflicts_with_task_mode":                  "清单不能与 --list-first-copy 或 --diff-precheck 同时使用",
		"manifest_filter_type_mismatch":                      "清单类型与 --filter-type 不匹配：文件清单用 file_list，目录清单用 dir_list",
		"manifest_delay_not_supported":                       "上传清单的任务不支持 --delay-hours",
		"manifest_schedule_not_supported":                    "上传清单的任务不支持 --schedule 定时执行",
		"schedule_and_delay_hours_are_exclusive":             "--schedule 与 --delay-hours 不能同时使用",
		"manifest_file_changed":                              "清单文件在上传过程中被修改，请重新执行",
		"manifest_form_field_too_large":                      "清单上传表单字段过大",
		"manifest_must_be_nonempty_regular_file_under_10GiB": "清单必须是非空普通文件且不超过 10 GiB",
		"manifest_requires_sync_or_landing_with_file_list_or_dir_list": "清单仅支持同步/落盘任务，且 --filter-type 需为 file_list 或 dir_list",
		"task_is_not_manifest_mode":                                    "该任务不是清单模式，不能上传清单",
		"task_type_mismatch":                                           "任务类型与命令指定不符，请检查 --type",
		"multipart_failed":                                             "清单分块上传失败，请重试",
		"public_flag_required":                                         "请显式指定 --public=true 或 --public=false",
		"provide_1_to_100_shard_ids":                                   "请通过 --shard-id 重复指定 1–100 个分片 ID",
		"write_succeeded_output_failed_do_not_retry":                   "写操作已成功，但结果输出失败；请勿重试，直接查询目标资源确认",
	}
	if text, ok := messages[message]; ok {
		return text
	}
	statusLabels := map[string]string{"failed": "失败", "canceled": "已取消", "interrupted": "已中断"}
	for _, prefix := range []struct{ key, text string }{
		{"write_outcome_unknown_", "写操作结果未知，请勿直接重试；先查询目标资源确认状态"},
		{"request_rejected_http_", "服务端拒绝了请求（HTTP "},
		{"invalid_field_", "参数取值无效："},
		{"field_not_supported_for_", "该任务类型不支持此参数："},
		{"too_many_values_", "参数重复次数超出上限："},
		{"task_status_", "任务已结束且未成功："},
	} {
		suffix, found := strings.CutPrefix(message, prefix.key)
		if !found || suffix == "" {
			continue
		}
		switch prefix.key {
		case "request_rejected_http_":
			return prefix.text + suffix + "），请检查参数或联系管理员"
		case "write_outcome_unknown_":
			return prefix.text + "（" + humanError(suffix) + "）"
		case "task_status_":
			if label, ok := statusLabels[suffix]; ok {
				return prefix.text + label + "，请查看任务详情中的错误信息"
			}
			return prefix.text + suffix + "，请查看任务详情中的错误信息"
		case "field_not_supported_for_":
			// The suffix is "<task kind>_<field>"; the field is what the caller can act on.
			if _, field, split := strings.Cut(suffix, "_"); split && field != "" {
				suffix = field
			}
		}
		return prefix.text + fieldLabel(suffix)
	}
	return message
}
