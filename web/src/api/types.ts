export type WorkerStatus = 'online' | 'offline'

export interface Worker {
  id: string
  rc_addr: string
  status: WorkerStatus
  active_shards: number
  last_seen: string
  scheduling_disabled: boolean
  max_shards: number
  region?: string
  pool?: string
  ip_address?: string
  node_uid?: string
  agent_epoch?: string
  connection_id?: string
  connection_state?: string
  scheduling_state?: string
  health_state?: string
  scheduling_reason?: string
  health_reason?: string
  rclone_instance_id?: string
  metrics_sampled_at?: string
  available_agent_version?: string
  upgrade_available?: boolean
  agent_version?: string
  rclone_version?: string
  agent_protocol_version?: number
  agent_capabilities?: string[]
  local_mount_points?: string[]
  local_mount_checked_at?: string
  local_mount_check_error?: string
  warnings?: string[]
  effective_config_version?: string
  pending_config_version?: string
  resource_summary?: WorkerResourceSummary
  revision?: number
}

export interface WorkerResourceSummary {
  pressure_reasons?: Array<{
    resource: string
    mount_point?: string
    available_bytes?: number
    threshold_bytes?: number
    ratio?: number
    threshold_ratio?: number
  }>
  resource_observation_degradation_reason?: string
  sample_state: 'missing' | 'fresh' | 'aging' | 'stale'
  availability_state: 'complete' | 'partial' | 'unavailable'
  coverage_state: 'insufficient' | 'partial' | 'sufficient' | 'complete'
  pressure_state: 'unknown' | 'normal' | 'high' | 'critical' | 'recovering'
  pressure_recovering_from?: string
  received_at?: string
  sampled_at?: string
  age_seconds?: number
  connected: boolean
  resource_sequence?: number
  environment?: string
  cgroup_mode?: string
  cpu_usage_cores?: number
  rclone_cpu_usage_cores?: number
  cpu_capacity_cores?: number
  cpu_utilization_ratio?: number
  cpu_throttled_ratio?: number
  service_cpu_usage_cores?: number
  service_cpu_capacity_cores?: number
  service_cpu_utilization_ratio?: number
  memory_utilization_ratio?: number
  host_memory_utilization_ratio?: number
  disk_busy_ratio?: number
  network_utilization_ratio?: number
  filesystem_max_used_ratio?: number
  filesystem_min_available_bytes?: number
  host_load1?: number
  host_load5?: number
  host_load15?: number
  collection_error_count: number
  resource_errors?: WorkerResourceError[]
  window_valid_duration_seconds: number
}

export interface WorkerResourceError {
  domain: string
  scope_id?: string
  code: string
  message?: string
}

export interface CollectionStatus {
  state?: string | number
  error_code?: string
  error_message?: string
}

export interface PressureMetrics {
  some_avg10?: number
  full_avg10?: number
  some_stall_microseconds_total?: number
  full_stall_microseconds_total?: number
}

export interface CpuMetrics {
  usage_nanoseconds_total?: number
  capacity_cores?: number
  quota_cores?: number
  throttled_periods_total?: number
  throttled_nanoseconds_total?: number
  pressure?: PressureMetrics
}

export interface MemoryMetrics {
  current_bytes?: number
  working_set_bytes?: number
  limit_bytes?: number
  available_bytes?: number
  total_bytes?: number
  cache_bytes?: number
  oom_total?: number
  pressure?: PressureMetrics
}

export interface ProcessMetrics {
  pid?: number
  cpu_usage_nanoseconds_total?: number
  resident_memory_bytes?: number
  read_bytes_total?: number
  write_bytes_total?: number
  threads?: number
}

export interface ResourceScopeMetrics {
  scope_id?: string
  cpu_status?: CollectionStatus
  cpu?: CpuMetrics
  memory_status?: CollectionStatus
  memory?: MemoryMetrics
  process_status?: CollectionStatus
  process?: ProcessMetrics
}

export interface FilesystemMetrics {
  status?: CollectionStatus
  path?: string
  role?: string
  total_bytes?: number
  available_bytes?: number
  read_only?: boolean
  filesystem_type?: string
  inodes_total?: number
  inodes_available?: number
  mount_source?: string
  mount_options?: string
  mount_point?: string
}

export interface BlockDeviceMetrics {
  status?: CollectionStatus
  device_id?: string
  read_bytes_total?: number
  write_bytes_total?: number
  read_ops_total?: number
  write_ops_total?: number
  io_time_milliseconds_total?: number
}

export interface BlockDeviceRate {
  read_bytes_per_second?: number
  write_bytes_per_second?: number
  read_iops?: number
  write_iops?: number
}

export interface NetworkInterfaceMetrics {
  status?: CollectionStatus
  interface_id?: string
  receive_bytes_total?: number
  transmit_bytes_total?: number
  receive_packets_total?: number
  transmit_packets_total?: number
  receive_errors_total?: number
  transmit_errors_total?: number
  receive_drops_total?: number
  transmit_drops_total?: number
  link_speed_bits_per_second?: number
}

export interface NetworkPacketLossRate {
  receive?: number
  transmit?: number
}

export interface NetworkInterfaceRate {
  receive_bytes_per_second?: number
  transmit_bytes_per_second?: number
  receive_packets_per_second?: number
  transmit_packets_per_second?: number
}

export interface HostLoadMetrics {
  status?: CollectionStatus
  load1?: number
  load5?: number
  load15?: number
}

export interface RcloneInfoMetrics {
  rc_address?: string
  config_file?: string
  log_file?: string
  log_level?: string
  binary?: string
  supervise?: boolean
  transfer_speed_bytes_per_second?: number
  bytes_transferred_total?: number
  transfers_completed_total?: number
  transfers_pending?: number
  transfers_in_progress?: number
  retry_errors?: number
  last_error?: string
}

export interface ResourceSnapshot {
  schema_version?: number
  environment?: string
  cgroup_mode?: string
  topology_generation?: string
  host?: ResourceScopeMetrics
  service_cgroup?: ResourceScopeMetrics
  rclone_process?: ResourceScopeMetrics
  filesystems?: FilesystemMetrics[]
  block_devices?: BlockDeviceMetrics[]
  network_interfaces?: NetworkInterfaceMetrics[]
  collection_errors?: WorkerResourceError[]
  host_load?: HostLoadMetrics
  rclone_info?: RcloneInfoMetrics
}

export interface ResourceDetailsResponse {
  resource_summary?: WorkerResourceSummary
  snapshot?: ResourceSnapshot
  block_device_busy_ratios?: Record<string, number>
  block_device_rates?: Record<string, BlockDeviceRate>
  network_interface_rates?: Record<string, NetworkInterfaceRate>
  network_packet_loss_rates?: Record<string, NetworkPacketLossRate>
}

export type TaskStatus =
  | 'pending'
  | 'importing'
  | 'running'
  | 'canceling'
  | 'deleting'
  | 'completed'
  | 'failed'
  | 'canceled'

export type TaskType = 'sync' | 'landing' | 'warmup' | 'insight'

// One completed execution of a recurring task. Sourced from the server's
// durable observation history, because a task row only keeps the current run's
// counters and each run rebuilds its shards.
//
// The history records outcome and timing but not transfer volume, so this
// deliberately has no file/byte counts.
export interface TaskRun {
  /** 1-based sequence, newest first: 1 is the most recent execution. */
  run_number: number
  status: 'success' | 'failed' | 'canceled' | 'running'
  /** Absent when the run was adopted while already in flight: the real start
   *  time is unknown, so the UI must show a placeholder rather than a date. */
  started_at?: string
  finished_at?: string
  /** Only present when both started_at and finished_at are known. */
  duration_ms?: number
  phase?: string
}

export interface TaskRunsResponse {
  items: TaskRun[]
  total: number
  page: number
  size: number
}

export interface TaskRemoteRef {
  name: string
  type?: string
  region?: string
}

export interface Task {
  monitoring_enabled?: boolean
  id: string
  read_only?: boolean
  task_type?: TaskType
  owner?: string
  owner_display_name?: string
  name: string
  source_fs: string
  destination_fs: string
  /**
   * Display-only hint derived by the server on each read: true when
   * destination_fs currently equals the path the source region's default
   * landing target resolves to. It is not persisted and grants no permission
   * (re-runs always validate destination access). The console hides such a
   * destination until the user explicitly reveals it.
   */
  destination_from_default?: boolean
  // Resolved server-side against the whole remote table, so the endpoints of a
  // published task stay readable even for users who may not use its remotes,
  // and after a remote is deleted. Absent for bare local paths.
  source_remote?: TaskRemoteRef
  destination_remote?: TaskRemoteRef
  bw_limit?: string
  transfers?: number
  checkers?: number
  multi_thread_streams?: number
  conflict_policy?: string
  dry_run?: boolean
  feishu_notify?: boolean
  links?: boolean
  filter_type?: 'all' | 'file_list' | 'dir_list'
  filter_paths?: string[]
  filter_paths_count?: number
  manifest_mode?: boolean
	list_first_copy?: boolean
	list_first_type?: 'all' | 'file_list' | 'dir_list'
	diff_precheck?: boolean
	diff_precheck_task_id?: string
	diff_precheck_missing_path?: string
	diff_precheck_missing_lines?: number
	manifest_storage_fs?: string
	manifest_state?: 'listing' | 'committed' | 'failed' | 'canceled' | 'reverted'
	manifest_produced_shards?: number
	manifest_commit_marker?: string
	manifest_producer_worker_id?: string
  manifest_source?: string
  manifest_file_name?: string
  manifest_download_status?: 'uploading' | 'ready' | 'failed'
  manifest_download_error?: string
  manifest_lines?: number
  manifest_shards?: number
  shards_total?: number
  shards_done?: number
  shards_running?: number
  shards_failed?: number
  shard_bytes_done?: number
  shard_files_done?: number
  total_files?: number
  progress_pct?: number
  priority: number
  max_shards_per_worker?: number
  dirs_per_shard?: number
  files_per_shard?: number
  // Capacity-aware file-list sharding: the server samples the list and picks
  // files_per_shard so each shard carries about the configured target bytes.
  capacity_sharding?: boolean
  status: TaskStatus
  last_error?: string
  bytes_done?: number
  files_done?: number
  avg_speed?: number
  schedule?: string
  min_age_days?: number
  min_age_date?: string
  next_run_at?: string
  last_run_at?: string
  scheduled_start_at?: string
  latest_run?: TaskRun
  run_count?: number
  pinned_workers?: string[]
  error_detail?: Record<string, unknown>
  error_worker_id?: string
  error_shard_id?: string
  error_attempt_id?: string
  error_occurred_at?: string
  created_at: string
  updated_at: string
  finished_at?: string
  share_token?: string
  is_public?: boolean
  insight_kind?: 'capacity' | 'export' | 'diff'
  /**
   * 导出清单的属性列（canonical 序）。
   *
   * 空/缺省 = 不要属性清单：非 file_list 的任务会走直通，`output_path` 直接指向
   * `inventory.raw.txt`，不产出 `attrs.tsv`。显式给 `["Path"]` 才会生成只有 path
   * 一列的表。Path 在非空请求里恒被后端补回。
   */
  export_attrs?: ExportAttr[]
  /** 哈希枚举：'' = 关闭（不读文件内容），'md5sum' = 算 MD5。 */
  export_hash?: ExportHash
  /** 工作节点上 source-files.attrs.tsv 的绝对路径。直通分支为空。 */
  attrs_path?: string
  attrs_lines?: number
  attrs_bytes?: number
  hash_bytes?: number
  hash_errors?: number
  attrs_missing?: number
  attrs_skipped?: number
  /** 远端清单 TXT 在工作节点上的绝对路径（selection_source=remote_file 时）。 */
  selection_path?: string
  selection_fs?: string
  /** 候选清单的来源：all_files 无清单，inline 是粘贴，remote_file 是工作节点上的 TXT。 */
  selection_source?: 'all_files' | 'inline' | 'remote_file'
  /** 异常清单：path + reason + detail（未产出文件 + 校验失败）。 */
  attrs_issues_path?: string
  /** 异常清单的 S3 归档状态；ready 才可下载。 */
  attrs_issues_status?: 'uploading' | 'ready' | 'failed'
  attrs_issues_error?: string
  /** 粘贴清单的条数。内容不随任务返回，走 /api/insight/tasks/{id}/selection 分页拉。 */
  selection_path_count?: number
  /** 属性采集的实时进度：分子。分母是 source_lines；为 0 时无法算百分比。 */
  attrs_rows_done?: number
  /** 已完成的 part 批次数。file_list 没有 source_lines，只有这个能反映进度。 */
  attrs_paths_rows?: number
  attrs_started_at?: string
  attrs_completed_at?: string
  attrs_download_status?: '' | 'uploading' | 'ready' | 'failed'
  attrs_download_error?: string
  /** 服务端是否配置了对象存储。false 时产物只在工作节点上，无在线下载。 */
  manifest_archive_enabled?: boolean
  /** 产出产物的工作节点所属区域。source_region 常为空，这个才是节点真实归属。 */
  processor_worker_region?: string
  insight_stage?: string
  manifest_fs?: string
  list_type?: 'all_files' | 'file_list' | 'dir_list'
  source_region?: string
  destination_region?: string
  source_list_mode?: string
  destination_list_mode?: string
  list_concurrency?: number
  sort_parallel?: number
  sort_memory?: string
  source_status?: string
  destination_status?: string
  source_worker_id?: string
  destination_worker_id?: string
  processor_worker_id?: string
  source_raw_path?: string
  destination_raw_path?: string
  output_path?: string
  source_lines?: number
  destination_lines?: number
  difference_lines?: number
  source_raw_bytes?: number
  destination_raw_bytes?: number
  source_started_at?: string
  source_completed_at?: string
  destination_started_at?: string
  destination_completed_at?: string
  raw_copy_started_at?: string
  raw_copy_completed_at?: string
  raw_copy_skipped?: boolean
  source_missing_path?: string
  source_missing_lines?: number
  sort_started_at?: string
  sort_completed_at?: string
  compare_started_at?: string
  compare_completed_at?: string
  started_at?: string
  completed_at?: string
}

/**
 * 导出清单的属性列。Name / CreationTime 故意不在列表里：Path 已含文件名，
 * 而三套生产存储都不提供 STATX_BTIME。
 */
export type ExportAttr = 'Path' | 'Type' | 'Size' | 'ModifyTime' | 'AccessTime' | 'ChangeTime'

/** 哈希枚举。空串 = 关闭，不读文件内容。 */
export type ExportHash = '' | 'md5sum'

export type InsightTask = Task & {
  task_type: 'insight'
  insight_kind: 'capacity' | 'export' | 'diff'
}

export interface FilterPathsResponse {
  items: string[]
  total: number
  page: number
  size: number
}

export type ShardStatus =
  | 'pending'
  | 'assigned'
  | 'dispatched'
  | 'running'
  | 'unknown'
  | 'succeeded'
  | 'failed'
  | 'canceled'
  | 'interrupted'

export interface Shard {
  id: string
  task_id: string
  path_prefix: string
  paths?: string[]
  dirs?: string[]
  status: ShardStatus
  worker_id?: string
  job_id?: number
  attempt_id?: string
  assignment_version?: number
  scheduler_epoch?: number
  rcd_assignment_held?: boolean
  rcd_resolution_eligible?: boolean
  retries: number
  next_retry_at?: string
  last_error?: string
  bytes_done?: number
  files_done?: number
  avg_speed?: number
  full_path?: string
  dest_full_path?: string
  manifest_path?: string
  error_detail?: Record<string, unknown>
  bytes_done_prev?: number
  files_done_prev?: number
  finished_at?: string
  created_at: string
  updated_at: string
}

/** One rclone parameter default the server offers, from [remote_defaults.*]. */
export interface RemoteDefaultCandidate {
  key: string
  value: string
  label: string
  description?: string
}

export interface RemoteDefaultTypeView {
  /** Effective rclone backend type: a filesystem remote with SFTP on is "sftp". */
  type: string
  candidates: RemoteDefaultCandidate[]
}

export interface RemoteDefaultsResponse {
  types: RemoteDefaultTypeView[]
}

export interface Remote {
  id: string
  name: string
  type: string
  params: Record<string, string>
  mount_points?: string[]
  allowed_users?: string[]
  created_at: string
  updated_at: string
  sync?: RemoteSync
}

export interface RemoteSync {
  id: string
  status: 'running' | 'succeeded' | 'failed' | 'timed_out'
  started_at: string
  deadline: string
  finished_at?: string
  workers: { worker_id: string; status: RemoteSync['status'] | 'skipped'; error?: string }[]
}

export interface RegionLandingTarget {
  remote_id: string
  remote_name: string
  bucket: string
}

export interface RegionItem {
  id: string
  code: string
  name: string
  built_in: boolean
  /** 按 region 的共享清单目录；空表示清单写在 worker_dir。 */
  manifest_dir?: string
  /** 该源端区域的默认归档目标端；仅管理员可见（含远端/桶名）。 */
  landing_target?: RegionLandingTarget
  /** 所有已登录用户可见：该区域是否存在可用的默认归档目标端。 */
  has_landing_target?: boolean
  created_at?: string
  updated_at?: string
  warnings?: string[]
}

export interface PoolItem {
  id: string
  code: string
  name: string
  built_in: boolean
  members: string[]
  worker_ids: string[]
  created_at?: string
  updated_at?: string
}

export interface FsListFilesResponse {
  dirs: string[]
  files: string[]
  truncated: boolean
}

export interface UserInfo {
  username?: string
  display_name?: string
  is_admin?: boolean
  capabilities?: Record<string, boolean>
  capabilities_available?: boolean
  ownership_id?: string
  email?: string
  feishu_enabled?: boolean
  // console_max_shards_per_worker is how many options the console should render
  // for a task's per-worker shard limit. It is not what the caller may set
  // through the API — an admin may set more, but the console offers a fixed list.
  console_max_shards_per_worker?: number
}

export interface ShardListResponse {
  items: Shard[]
  total: number
  page: number
  size: number
  has_live: boolean
  workers?: ShardWorkerOption[]
}

export interface TaskOwnerFacet {
  value: string
  label: string
  count: number
}

export interface TaskListFacets {
  all: number
  status: Record<string, number>
  priority: Record<string, number>
  owners: TaskOwnerFacet[]
  source_region: Record<string, number>
  dest_region: Record<string, number>
  scope: Record<string, number>
  /** Counts per badge flag: scheduled, dry_run, public. A task can count toward several.
   *  Optional so a response from an older server still type-checks. */
  flags?: Record<string, number>
}

export interface TaskPage<T> {
  status_counts?: Record<string, number>
  /** Total matching the filters except status; feeds the status tabs' "All". Present only when requested. */
  status_total?: number
  items: T[]
  total: number
  page: number
  size: number
}

export interface TaskListResponse extends TaskPage<Task> {
  facets: TaskListFacets
}

export interface InsightListResponse extends TaskPage<InsightTask> {
  facets: TaskListFacets
}

export interface ShardWorkerOption {
  id: string
  region?: string
  ip_address?: string
}

export interface ShardLogAttempt {
  attempt_id: string
  attempt_number: number
  worker_id: string
  status: string
  stage?: string
  created_at: string
  updated_at: string
}

export interface ShardLogItem {
  occurred_at: string
  level: string
  stage?: string
  message: string
}

export interface ShardLogsResponse {
  attempts: ShardLogAttempt[]
  attempt_id: string
  items: ShardLogItem[]
  next_cursor?: string
  has_more: boolean
  truncated: boolean
  expired: boolean
  state?: 'not_started' | 'worker_offline' | 'agent_unsupported' | 'timeout' | 'rate_limited' | 'expired' | 'retryable_error' | 'agent_error'
}

export interface TaskErrorHistoryItem {
  event_id?: string
  event_type?: string
  task_id?: string
  shard_id?: string
  attempt_id?: string
  attempt_number?: number
  command_id?: string
  worker_id?: string
  stage?: string
  status?: string
  error?: Record<string, unknown>
  occurred_at?: string
}

export interface TaskErrorHistoryResponse {
  items: TaskErrorHistoryItem[]
  total: number
  page: number
  size: number
}

export interface InsightRun {
  run_at: string
  snapshot_count: number
  bytes_done: number
  files_done: number
}

export interface InsightSnapshot {
  id: string
  task_id: string
  shard_id: string
  path_prefix: string
  bytes_done: number
  files_done: number
  run_at: string
  created_at: string
}

export interface InsightHistoryResponse {
  runs: InsightRun[]
  run_at: string
  items: InsightSnapshot[]
  total: number
  page: number
  size: number
}

export type DiffManifestStatus = 'pending' | 'listing' | 'sorting' | 'comparing' | 'completed' | 'failed' | 'canceling' | 'canceled'

export interface DiffManifestTask {
  id: string
  is_public?: boolean
  read_only?: boolean
  name: string
  source_fs: string
  source_region?: string
  destination_fs?: string
  destination_region?: string
  manifest_fs?: string
  list_type: 'all_files' | 'file_list' | 'dir_list'
  status: DiffManifestStatus
  source_status: string
  destination_status: string
  source_worker_id?: string
  destination_worker_id?: string
  processor_worker_id?: string
  output_path?: string
  source_lines?: number
  destination_lines?: number
  difference_lines?: number
  export_attrs?: ExportAttr[]
  export_hash?: ExportHash
  attrs_path?: string
  attrs_lines?: number
  attrs_bytes?: number
  hash_bytes?: number
  hash_errors?: number
  attrs_missing?: number
  attrs_skipped?: number
  attrs_started_at?: string
  attrs_completed_at?: string
  attrs_download_status?: '' | 'uploading' | 'ready' | 'failed'
  attrs_download_error?: string
  manifest_archive_enabled?: boolean
  processor_worker_region?: string
  last_error?: string
  created_at: string
  updated_at: string
  completed_at?: string
}

export interface FsListDirsResponse {
  dirs: string[]
}
