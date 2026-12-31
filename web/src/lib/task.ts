import type { Remote, Task, TaskStatus, TaskType } from '@/api/types'
import type { TaskProgress } from '@/api/events'

export const TASK_TYPE_LABEL: Record<TaskType, string> = {
  sync: '数据同步',
  landing: '数据归档',
  warmup: '数据预热',
  insight: '数据洞察',
}

export const TASK_STATUS_LABEL: Record<TaskStatus, string> = {
  pending: '等待',
  importing: '导入清单',
  running: '运行中',
  canceling: '取消中',
  deleting: '删除中',
  completed: '已完成',
  failed: '失败',
  canceled: '已取消',
}

export const DIRECTION_LABEL: Record<string, string> = {
  a_to_b: '单向（源端 → 目标端）',
  b_to_a: '目标端 → 源端',
}

export const FILTER_TYPE_LABEL: Record<string, string> = {
  all_files: '全部文件',
  all: '全部文件',
  file_list: '指定文件列表',
  dir_list: '指定目录列表',
}

// The server stores these placeholders in manifest_source when no user manifest
// file exists: list-first copy lists the source itself (all files, or the
// paths pasted at creation), diff precheck derives the list from a diff, and
// a scan writes "scan" when the source root was too large to shard from its
// top-level listing (the Server listed the whole root and split it itself).
// They are not remote paths, so never show them as one or reuse them as one.
export const MANIFEST_SOURCE_LISTING = 'source listing'
export const MANIFEST_SOURCE_DIFF_PRECHECK = 'difference precheck'
// A scan writes this when the source root was too large to shard from its
// top-level listing: the Server listed the whole root and split it itself.
export const MANIFEST_SOURCE_SCAN = 'scan'

export function isGeneratedManifestSource(source?: string): boolean {
  return source === MANIFEST_SOURCE_LISTING || source === MANIFEST_SOURCE_DIFF_PRECHECK || source === MANIFEST_SOURCE_SCAN
}

// manifestSourceLabel explains a generated manifest source in user terms,
// pointing back at the create-page 高级选项 (advanced options) toggle that
// produced it: 源端列举并流式同步 lists only the configured 筛选路径 scope,
// and 差异清单预筛选 derives the list from a source/destination diff. A
// scan-generated manifest has no advanced-options toggle behind it; it is
// labelled separately as produced while scanning an oversized source root.
export function manifestSourceLabel(source: string | undefined, listFirstType?: string): string | undefined {
  if (source === MANIFEST_SOURCE_DIFF_PRECHECK) return '高级选项 · 差异预检生成'
  if (source === MANIFEST_SOURCE_SCAN) return '源目录过大 · 扫描时自动生成清单'
  if (source !== MANIFEST_SOURCE_LISTING) return undefined
  if (!listFirstType || listFirstType === 'all') return '高级选项 · 全部文件'
  return listFirstType === 'dir_list'
    ? '高级选项 · 筛选路径（指定目录）'
    : '高级选项 · 筛选路径（指定文件）'
}

export const INLINE_FILTER_PATH_MAX_LINES = 50_000
export const INLINE_FILTER_PATH_MAX_BYTES = 10 * 1024 * 1024
export const INLINE_FILTER_PATH_MAX_BYTES_PER_LINE = 4 * 1024

const utf8Encoder = new TextEncoder()

export function utf8ByteLength(value: string) {
  return utf8Encoder.encode(value).length
}

export function normalizeInlineFilterPaths(text: string) {
  const seen = new Set<string>()
  const paths: string[] = []
  let bytes = 0
  let maxPathBytes = 0
  for (const raw of text.split('\n')) {
    const path = raw.trim()
    if (!path || seen.has(path)) continue
    seen.add(path)
    paths.push(path)
    const pathBytes = utf8ByteLength(path)
    bytes += pathBytes
    maxPathBytes = Math.max(maxPathBytes, pathBytes)
  }
  return { paths, bytes, maxPathBytes }
}

export function inlineFilterPathsExceedLimits(paths: string[]) {
  if (paths.length > INLINE_FILTER_PATH_MAX_LINES) return true
  let bytes = 0
  for (const path of paths) {
    const pathBytes = utf8ByteLength(path)
    if (pathBytes > INLINE_FILTER_PATH_MAX_BYTES_PER_LINE) return true
    bytes += pathBytes
    if (bytes > INLINE_FILTER_PATH_MAX_BYTES) return true
  }
  return false
}

// The task list's transfer-scope label describes the user's selected path
// scope. `manifest_mode` is an execution/storage detail for streamed manifest
// imports and is false for ordinary pasted file/dir lists.
export function taskUsesListScope(task?: Task | null) {
  return !!task && (
    task.manifest_mode === true ||
    task.filter_type === 'file_list' ||
    task.filter_type === 'dir_list'
  )
}

export const CONFLICT_POLICY_LABEL: Record<string, string> = {
  overwrite: '覆盖同名文件',
  newest: '保持最新文件',
  skip: '跳过同名文件',
  checksum: 'MD5 校验覆盖',
}

export function taskIsActive(task?: Task | null) {
  return !!task && (task.status === 'importing' || task.status === 'running' || task.status === 'canceling')
}

// A running task with no shards yet is still in the control-plane scan phase:
// the server uses the `running` status for scanning before the first shard is
// created. Distinguish this from the queued-for-dispatch phase.
export function taskIsScanning(task?: Task | null) {
  return !!task && task.status === 'running' && (task.shards_total ?? 0) === 0
}

export function taskIsTerminal(task?: Task | null) {
  return !!task && (task.status === 'completed' || task.status === 'failed' || task.status === 'canceled')
}

export function taskIsQueued(task?: Task | null, live?: TaskProgress) {
  if (!task || task.status !== 'running') return false
  if (live && (live.shards_running > 0 || live.shards_done > 0 || live.shards_failed > 0)) return false
  return (
    (task.shards_total ?? 0) > 0 &&
    (task.shards_done ?? 0) === 0 &&
    (task.shards_running ?? 0) === 0 &&
    (task.shards_failed ?? 0) === 0
  )
}

// splitFsSpec splits an rclone fs spec ("remote:path") into its remote alias
// and path part. A bare local path (no colon) yields an empty remote.
export function splitFsSpec(fs: string): { remote: string; path: string } {
  const colon = fs.indexOf(':')
  if (colon <= 0) return { remote: '', path: fs }
  return { remote: fs.slice(0, colon), path: fs.slice(colon + 1) }
}

/** A path resolved to a directory on an S3 remote keeps its trailing slash.
 * An object and a prefix directory can share a name on bucket backends;
 * without the slash rclone resolves the parent path to the object instead of
 * the directory (for example after stripping a matching destination file
 * name). Other remote types and bare local paths have no such ambiguity. */
export function withS3DirectoryMarker(fs: string, remotes: Pick<Remote, 'name' | 'type'>[]): string {
  const { remote, path } = splitFsSpec(fs)
  if (!remote || !path || fs.endsWith('/')) return fs
  return remotes.find((item) => item.name === remote)?.type === 's3' ? `${fs}/` : fs
}

// joinFsPath joins a base path and a relative path with a single "/".
export function joinFsPath(base: string, rel: string): string {
  if (!rel) return base
  if (!base) return rel
  return `${base.replace(/\/+$/, '')}/${rel.replace(/^\/+/, '')}`
}

// sourceFileLeaf extracts the file name from a single-file source fs spec,
// e.g. "tesrtadadada-copy:/tmp/1.sh" -> "1.sh".
export function sourceFileLeaf(fs: string): string {
  const { path } = splitFsSpec(fs)
  const trimmed = path.replace(/\/+$/, '')
  const slash = trimmed.lastIndexOf('/')
  return slash >= 0 ? trimmed.slice(slash + 1) : trimmed
}

// destFilePath computes the destination-side path of one transferred file:
// the destination path (without the remote alias) + the file's relative path.
// This mirrors what users type on the target host / in rclone CLI contexts,
// e.g. destFilePath("store:test/usertmp/test/", "1.sh") -> "test/usertmp/test/1.sh".
export function destFilePath(destinationFs: string, rel: string): string {
  return joinFsPath(splitFsSpec(destinationFs).path, rel)
}

// singleFileDestPath computes the destination-side path for a single-file
// source: the configured destination directory plus the source file name.
export function singleFileDestPath(destinationFs: string, sourceFs: string): string {
  return destFilePath(destinationFs, sourceFileLeaf(sourceFs))
}

export const MAX_TASK_NAME_LENGTH = 64

// Copy naming. The create form pre-fills the name when a task is copied, and
// copying a copy must not keep appending 副本 to an ever longer name. Peel any
// trailing copy markers off the source name and bump the sequence instead:
//
//   "export"           -> "export 副本"    (the first copy keeps the familiar suffix)
//   "export 副本"      -> "export 副本2"
//   "export 副本2"     -> "export 副本3"
//   "export 副本 副本" -> "export 副本3"  (legacy accumulated names are collapsed)
//
// A marker only counts at the end of the name and after a separator, so a name
// that merely contains 副本, such as "备份副本2019", keeps its own text. The
// digits must sit tight against 副本 ("副本2", never "副本 2"), so an ordinary
// trailing number such as "报表 副本 2024" is part of the name, not a sequence.
const TRAILING_COPY_MARKER = /(?:^|[\s_-])副本(\d*)$/u

// A sequence the UI never produced: parse it as "no number" rather than let it
// become "副本1e+21" or "副本Infinity". The test is on the parsed value instead
// of the digit count so that the number written below is always one the next
// copy can read back - a safe integer always renders in plain decimal, while a
// digit-count limit would accept "副本999999999" and then produce the 10-digit
// "副本1000000000", which the limit would reject on the next round.
function parseCopySequence(digits: string): number {
  if (!digits) return 0
  const value = Number(digits)
  return Number.isSafeInteger(value) && value > 0 ? value : 0
}

export function nextCopyTaskName(sourceName: string): string {
  const name = sourceName.trim()
  if (!name) return '副本'
  let base = name
  let markers = 0
  let sequence = 0
  for (;;) {
    const match = TRAILING_COPY_MARKER.exec(base)
    if (!match) break
    markers += 1
    if (sequence === 0) sequence = parseCopySequence(match[1])
    base = base.slice(0, match.index).trim()
  }
  // Count the copies the name already records. A plain marker stands for one
  // copy each, so a legacy "x 副本 副本 副本" continues at "x 副本4". A
  // numbered marker already counts every copy up to that number and does not
  // count itself twice, so "x 副本2" continues at "x 副本3" while
  // "x 副本2 副本" (a numbered copy followed by a bare one) continues at 4.
  //
  // Only the first number peeled off is trusted, because that is the only shape
  // this function writes. A hand-typed "x 副本2 副本3" therefore reads as 3
  // copies plus one marker and continues at 5 rather than 4; no generated name
  // looks like that, and guessing which number the user meant is worse than
  // continuing past both.
  const counted = sequence > 0 ? sequence + markers : markers + 1
  // Keep the invariant that a produced name is itself parseable: fall back to
  // counting markers when the sum would leave the safe-integer range.
  const next = Number.isSafeInteger(counted) ? counted : markers + 1
  const suffix = markers === 0 ? '副本' : `副本${next}`
  if (!base) return suffix
  const prefixLimit = MAX_TASK_NAME_LENGTH - 1 - Array.from(suffix).length
  const prefix = Array.from(base).slice(0, prefixLimit).join('').trimEnd()
  return `${prefix} ${suffix}`
}

export function taskProgressText(task?: Task | null) {
  if (!task) return ''
  if (task.status === 'canceling') return '等待工作节点确认…'
  const total = task.shards_total || 0
  const done = task.shards_done || 0
  const running = task.shards_running || 0
  const failed = task.shards_failed || 0
  const bytes = task.shard_bytes_done || 0
  const files = task.shard_files_done || 0
  if (total === 0) return task.status === 'importing' ? '导入清单中…' : '等待数据…'
  if (done === 0 && running === 0 && failed === 0) return '等待资源调度中…'
  const parts: string[] = []
  parts.push(task.status === 'importing' ? `${done}/${total}+ 分片` : `${done}/${total} 分片`)
  if (bytes) parts.push(`${bytes.toLocaleString('zh-CN')} B`)
  if (files) parts.push(`${files.toLocaleString('zh-CN')} 文件`)
  if (failed) parts.push(`${failed} 失败`)
  if (task.status === 'importing') parts.push('导入中')
  return parts.join(' · ')
}
