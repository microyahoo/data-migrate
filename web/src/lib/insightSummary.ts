import type { ExportAttr, Task } from '@/api/types'
import { fmtBytes, fmtCount, fmtDuration, fmtFileSpeed, fmtSpeed, fmtTime } from '@/lib/format'
import { manifestAttrsSpeed, manifestChecksumSpeed, manifestListingSpeed } from '@/lib/insight'

/**
 * 清单任务的展示模型。
 *
 * 存在的理由：详情页原本在 JSX 里用约 40 行 inline 逻辑组装指标块和两个
 * 字段网格，混着 isDiff / attrs_path / export_hash 的各种 if。把它搬到纯函数
 * 里，才有单测可写，也才不会在下次加字段时又往 JSX 里堆分支。
 */

export type StatTone = 'default' | 'info' | 'success' | 'warn' | 'danger'

export interface SummaryTile {
  value: string
  label: string
  tone?: StatTone
  /** 悬停补充说明（原样塞进 title）。数字类指标用它带出明细。 */
  hint?: string
}

export interface SummaryField {
  label: string
  /** 纯文本值。路径类给 path，让渲染层走 PathText。 */
  value?: string
  /** 该字段的路径值，渲染层用 PathText 展示（可折叠 + 复制）。 */
  path?: string
  /** 该路径所在的工作节点。工作节点本地路径无法从浏览器直达，必须标注。 */
  node?: string
  /** 该字段附带的下载地址（属性清单）。 */
  downloadHref?: string
  /** 下载目标：属性清单（默认）还是异常清单。 */
  downloadKind?: 'attrs' | 'issues'
  /** 没有下载链接时的说明。比空白单元格有用：用户能分清「未配置」和「还在传」。 */
  notice?: string
  /** 该字段是警告（归档失败等）。 */
  warning?: string
  /** 渲染层据此挂「展开」按钮，展开后分页拉取内联清单。 */
  expandableSelection?: boolean
}

export interface InsightSummary {
  /** 一句话结论，卡片标题下的一行说明。 */
  headline: string
  /** 结果概览的指标块。 */
  tiles: SummaryTile[]
  /** 产物与下载。 */
  outputs: SummaryField[]
  /** 执行详情（折叠区）。 */
  execution: SummaryField[]
  /** 是否产出了属性清单。false 时指标块显示「直通」徽章。 */
  hasAttrs: boolean
  /** 直通分支的说明，渲染层在产物区显示一行灰字。 */
  passthroughNote?: string
}

const mono = (value?: string) => (value ? value : '—')

/**
 * 是否产出了属性清单。
 *
 * 直通分支不写 attrs.tsv，output_path 指向 inventory.raw.txt；有属性或有 hash
 * 时才会跑采集阶段。用 attrs_path 判断而不是 export_attrs.length，因为
 * 「只勾 Path」也会产出只有 path 列的表。
 */
function hasAttrsArtifact(task: Task): boolean {
  if (task.attrs_path) return true
  // 任务还没结束时 attrs_path 尚未回填（完成时才写），但用户可以据此判断会不会
  // 产出：file_list 永远产出属性清单，其余清单类型要有属性列或 hash 才跑采集。
  const pending = task.status !== 'completed' && task.status !== 'failed' && task.status !== 'canceled'
  if (!pending) return false
  return task.list_type === 'file_list' || Boolean(task.export_attrs?.length) || Boolean(task.export_hash)
}

function timeRange(start?: string, end?: string): string {
  if (!start || !end) return '—'
  return `${fmtTime(start)} 至 ${fmtTime(end)}`
}


/** 结果产物所在的工作节点。导出清单由 processor 产出，差异清单同样。 */
function artifactNode(task: Task): string {
  return task.processor_worker_id || task.source_worker_id || ''
}

/**
 * 属性清单没有下载链接时说明原因。
 *
 * 三种「没有链接」对用户意味着完全不同的事：对象存储没配（改配置才能好）、
 * 正在上传（等）、上传失败（看错误）。留空会让用户以为是页面没加载完。
 */
function attrsArchiveState(task: Task): { notice?: string; warning?: string } {
  switch (task.attrs_download_status) {
    case 'ready':
      return {}
    case 'uploading':
      return { notice: '正在上传到对象存储' }
    case 'failed':
      // 失败要在下方单独占一行 warning（带原因），不能混进「为什么没有下载
      // 链接」的 notice 里——那会把一条错误读成一条状态说明。
      return { warning: task.attrs_download_error || '属性清单归档失败' }
    default:
      return { notice: task.manifest_archive_enabled === false ? '未配置对象存储，需登录该节点获取' : '尚未归档' }
  }
}

/** 导出清单的摘要。 */
/** TSV 表头名，和产物逐字一致：path status size mtime atime ctime md5。 */
const ATTR_TSV_NAME: Record<ExportAttr, string> = {
  Path: 'path',
  Type: 'type',
  Size: 'size',
  ModifyTime: 'mtime',
  AccessTime: 'atime',
  ChangeTime: 'ctime',
}

/**
 * 属性列的展示名。给「属性列数」那块数字配上具体列名：只有数字时，用户无法判断
 * 自己拿到的是 path+size 还是六列全选，而这个差别决定了怎么解析产物。
 */
export function exportColumnNames(task: Task): string[] {
  const names = (task.export_attrs ?? []).map((attr) => ATTR_TSV_NAME[attr] ?? attr)
  if (task.export_hash) names.push('md5')
  return names
}

export function exportManifestSummary(task: Task): InsightSummary {
  const hasAttrs = hasAttrsArtifact(task)
  const exported = task.attrs_lines ?? task.source_lines ?? 0
  const filtered = (task.attrs_missing ?? 0) + (task.attrs_skipped ?? 0)

  const tiles: SummaryTile[] = [{ value: fmtCount(exported), label: '导出文件数' }]
  const columnNames = exportColumnNames(task)
  if (hasAttrs) {
    const columns = task.export_attrs?.length ?? 0
    if (columns > 0) {
      // 数字仍然是扫读的锚点，列名挂在 tooltip 上，鼠标停一下就知道具体是哪些。
      tiles.push({ value: String(columns), label: '属性列', tone: 'info', hint: columnNames.join(' · ') })
    }
    if (task.export_hash) {
      // 数据量与失败数是同一件事的两面，拆成两块只会挤掉别的指标。
      const hashErrors = task.hash_errors ?? 0
      tiles.push({
        // 0 字节是真实结果（例如全是空文件），fmtBytes 会把它显示成「—」，
        // 那看起来像「没有数据」而不是「读了 0 字节」。
        value: task.hash_bytes ? fmtBytes(task.hash_bytes) : '0 B',
        label: hashErrors > 0 ? `MD5 数据量 · ${fmtCount(hashErrors)} 个失败` : 'MD5 数据量',
        tone: hashErrors > 0 ? 'danger' : 'info',
      })
    }
  }
  // 异常清单文件里的行数 = 消失 + 过滤 + 校验失败。tile 只报「已过滤」会让用户
  // 打开文件后对不上账，所以这里直接报总数，拆解放 hint。
  const anomalies = filtered + (task.hash_errors ?? 0)
  if (anomalies > 0) {
    const breakdown = [
      (task.attrs_missing ?? 0) > 0 ? `消失 ${fmtCount(task.attrs_missing ?? 0)}` : '',
      (task.attrs_skipped ?? 0) > 0 ? `过滤 ${fmtCount(task.attrs_skipped ?? 0)}` : '',
      (task.hash_errors ?? 0) > 0 ? `校验失败 ${fmtCount(task.hash_errors ?? 0)}` : '',
    ].filter(Boolean).join(' · ')
    tiles.push({ value: fmtCount(anomalies), label: '异常条目', tone: 'warn', hint: breakdown })
  }

  const node = artifactNode(task)
  const outputs: SummaryField[] = [{ label: '结果清单', path: task.output_path, node }]
  if (hasAttrs) {
    const archive = attrsArchiveState(task)
    outputs.push({
      label: '属性清单',
      path: task.attrs_path,
      node,
      downloadHref: task.attrs_download_status === 'ready' ? task.id : undefined,
      notice: archive.notice,
    })
  }
  if (task.source_raw_path) outputs.push({ label: '列举结果', path: task.source_raw_path, node })
  // 一份异常清单回答「这次跑完，哪些条目需要我看一眼」：没产出文件的（missing /
  // non_regular / stat_failed / outside_root）和产出了文件但校验失败
  // （checksum_unstable / checksum_changed / read_failed）都在这一个 TSV 里。
  // 之前拆成「属性清单的 md5 列」+「缺失条目」两处，用户得同时开两个才知道这次
  // 既有校验失败又有被过滤的条目。
  if (anomalies > 0 && task.attrs_issues_path) {
    outputs.push({
      label: '异常清单',
      path: task.attrs_issues_path,
      node,
      // 归档完成后给下载入口；没有就说明原因，别让人对着一个死链接猜。
      downloadHref: task.attrs_issues_status === 'ready' ? task.id : undefined,
      downloadKind: 'issues' as const,
      notice:
        task.attrs_issues_status === 'failed'
          ? task.attrs_issues_error || '异常清单归档失败'
          : task.attrs_issues_status === 'uploading'
            ? '正在上传到对象存储'
            : '每行 path / reason / detail',
    })
  }
  const archiveWarning = attrsArchiveState(task).warning
  if (archiveWarning) {
    outputs.push({ label: '归档失败', warning: archiveWarning })
  }

  const listed = task.list_type !== 'file_list'
  const execution: SummaryField[] = []
  if (listed) {
    execution.push({ label: '源端列举状态', value: task.source_status || '—' })
    execution.push({ label: '列举工作节点', value: mono(task.source_worker_id) })
    execution.push({ label: '列举并发', value: String(task.list_concurrency || '—') })
    const speed = manifestListingSpeed(task)
    if (speed > 0) execution.push({ label: '平均列举速度', value: fmtFileSpeed(speed) })
    execution.push({ label: '列举时间', value: timeRange(task.source_started_at, task.source_completed_at) })
  }
  execution.push({ label: '处理工作节点', value: mono(task.processor_worker_id) })
  execution.push(...selectionFields(task))
  // file_list 走 materialize 阶段的 sort -u 去重，排序旋钮确实被用到，
  // 但语义是去重不是排序；all_files / dir_list 两者都不跑，记录里的值只是
  // 创建请求的默认值。
  if (!listed && task.sort_parallel) {
    execution.push({
      label: '去重排序参数',
      value: `${task.sort_parallel} 并发 / ${task.sort_memory || '—'}`,
    })
  }
  if (hasAttrs) {
    if (columnNames.length > 0) execution.push({ label: '导出属性', value: columnNames.join(' · ') })
    execution.push({ label: '属性采集时间', value: timeRange(task.attrs_started_at, task.attrs_completed_at) })
    const attrsSpeed = manifestAttrsSpeed(task)
    if (attrsSpeed > 0) execution.push({ label: '平均采集速度', value: fmtFileSpeed(attrsSpeed) })
    const checksumSpeed = manifestChecksumSpeed(task)
    if (checksumSpeed > 0) execution.push({ label: '平均校验速度', value: fmtSpeed(checksumSpeed) })
  }

  // headline 说结论，数字在 tiles 里。以前它把「12,345 个文件」和下面第一块重复
  // 了一遍，读者要在两处确认同一个数。
  // 总耗时：详情页第一屏只留「跑在哪、跑了多久、范围是什么」，耗时从任务开始
  // 算到结束（未结束就算到现在）。
  const startedMs = Date.parse(String(task.started_at ?? task.created_at ?? ''))
  if (Number.isFinite(startedMs)) {
    const finished = task.completed_at ?? task.attrs_completed_at ?? task.source_completed_at
    const until = finished ? Date.parse(String(finished)) : Date.now()
    execution.push({ label: '总耗时', value: fmtDuration(until - startedMs) })
  }

  const headline = (() => {
    // 结果卡片在任务还没结束时就渲染了（产物路径已经存在、部分计数也有用），
    // 所以 headline 必须跟着状态走：一行「已完成」配着一个还在跑的任务是错的。
    const attention = anomalies > 0 ? `，${fmtCount(anomalies)} 个条目需要关注` : ''
    switch (task.status) {
      case 'completed':
        return hasAttrs ? `已完成${attention}` : `已完成（未采集属性）${attention}`
      case 'failed':
        return `已失败${attention}`
      case 'canceled':
        return `已取消${attention}`
      default:
        return `进行中${attention}`
    }
  })()

  return {
    headline,
    tiles,
    outputs,
    execution,
    hasAttrs,
    passthroughNote: hasAttrs
      ? undefined
      : `未生成属性清单：创建时未选择属性列，结果就是文件路径清单本身。`,
  }
}

// selectionFields describes where the candidate list came from, in the same terms
// the create form offers. The pasted content itself is never inlined here -- it
// can be 200k lines; the detail card renders an expand button that pages it in.
export function selectionFields(task: Task): SummaryField[] {
  if (task.selection_source === 'inline') {
    const count = task.selection_path_count ?? 0
    return [
      { label: '清单范围', value: '指定文件列表' },
      { label: '清单来源', value: `直接粘贴 · ${fmtCount(count)} 条`, expandableSelection: true },
    ]
  }
  if (task.selection_source === 'remote_file' || task.manifest_fs || task.selection_path) {
    // manifest_fs is the form the user typed (remote:path) and is what the task
    // payload exposes; selection_path is the worker-local name of the same file.
    // Prefer the former, fall back to the latter.
    return [
      { label: '清单范围', value: '指定文件列表' },
      {
        label: '清单来源',
        path: task.manifest_fs || task.selection_path,
        node: task.processor_worker_id,
      },
    ]
  }
  return [
    { label: '清单范围', value: '全部文件' },
    { label: '清单来源', value: '源端列举' },
  ]
}

/** 差异清单的摘要。 */
export function diffManifestSummary(task: Task): InsightSummary {
  const tiles: SummaryTile[] = [
    { value: fmtCount(task.source_lines || 0), label: '源端文件数' },
    { value: fmtCount(task.destination_lines || 0), label: '目标端文件数' },
    {
      value: fmtCount(task.difference_lines || 0),
      label: '需拷贝文件数',
      tone: task.status === 'failed' ? 'danger' : 'info',
    },
  ]

  const outputs: SummaryField[] = [
    { label: '结果清单', path: task.output_path, node: artifactNode(task) },
  ]
  if (task.source_raw_path) {
    outputs.push({ label: '源端列举结果', path: task.source_raw_path, node: task.source_worker_id })
  }
  if (task.destination_raw_path) {
    outputs.push({ label: '目标端列举结果', path: task.destination_raw_path, node: task.destination_worker_id })
  }

  const execution: SummaryField[] = [
    { label: '源端列举状态', value: task.source_status || '—' },
    { label: '目标端列举状态', value: task.destination_status || '—' },
    { label: '源端列举工作节点', value: mono(task.source_worker_id) },
    { label: '目标端列举工作节点', value: mono(task.destination_worker_id) },
    { label: '处理工作节点', value: mono(task.processor_worker_id) },
    { label: '列举并发', value: String(task.list_concurrency || '—') },
  ]
  const speed = manifestListingSpeed(task)
  if (speed > 0) execution.push({ label: '平均列举速度', value: fmtFileSpeed(speed) })
  // 差异比对必须排序：comm 要求两侧输入有序，所以排序旋钮是真的被用到了。
  if (task.sort_parallel) {
    execution.push({ label: '排序参数', value: `${task.sort_parallel} 并发 / ${task.sort_memory || '—'}` })
  }
  execution.push(...selectionFields(task))
  execution.push({ label: '源端列举时间', value: timeRange(task.source_started_at, task.source_completed_at) })
  execution.push({ label: '目标端列举时间', value: timeRange(task.destination_started_at, task.destination_completed_at) })
  if (task.sort_started_at) {
    execution.push({ label: '排序时间', value: timeRange(task.sort_started_at, task.sort_completed_at) })
  }
  if (task.compare_started_at) {
    execution.push({ label: '对比时间', value: timeRange(task.compare_started_at, task.compare_completed_at) })
  }

  return {
    headline: `源端 ${fmtCount(task.source_lines || 0)} 个文件，其中 ${fmtCount(task.difference_lines || 0)} 个需拷贝`,
    tiles,
    outputs,
    execution,
    hasAttrs: false,
  }
}

/** 按任务形态分派。调用方不必自己判断 insight_kind。 */
export function manifestSummary(task: Task): InsightSummary {
  return task.insight_kind === 'diff' ? diffManifestSummary(task) : exportManifestSummary(task)
}