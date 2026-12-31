import { describe, expect, it } from 'vitest'
import { diffManifestSummary, exportColumnNames, exportManifestSummary, manifestSummary } from './insightSummary'
import type { Task } from '@/api/types'

function makeTask(overrides: Partial<Task>): Task {
  return {
    id: 't1',
    name: 'task',
    task_type: 'insight',
    owner: 'alice',
    source_fs: 'localfs:/data',
    destination_fs: '',
    priority: 0,
    status: 'completed',
    shards_total: 0,
    shards_done: 0,
    shards_running: 0,
    shards_failed: 0,
    progress_pct: 0,
    shard_bytes_done: 0,
    shard_files_done: 0,
    avg_speed: 0,
    bw_limit: '',
    transfers: 0,
    conflict_policy: 'newest',
    created_at: '2026-11-30T10:00:00Z',
    ...overrides,
  } as Task
}

describe('exportManifestSummary', () => {
  it('reports a passthrough export without attribute tiles', () => {
    const summary = exportManifestSummary(makeTask({
      insight_kind: 'export',
      list_type: 'all_files',
      source_lines: 81,
      output_path: '/work/inventory.raw.txt',
    }))

    expect(summary.hasAttrs).toBe(false)
    // 直通只有文件数一个指标，没有属性列数、没有 MD5。
    expect(summary.tiles.map((tile) => tile.label)).toEqual(['导出文件数'])
    expect(summary.tiles[0].value).toBe('81')
    expect(summary.passthroughNote).toMatch(/未生成属性清单/)
    // 直通的结果清单就是列举结果本身。
    expect(summary.outputs.map((field) => field.label)).toEqual(['结果清单'])
  })

  it('reports attribute columns and MD5 volume', () => {
    const summary = exportManifestSummary(makeTask({
      insight_kind: 'export',
      list_type: 'all_files',
      source_lines: 120,
      attrs_lines: 118,
      attrs_path: '/work/source-files.attrs.tsv',
      attrs_missing: 2,
      export_attrs: ['Path', 'Size', 'ModifyTime'],
      export_hash: 'md5sum',
      hash_bytes: 4 * 1024 * 1024,
      attrs_download_status: 'ready',
    }))

    expect(summary.hasAttrs).toBe(true)
    const labels = summary.tiles.map((tile) => tile.label)
    expect(labels).toContain('导出文件数')
    expect(labels).toContain('属性列')
    // 数字旁边要能看出具体列名，否则用户不知道拿到的是 path+size 还是六列全选。
    const columnTile = summary.tiles.find((tile) => tile.label === '属性列')
    expect(columnTile?.value).toBe('3')
    expect(columnTile?.hint).toBe('path · size · mtime · md5')
    const columnField = summary.execution.find((field) => field.label === '导出属性')
    expect(columnField?.value).toBe('path · size · mtime · md5')
    expect(labels).toContain('MD5 数据量')
    // 「已过滤」改叫「异常条目」，数字与异常清单文件的行数一致，拆解放 hint。
    const anomalyTile = summary.tiles.find((tile) => tile.label === '异常条目')
    expect(anomalyTile?.value).toBe('2') // attrs_missing 2 + skipped 0 + hash_errors 0
    expect(anomalyTile?.hint).toBe('消失 2')
    // 行数用 attrs_lines（过滤后的真实条数），不是列举数。
    expect(summary.tiles[0].value).toBe('118')
    // 属性清单带下载入口。
    const attrs = summary.outputs.find((field) => field.label === '属性清单')
    expect(attrs?.downloadHref).toBe('t1')
  })

  it('surfaces MD5 failures on the same tile as the volume', () => {
    const summary = exportManifestSummary(makeTask({
      insight_kind: 'export',
      attrs_path: '/work/a.tsv',
      attrs_lines: 5,
      export_hash: 'md5sum',
      hash_bytes: 3 * 1024 * 1024,
      hash_errors: 3,
    }))
    // 数据量与失败数合并成一块：失败时 label 直接说出来，并转成 danger。
    const tile = summary.tiles.find((item) => item.label.startsWith('MD5 数据量'))
    expect(tile?.label).toBe('MD5 数据量 · 3 个失败')
    expect(tile?.tone).toBe('danger')
    expect(tile?.value).toBe('3.0 MiB')
    // 计数与异常清单一致：失败也进异常条目。
    const anomaly = summary.tiles.find((item) => item.label === '异常条目')
    expect(anomaly?.value).toBe('3')
  })

  it('omits listing rows for file_list but keeps the dedup knobs', () => {
    const summary = exportManifestSummary(makeTask({
      insight_kind: 'export',
      list_type: 'file_list',
      attrs_path: '/work/a.tsv',
      attrs_lines: 7,
      sort_parallel: 16,
      sort_memory: '2G',
    }))
    const labels = summary.execution.map((field) => field.label)
    // file_list 没有列举阶段。
    expect(labels).not.toContain('源端列举状态')
    expect(labels).not.toContain('平均列举速度')
    expect(labels).not.toContain('列举时间')
    // 但 sort -u 去重用到排序旋钮，标签要说清是去重。
    expect(labels).toContain('去重排序参数')
  })

  it('hides sort knobs for all_files because it never sorts', () => {
    const summary = exportManifestSummary(makeTask({
      insight_kind: 'export',
      list_type: 'all_files',
      attrs_path: '/work/a.tsv',
      attrs_lines: 7,
      sort_parallel: 32,
      sort_memory: '4G',
      source_lines: 7,
    }))
    const labels = summary.execution.map((field) => field.label)
    expect(labels).not.toContain('排序参数')
    expect(labels).not.toContain('去重排序参数')
    expect(labels).toContain('源端列举状态')
  })

  it('shows an archive error as a warning field', () => {
    const summary = exportManifestSummary(makeTask({
      insight_kind: 'export',
      attrs_path: '/work/a.tsv',
      attrs_lines: 1,
      attrs_download_status: 'failed',
      attrs_download_error: '对象存储桶未配置',
    }))
    const failed = summary.outputs.find((field) => field.label === '归档失败')
    expect(failed?.warning).toBe('对象存储桶未配置')
  })
})

describe('diffManifestSummary', () => {
  it('reports both sides and the copy set', () => {
    const summary = diffManifestSummary(makeTask({
      insight_kind: 'diff',
      list_type: 'all_files',
      source_lines: 500,
      destination_lines: 480,
      difference_lines: 20,
      output_path: '/work/source-minus-destination.txt',
      source_raw_path: '/work/source.raw.txt',
      destination_raw_path: '/work/destination.raw.txt',
      sort_parallel: 32,
      sort_memory: '4G',
    }))

    expect(summary.tiles.map((tile) => tile.value)).toEqual(['500', '480', '20'])
    expect(summary.tiles[2].label).toBe('需拷贝文件数')
    // 差异比对必须排序（comm 要求有序输入）。
    expect(summary.execution.map((field) => field.label)).toContain('排序参数')
    // 两侧的列举结果都要展示。
    expect(summary.outputs.map((field) => field.label)).toEqual([
      '结果清单',
      '源端列举结果',
      '目标端列举结果',
    ])
  })
})

describe('manifestSummary', () => {
  it('dispatches on insight_kind', () => {
    const diff = manifestSummary(makeTask({ insight_kind: 'diff', difference_lines: 3 }))
    expect(diff.tiles.map((tile) => tile.label)).toContain('需拷贝文件数')

    const exported = manifestSummary(makeTask({ insight_kind: 'export', source_lines: 9 }))
    expect(exported.tiles.map((tile) => tile.label)).toContain('导出文件数')
  })
})
describe('artifact location and download state', () => {
	it('tags every artifact with the worker that produced it', () => {
		const summary = exportManifestSummary(makeTask({
			insight_kind: 'export',
			attrs_path: '/work/source-files.attrs.tsv',
			attrs_lines: 3,
			output_path: '/work/source-files.txt',
			source_raw_path: '/work/inventory.raw.txt',
			processor_worker_id: 'node-02',
		}))

		for (const field of summary.outputs) {
			expect(field.node).toBe('node-02')
		}
	})

	it('falls back to the source worker when there is no processor id', () => {
		const summary = exportManifestSummary(makeTask({
			insight_kind: 'export',
			output_path: '/work/source-files.txt',
			source_worker_id: 'node-01',
		}))
		expect(summary.outputs[0].node).toBe('node-01')
	})

	it('explains a missing download link instead of leaving it blank', () => {
		// 对象存储没配：产物只在工作节点上，用户需要知道这一点。
		const unconfigured = exportManifestSummary(makeTask({
			insight_kind: 'export',
			attrs_path: '/work/a.tsv',
			attrs_lines: 1,
			manifest_archive_enabled: false,
			attrs_download_status: '',
		}))
		const attrs = unconfigured.outputs.find((field) => field.label === '属性清单')
		expect(attrs?.downloadHref).toBeUndefined()
		expect(attrs?.notice).toMatch(/未配置对象存储/)

		// Workbook 上传中：等就好，不是配置问题。
		const uploading = exportManifestSummary(makeTask({
			insight_kind: 'export',
			attrs_path: '/work/a.tsv',
			attrs_lines: 1,
			manifest_archive_enabled: true,
			attrs_download_status: 'uploading',
		}))
		expect(uploading.outputs.find((f) => f.label === '属性清单')?.notice).toMatch(/正在上传/)

		// ready：给链接，不再有说明。
		const ready = exportManifestSummary(makeTask({
			insight_kind: 'export',
			attrs_path: '/work/a.tsv',
			attrs_lines: 1,
			manifest_archive_enabled: true,
			attrs_download_status: 'ready',
		}))
		const readyAttrs = ready.outputs.find((f) => f.label === '属性清单')
		expect(readyAttrs?.downloadHref).toBe('t1')
		expect(readyAttrs?.notice).toBeUndefined()
	})

	it('tags diff artifacts with their own side workers', () => {
		const summary = diffManifestSummary(makeTask({
			insight_kind: 'diff',
			output_path: '/work/result.txt',
			source_raw_path: '/work/source.raw.txt',
			destination_raw_path: '/work/destination.raw.txt',
			processor_worker_id: 'node-09',
			source_worker_id: 'node-01',
			destination_worker_id: 'node-05',
		}))
		const byLabel = Object.fromEntries(summary.outputs.map((f) => [f.label, f.node]))
		expect(byLabel['结果清单']).toBe('node-09')
		expect(byLabel['源端列举结果']).toBe('node-01')
		expect(byLabel['目标端列举结果']).toBe('node-05')
	})
})

// A task built from a remote manifest must say WHERE that manifest is. The row
// is rendered from SummaryField.path, so a task with selection_path has to carry
// it there rather than only inline in `value`.
describe('remote manifest source', () => {
  it('exposes the manifest path for a remote-file list', () => {
    const task = {
      id: 'diff_1',
      name: 'copy of a listing',
      status: 'completed',
      insight_kind: 'export',
      list_type: 'file_list',
      selection_source: 'remote_file',
      manifest_fs: 'test:/tmp/work/insight-tasks/diff_0/processor/source-files.txt',
      processor_worker_id: 'w1',
      source_lines: 10,
      attrs_lines: 10,
    } as unknown as Task

    const summary = exportManifestSummary(task)
    const sources = summary.execution.filter((field) => field.label === '清单来源')
    expect(sources).toHaveLength(1)
    expect(sources[0].path).toBe('test:/tmp/work/insight-tasks/diff_0/processor/source-files.txt')
    expect(summary.execution.some((field) => field.label === '清单范围' && field.value === '指定文件列表')).toBe(true)
  })
})

describe('采集速度与校验速度', () => {
  const base = {
    id: 'diff_1',
    name: 'speed',
    status: 'completed',
    insight_kind: 'export',
    list_type: 'all_files',
    export_attrs: ['Path', 'Size'],
    source_lines: 1000,
    source_started_at: '2026-12-03T10:00:00Z',
    source_completed_at: '2026-12-03T10:00:10Z',
    attrs_lines: 1000,
    attrs_started_at: '2026-12-03T10:00:10Z',
    attrs_completed_at: '2026-12-03T10:01:50Z',
    hash_bytes: 104857600,
    attrs_path: '/tmp/work/source-files.attrs.tsv',
  } as unknown as Task

  it('lists, collects and checksums at their own rates', () => {
    const rows = exportManifestSummary(base).execution
    const find = (label: string) => rows.find((row) => row.label === label)?.value

    expect(find('平均列举速度')).toBe('100 文件/秒') // 1000 rows / 10s
    expect(find('平均采集速度')).toBe('10 文件/秒') // 1000 files / 100s
    expect(find('平均校验速度')).toBe('1.0 MiB/s') // 100 MiB / 100s
  })

  it('omits the checksum rate when no checksum was requested', () => {
    const rows = exportManifestSummary({ ...base, hash_bytes: undefined }).execution
    expect(rows.find((row) => row.label === '平均校验速度')).toBeUndefined()
  })

  it('does not print the raw status vocabulary any more', () => {
    const rows = exportManifestSummary(base).execution
    expect(rows.find((row) => row.label === '属性清单状态列')).toBeUndefined()
  })
})

describe('exportColumnNames', () => {
  it('maps the API names to the exact TSV header names', () => {
    expect(exportColumnNames(makeTask({ export_attrs: ['Path', 'Type', 'Size'] }))).toEqual(['path', 'type', 'size'])
    expect(exportColumnNames(makeTask({ export_attrs: ['Path', 'ModifyTime', 'AccessTime', 'ChangeTime'] }))).toEqual([
      'path', 'mtime', 'atime', 'ctime',
    ])
  })

  it('adds md5 only when a checksum was requested', () => {
    expect(exportColumnNames(makeTask({ export_attrs: ['Path'], export_hash: 'md5sum' }))).toEqual(['path', 'md5'])
    expect(exportColumnNames(makeTask({ export_attrs: ['Path'] }))).toEqual(['path'])
  })
})

describe('export headline', () => {
  it('never claims completion while the task is still running', () => {
    const running = exportManifestSummary(makeTask({
      id: 't-run', insight_kind: 'export', status: 'running', insight_stage: 'attributing',
      source_lines: 1000, attrs_path: '/work/a.tsv',
    }))
    expect(running.headline).toBe('进行中')
  })

  it('reports the anomaly count on a finished run', () => {
    const done = exportManifestSummary(makeTask({
      id: 't-done', insight_kind: 'export', status: 'completed',
      source_lines: 1000, attrs_lines: 998, attrs_path: '/work/a.tsv', attrs_missing: 2,
    }))
    expect(done.headline).toBe('已完成，2 个条目需要关注')
  })
})

describe('attribute tiles while the pass is running', () => {
  it('announces the columns from the request before attrs_path exists', () => {
    const running = exportManifestSummary(makeTask({
      id: 't-run', insight_kind: 'export', status: 'running', insight_stage: 'attributing',
      source_lines: 1000, export_attrs: ['Path', 'Size'], export_hash: 'md5sum',
    }))
    expect(running.tiles.map((tile) => tile.label)).toContain('属性列')
    expect(running.passthroughNote).toBeUndefined()
  })

  it('keeps the passthrough note for a task that requested nothing', () => {
    const passthrough = exportManifestSummary(makeTask({
      id: 't-pass', insight_kind: 'export', status: 'running', insight_stage: 'attributing',
      source_lines: 1000, export_attrs: [], export_hash: undefined, list_type: 'dir_list',
    }))
    expect(passthrough.tiles.map((tile) => tile.label)).not.toContain('属性列')
    expect(passthrough.passthroughNote).toMatch(/未生成属性清单/)
  })
})
