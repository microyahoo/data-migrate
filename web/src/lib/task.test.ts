import { describe, it, expect } from 'vitest'
import type { Task } from '@/api/types'
import {
  TASK_TYPE_LABEL,
  TASK_STATUS_LABEL,
  DIRECTION_LABEL,
  FILTER_TYPE_LABEL,
  CONFLICT_POLICY_LABEL,
  taskIsActive,
  taskIsTerminal,
  taskIsQueued,
  taskIsScanning,
  taskProgressText,
  taskUsesListScope,
  INLINE_FILTER_PATH_MAX_BYTES,
  INLINE_FILTER_PATH_MAX_LINES,
  inlineFilterPathsExceedLimits,
  isGeneratedManifestSource,
  manifestSourceLabel,
  normalizeInlineFilterPaths,
  splitFsSpec,
  withS3DirectoryMarker,
  joinFsPath,
  sourceFileLeaf,
  destFilePath,
  singleFileDestPath,
  nextCopyTaskName,
  MAX_TASK_NAME_LENGTH,
} from './task'

describe('manifestSourceLabel', () => {
  it('points a dir/file list back at the advanced options filter selection', () => {
    expect(manifestSourceLabel('source listing', 'dir_list')).toBe('高级选项 · 筛选路径（指定目录）')
    expect(manifestSourceLabel('source listing', 'file_list')).toBe('高级选项 · 筛选路径（指定文件）')
  })

  it('says the whole source is listed only for an all-files selection', () => {
    expect(manifestSourceLabel('source listing', 'all')).toBe('高级选项 · 全部文件')
    expect(manifestSourceLabel('source listing', undefined)).toBe('高级选项 · 全部文件')
  })

  it('labels diff precheck and leaves real manifest paths alone', () => {
    expect(manifestSourceLabel('difference precheck')).toBe('高级选项 · 差异预检生成')
    expect(manifestSourceLabel('box:/lists/a.txt', 'dir_list')).toBeUndefined()
    expect(manifestSourceLabel(undefined)).toBeUndefined()
  })

  it('recognises only the generated placeholders', () => {
    expect(isGeneratedManifestSource('source listing')).toBe(true)
    expect(isGeneratedManifestSource('difference precheck')).toBe(true)
    expect(isGeneratedManifestSource('box:/lists/a.txt')).toBe(false)
    expect(isGeneratedManifestSource(undefined)).toBe(false)
  })

  it('treats a scan-generated manifest as generated, not as a remote path', () => {
    expect(isGeneratedManifestSource('scan')).toBe(true)
    expect(manifestSourceLabel('scan')).toBe('源目录过大 · 扫描时自动生成清单')
  })
})

function makeTask(overrides: Partial<Task>): Task {
  return {
    id: 't1',
    name: 'test',
    source_fs: 'a',
    destination_fs: 'b',
    priority: 0,
    status: 'pending',
    created_at: '2026-09-04T00:00:00Z',
    updated_at: '2026-09-04T00:00:00Z',
    ...overrides,
  }
}

describe('task labels', () => {
  it('covers all task types and statuses', () => {
    expect(TASK_TYPE_LABEL.sync).toBe('数据同步')
    expect(TASK_TYPE_LABEL.landing).toBe('数据归档')
    expect(TASK_TYPE_LABEL.warmup).toBe('数据预热')
    expect(TASK_TYPE_LABEL.insight).toBe('数据洞察')
    for (const status of ['pending', 'importing', 'running', 'canceling', 'deleting', 'completed', 'failed', 'canceled'] as const) {
      expect(TASK_STATUS_LABEL[status]).toBeTruthy()
    }
  })
  it('maps directions, filter types and conflict policies', () => {
    expect(DIRECTION_LABEL.a_to_b).toBe('单向（源端 → 目标端）')
    expect(DIRECTION_LABEL.b_to_a).toBe('目标端 → 源端')
    expect(FILTER_TYPE_LABEL.all).toBe('全部文件')
    expect(CONFLICT_POLICY_LABEL.overwrite).toBe('覆盖同名文件')
    expect(CONFLICT_POLICY_LABEL.newest).toBe('保持最新文件')
    expect(CONFLICT_POLICY_LABEL.checksum).toBe('MD5 校验覆盖')
  })
  it('treats every selected file or directory list as list scope', () => {
    expect(taskUsesListScope(makeTask({ filter_type: 'file_list' }))).toBe(true)
    expect(taskUsesListScope(makeTask({ filter_type: 'dir_list' }))).toBe(true)
    expect(taskUsesListScope(makeTask({ filter_type: 'all' }))).toBe(false)
    // Keep the display compatible with historical streamed-manifest rows whose
    // filter_type was not persisted by older Server versions.
    expect(taskUsesListScope(makeTask({ manifest_mode: true }))).toBe(true)
  })
})

describe('inline filter paths', () => {
  it('trims, removes empty lines and deduplicates while measuring UTF-8 bytes', () => {
    const result = normalizeInlineFilterPaths(' a \n\n b\na\n')
    expect(result.paths).toEqual(['a', 'b'])
    expect(result.bytes).toBe(2)
    expect(result.maxPathBytes).toBe(1)
  })

  it('rejects lists beyond the inline limits', () => {
    expect(inlineFilterPathsExceedLimits(Array.from({ length: INLINE_FILTER_PATH_MAX_LINES + 1 }, (_, i) => `p-${i}`))).toBe(true)
    expect(inlineFilterPathsExceedLimits(['x'.repeat(INLINE_FILTER_PATH_MAX_BYTES)])).toBe(true)
  })
})

describe('taskIsActive / taskIsTerminal', () => {
  it('detects active and terminal states', () => {
    expect(taskIsActive(makeTask({ status: 'running' }))).toBe(true)
    expect(taskIsActive(makeTask({ status: 'importing' }))).toBe(true)
    expect(taskIsActive(makeTask({ status: 'canceling' }))).toBe(true)
    expect(taskIsActive(makeTask({ status: 'completed' }))).toBe(false)
    expect(taskIsTerminal(makeTask({ status: 'completed' }))).toBe(true)
    expect(taskIsTerminal(makeTask({ status: 'failed' }))).toBe(true)
    expect(taskIsTerminal(makeTask({ status: 'canceled' }))).toBe(true)
    expect(taskIsTerminal(makeTask({ status: 'running' }))).toBe(false)
    expect(taskIsActive(null)).toBe(false)
    expect(taskIsTerminal(null)).toBe(false)
  })
})

describe('taskIsScanning', () => {
  it('returns true only for running tasks with no shards yet', () => {
    expect(taskIsScanning(makeTask({ status: 'running', shards_total: 0 }))).toBe(true)
    expect(taskIsScanning(makeTask({ status: 'running', shards_total: 3 }))).toBe(false)
    expect(taskIsScanning(makeTask({ status: 'pending', shards_total: 0 }))).toBe(false)
  })
})

describe('taskIsQueued', () => {
  it('returns true only for running task with shards but no progress', () => {
    const base = { status: 'running' as const, shards_total: 5, shards_done: 0, shards_running: 0, shards_failed: 0 }
    expect(taskIsQueued(makeTask(base))).toBe(true)
    expect(taskIsQueued(makeTask({ ...base, shards_total: 0 }))).toBe(false)
    expect(taskIsQueued(makeTask({ ...base, shards_done: 1 }))).toBe(false)
    expect(taskIsQueued(makeTask({ ...base, status: 'pending' }))).toBe(false)
  })
})

describe('taskProgressText', () => {
  it('handles empty tasks and canceling', () => {
    expect(taskProgressText(null)).toBe('')
    expect(taskProgressText(makeTask({ status: 'canceling' }))).toBe('等待工作节点确认…')
    expect(taskProgressText(makeTask({ status: 'importing', shards_total: 0 }))).toBe('导入清单中…')
  })
  it('shows waiting for scheduling when no shard progress', () => {
    const task = makeTask({ status: 'running', shards_total: 3, shards_done: 0, shards_running: 0, shards_failed: 0 })
    expect(taskProgressText(task)).toBe('等待资源调度中…')
  })
  it('combines progress, bytes, files and failures', () => {
    const task = makeTask({
      status: 'running',
      shards_total: 10,
      shards_done: 4,
      shards_running: 2,
      shards_failed: 1,
      shard_bytes_done: 2048,
      shard_files_done: 12,
    })
    const out = taskProgressText(task)
    expect(out).toContain('4/10 分片')
    expect(out).toContain('12 文件')
    expect(out).toContain('1 失败')
  })
})

describe('splitFsSpec', () => {
  it('splits a remote spec and keeps bare local paths intact', () => {
    expect(splitFsSpec('tesrtadadada-copy:/tmp/1.sh')).toEqual({ remote: 'tesrtadadada-copy', path: '/tmp/1.sh' })
    expect(splitFsSpec('/tmp/11/')).toEqual({ remote: '', path: '/tmp/11/' })
    expect(splitFsSpec('')).toEqual({ remote: '', path: '' })
  })
})

describe('withS3DirectoryMarker', () => {
  const remotes = [
    { name: 's3box', type: 's3' },
    { name: 'localbox', type: 'local' },
  ]
  it('marks an S3 directory path after stripping a matching leaf, including alias roots', () => {
    expect(withS3DirectoryMarker('s3box:bucket/usertmp', remotes)).toBe('s3box:bucket/usertmp/')
    expect(withS3DirectoryMarker('s3box:/test-xbw', remotes)).toBe('s3box:/test-xbw/')
  })
  it('leaves existing markers, other remotes and bare local paths unchanged', () => {
    expect(withS3DirectoryMarker('s3box:bucket/usertmp/', remotes)).toBe('s3box:bucket/usertmp/')
    expect(withS3DirectoryMarker('localbox:/tmp', remotes)).toBe('localbox:/tmp')
    expect(withS3DirectoryMarker('/tmp/usertmp', remotes)).toBe('/tmp/usertmp')
    expect(withS3DirectoryMarker('unknown:bucket/usertmp', remotes)).toBe('unknown:bucket/usertmp')
  })
})

describe('joinFsPath', () => {
  it('joins with a single slash and tolerates slashes on both sides', () => {
    expect(joinFsPath('/tmp/11/', '1')).toBe('/tmp/11/1')
    expect(joinFsPath('test/usertmp/test', '/1.sh')).toBe('test/usertmp/test/1.sh')
    expect(joinFsPath('', 'a.txt')).toBe('a.txt')
    expect(joinFsPath('base', '')).toBe('base')
  })
})

describe('sourceFileLeaf', () => {
  it('extracts the file name from a single-file source spec', () => {
    expect(sourceFileLeaf('tesrtadadada-copy:/tmp/1.sh')).toBe('1.sh')
    expect(sourceFileLeaf('remote:file')).toBe('file')
    expect(sourceFileLeaf('/tmp/a/b')).toBe('b')
  })
})

describe('destFilePath', () => {
  it('joins the destination path part (remote alias stripped) with the relative file path', () => {
    expect(destFilePath('store:test/usertmp/test/', '1.sh')).toBe('test/usertmp/test/1.sh')
    expect(destFilePath('test-vepfs:/tmp/11/', '1')).toBe('/tmp/11/1')
    expect(destFilePath('/tmp/11/', '1')).toBe('/tmp/11/1')
  })
  it('handles destinations without trailing slash and bare remotes', () => {
    expect(destFilePath('store:test/x', 'a/b.txt')).toBe('test/x/a/b.txt')
    expect(destFilePath('store:', 'a.txt')).toBe('a.txt')
  })
})

describe('singleFileDestPath', () => {
  it('joins destination path with the source file name', () => {
    expect(singleFileDestPath('store:test/usertmp/test/', 'tesrtadadada-copy:/tmp/1.sh')).toBe('test/usertmp/test/1.sh')
  })
  it('always appends the source file name, even when the destination ends with it', () => {
    expect(singleFileDestPath('remote:/backup/data.jsonl', 'remote:/src/data.jsonl')).toBe('/backup/data.jsonl/data.jsonl')
  })
})

describe('nextCopyTaskName', () => {
  it('makes room for the copy suffix in names at and above the character limit', () => {
    const prefix = '🚀'.repeat(MAX_TASK_NAME_LENGTH - ' 副本'.length)
    const original = '🚀'.repeat(MAX_TASK_NAME_LENGTH)
    expect(nextCopyTaskName(original)).toBe(prefix + ' 副本')
    expect(nextCopyTaskName(original + '超长 副本9')).toBe('🚀'.repeat(MAX_TASK_NAME_LENGTH - ' 副本10'.length) + ' 副本10')
  })

  it('adds the familiar suffix to a name that has never been copied', () => {
    expect(nextCopyTaskName('export')).toBe('export 副本')
    expect(nextCopyTaskName('  vepfs-sz-kk-1025  ')).toBe('vepfs-sz-kk-1025 副本')
  })

  it('bumps the sequence instead of appending another suffix', () => {
    expect(nextCopyTaskName('export 副本')).toBe('export 副本2')
    expect(nextCopyTaskName('export 副本2')).toBe('export 副本3')
    expect(nextCopyTaskName('export 副本9')).toBe('export 副本10')
  })

  it('collapses legacy accumulated suffixes into one numbered suffix', () => {
    expect(nextCopyTaskName('vepfs-sz-kk-1025 副本 副本')).toBe('vepfs-sz-kk-1025 副本3')
    expect(nextCopyTaskName('vepfs-sz-kk-1025 副本 副本 副本')).toBe('vepfs-sz-kk-1025 副本4')
    expect(nextCopyTaskName(`vepfs-sz-kk-1025${' 副本'.repeat(45)}`)).toBe('vepfs-sz-kk-1025 副本46')
  })

  it('keeps names whose 副本 is part of the name, not a copy suffix', () => {
    expect(nextCopyTaskName('备份副本2019')).toBe('备份副本2019 副本')
    expect(nextCopyTaskName('副本清单导出')).toBe('副本清单导出 副本')
  })

  it('treats a loose trailing number as part of the name, not a sequence', () => {
    // "报表 副本 2024" is a name someone typed; 2024 is not a copy count, so it
    // must survive untouched instead of becoming "报表 副本2025".
    expect(nextCopyTaskName('报表 副本 2024')).toBe('报表 副本 2024 副本')
    expect(nextCopyTaskName('export 副本 3')).toBe('export 副本 3 副本')
    // The old pattern allowed whitespace before the digits and rewrote both.
    expect(nextCopyTaskName('报表 副本 2024')).not.toContain('副本2025')
  })

  it('counts the copies behind a mix of numbered and plain markers', () => {
    // "副本2" is the second copy; the bare marker after it is the third.
    expect(nextCopyTaskName('export 副本2 副本')).toBe('export 副本4')
    expect(nextCopyTaskName('export 副本 副本2')).toBe('export 副本4')
    expect(nextCopyTaskName('export 副本2 副本 副本')).toBe('export 副本5')
  })

  it('stays a valid copy name when the sequence is unrepresentably long', () => {
    // Number() would render "副本1e+21" / "副本Infinity"; the name would no
    // longer parse, so fall back to counting markers.
    expect(nextCopyTaskName(`export 副本${'9'.repeat(21)}`)).toBe('export 副本2')
    expect(nextCopyTaskName(`export 副本${'9'.repeat(400)}`)).toBe('export 副本2')
    // 10 nines is 9999999999, still a safe integer, so it parses rather than
    // resetting - the limit is the value, not the digit count.
    expect(nextCopyTaskName(`export 副本${'9'.repeat(10)}`)).toBe('export 副本10000000000')
  })

  it('keeps the produced name parseable, so copying it again advances', () => {
    // The digit-count limit was self-inconsistent: "副本999999999" parsed, but
    // the generated 10-digit "副本1000000000" did not, so the next copy fell
    // back to 副本2 and collided with an existing name.
    const produced = nextCopyTaskName('export 副本999999999')
    expect(produced).toBe('export 副本1000000000')
    expect(nextCopyTaskName(produced)).toBe('export 副本1000000001')

    // Every produced name round-trips through the parser at full range.
    const biggest = `export 副本${Number.MAX_SAFE_INTEGER}`
    expect(Number.isSafeInteger(Number(biggest.match(/副本(\d+)$/u)![1]))).toBe(true)
    expect(nextCopyTaskName(nextCopyTaskName(biggest))).not.toMatch(/e\+|Infinity/u)
  })

  it('handles separators and bare suffixes', () => {
    expect(nextCopyTaskName('export-副本')).toBe('export 副本2')
    expect(nextCopyTaskName('export_副本')).toBe('export 副本2')
    expect(nextCopyTaskName('副本')).toBe('副本2')
    expect(nextCopyTaskName('副本2')).toBe('副本3')
  })

  it('never returns an empty name', () => {
    expect(nextCopyTaskName('')).toBe('副本')
    expect(nextCopyTaskName('   ')).toBe('副本')
  })
})
