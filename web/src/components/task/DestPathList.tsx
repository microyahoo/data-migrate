import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { listTaskFilterPaths } from '@/api/tasks'
import { copyToClipboard } from '@/lib/clipboard'
import { destFilePath, joinFsPath, singleFileDestPath, sourceFileLeaf } from '@/lib/task'
import { Pager } from '@/components/shared/Pager'
import { toast } from '@/components/shared/Toast'
import { CopyAllIcon, CopyIcon } from '@/components/shared/icons'

const PAGE_SIZE = 100

// DestPathList shows the destination-side path of every transferred file
// (file granularity) for tasks whose file set is known exactly:
// - a single-file source (singleSourceFs), or
// - a pasted file_list (filter paths fetched from the filter-paths endpoint).
// Each row copies its path on click (with a copy icon on the right), and the
// header carries a prominent copy-all button that batches every path.
export function DestPathList({
  taskId,
  destinationFs,
  singleSourceFs,
  total,
  shareToken,
}: {
  taskId: string
  destinationFs: string
  /** Single-file source spec, e.g. "tesrtadadada-copy:/tmp/1.sh"; when set the list has exactly one row. */
  singleSourceFs?: string
  /** Known total in file_list mode; the endpoint response overrides it. */
  total?: number
  shareToken?: string
}) {
  const isSingle = singleSourceFs !== undefined
  const [page, setPage] = useState(1)
  const [copyingAll, setCopyingAll] = useState(false)

  const { data, isLoading, error } = useQuery({
    queryKey: ['task-dest-paths', taskId, page, shareToken],
    queryFn: () => listTaskFilterPaths(taskId, page, PAGE_SIZE, shareToken),
    enabled: !isSingle && !!taskId,
  })

  const totalCount = isSingle ? 1 : (data?.total ?? total ?? 0)
  const totalPages = Math.max(1, Math.ceil(totalCount / PAGE_SIZE))
  const safePage = Math.min(page, totalPages)

  const rows: { display: string; full: string }[] = isSingle
    ? [{
        display: singleFileDestPath(destinationFs, singleSourceFs as string),
        full: singleFileFullDestPath(destinationFs, singleSourceFs as string),
      }]
    : (data?.items ?? []).map((p) => ({ display: destFilePath(destinationFs, p), full: joinFsPath(destinationFs, p) }))

  async function copyOne(path: string) {
    const ok = await copyToClipboard(path)
    toast(ok ? `已复制：${path}` : '复制失败，请手动复制', ok ? 'success' : 'error')
  }

  async function copyAll() {
    if (copyingAll) return
    setCopyingAll(true)
    try {
      const paths = isSingle
        ? rows.map((row) => row.display)
        : (await listTaskFilterPaths(taskId, 1, PAGE_SIZE, shareToken, true)).items
            .map((p) => destFilePath(destinationFs, p))
      if (!paths.length) {
        toast('没有可复制的路径', 'warn')
        return
      }
      const ok = await copyToClipboard(paths.join('\n'))
      toast(ok ? `已复制全部 ${paths.length} 个目标端路径` : '复制失败，请手动复制', ok ? 'success' : 'error')
    } catch {
      toast('获取全部路径失败，请刷新重试', 'error')
    } finally {
      setCopyingAll(false)
    }
  }

  return (
    <div className="overflow-hidden rounded-[var(--radius-card)] border border-border bg-card shadow-[var(--shadow-card)]">
      <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border px-[18px] py-3.5">
        <div className="min-w-0">
          <h2 className="text-[14px] font-semibold text-text">目标端文件路径</h2>
          <p className="mt-0.5 text-[12px] text-text-muted">
            {isSingle
              ? '源端为单个文件 · 点击下方路径复制'
              : `共 ${totalCount.toLocaleString('zh-CN')} 个文件 · 点击路径或复制图标复制单条`}
          </p>
        </div>
        <button
          type="button"
          onClick={copyAll}
          disabled={copyingAll}
          className="inline-flex h-[30px] items-center gap-1.5 rounded-[var(--radius-card)] bg-brand px-3 text-[13px] font-semibold text-card transition-colors hover:bg-brand-hover disabled:opacity-50"
        >
          <CopyAllIcon size={14} />
          {copyingAll ? '复制中…' : '复制全部'}
        </button>
      </div>
      <div className="p-[10px]">
        {isLoading ? (
          <div className="px-2 py-8 text-center text-[13px] text-text-muted">路径加载中…</div>
        ) : error ? (
          <div className="px-2 py-8 text-center text-[13px] text-text-muted">路径加载失败，请刷新重试</div>
        ) : rows.length === 0 ? (
          <div className="px-2 py-8 text-center text-[13px] text-text-muted">暂无可展示的目标路径</div>
        ) : (
          <div className="max-h-[220px] overflow-y-auto">
            {rows.map((row, index) => (
              <button
                key={`${row.display}-${index}`}
                type="button"
                onClick={() => copyOne(row.display)}
                title={row.full}
                className="group flex w-full items-center gap-2 rounded-[var(--radius-control)] px-2 py-1.5 text-left transition-colors hover:bg-surface-sub"
              >
                <span className="min-w-0 flex-1 break-all font-mono text-[13px] text-text-body">{row.display}</span>
                <span className="hidden shrink-0 text-[11px] font-medium text-brand group-hover:inline">点击复制</span>
                <CopyIcon size={14} className="shrink-0 text-text-muted group-hover:text-brand" />
              </button>
            ))}
          </div>
        )}
      </div>
      {!isSingle && (
        <Pager
          page={safePage}
          totalPages={totalPages}
          start={(safePage - 1) * PAGE_SIZE + 1}
          end={Math.min(safePage * PAGE_SIZE, totalCount)}
          total={totalCount}
          onPage={setPage}
        />
      )}
    </div>
  )
}

// singleFileFullDestPath mirrors singleFileDestPath but keeps the remote alias,
// for the row tooltip.
function singleFileFullDestPath(destinationFs: string, sourceFs: string): string {
  return joinFsPath(destinationFs, sourceFileLeaf(sourceFs))
}
