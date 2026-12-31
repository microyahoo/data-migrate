import { useQuery } from '@tanstack/react-query'
import { useEffect, useState } from 'react'
import { listFiles } from '@/api/fs'
import { FileTextIcon, FolderIcon } from './icons'

function joinPath(base: string, name: string) {
  const left = base.replace(/\/+$/, '')
  return left ? `${left}/${name}` : base.startsWith('/') ? `/${name}` : name
}

function crumbs(path: string) {
  if (!path) return []
  return path.split('/').filter(Boolean)
}

/** What the browser lets the user pick.
 *  - 'directory': only directories are selectable.
 *  - 'file': only files are selectable.
 *  - 'both': either one, for callers that accept a single file or a whole tree
 *    (e.g. the sync source, where the backend folds a lone file into a
 *    file_list shard). */
export type FileBrowserKind = 'directory' | 'file' | 'both'

export interface FileBrowserProps {
  open: boolean
  onClose: () => void
  title: string
  fs: string
  region: string
  initialPath?: string
  kind?: FileBrowserKind
  onSelect: (path: string, isDirectory: boolean) => void
}

export function FileBrowser({ open, onClose, title, fs, region, initialPath = '', kind = 'directory', onSelect }: FileBrowserProps) {
  const [current, setCurrent] = useState(initialPath)
  const [search, setSearch] = useState('')

  useEffect(() => {
    if (open) {
      setCurrent(initialPath)
      setSearch('')
    }
  }, [open, initialPath])

  const { data, isLoading, error } = useQuery({
    queryKey: ['file-browser', fs, region, current, search],
    queryFn: () => listFiles(fs, current, region, search),
    enabled: open && !!fs && !!region,
  })

  if (!open) return null

  const dirs = data?.dirs ?? []
  const files = data?.files ?? []
  const truncated = data?.truncated ?? false

  // 'both' lets the caller accept a lone file or a whole tree, so every row
  // gets a "选择" action and the current level stays selectable as a directory.
  const dirSelectable = kind !== 'file'
  const fileSelectable = kind !== 'directory'
  const levelSelectable = dirSelectable

  function navigate(name: string) {
    setSearch('')
    setCurrent((p) => joinPath(p, name))
  }

  function up() {
    setSearch('')
    const parts = current.split('/').filter(Boolean)
    parts.pop()
    setCurrent((current.startsWith('/') ? '/' : '') + parts.join('/'))
  }

  function crumbClick(idx: number) {
    setSearch('')
    const parts = crumbs(current)
    setCurrent((current.startsWith('/') ? '/' : '') + parts.slice(0, idx + 1).join('/'))
  }

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-text/45 p-4" onMouseDown={(e) => { if (e.target === e.currentTarget) onClose() }}>
      <div className="max-h-[80vh] w-full max-w-2xl overflow-hidden rounded-[var(--radius-card)] border border-border-strong bg-card shadow-xl">
        <div className="flex items-center justify-between border-b border-border px-4 py-3">
          <div>
            <div className="text-sm font-semibold text-text">{title}</div>
            <div className="text-[13px] text-text-muted">{fs}</div>
          </div>
          <button type="button" onClick={onClose} className="rounded-[var(--radius-control)] px-2 py-1 text-text-sub hover:bg-surface-sub">✕</button>
        </div>
        <div className="border-b border-border px-4 py-2">
          {/* 面包屑按路径语义排布：分隔符紧贴前后两段，只留 1px 呼吸位。
              之前用 gap-1 在每段之间塞了 4px，而斜杠又紧跟后一段，
              于是“根目录”和斜杠之间出现一段空白，看起来像是路径里多了个空格。 */}
          <div className="flex min-w-0 flex-wrap items-center text-[14px]">
            <button type="button" onClick={() => { setCurrent(''); setSearch('') }} className="shrink-0 text-brand">根目录</button>
            {crumbs(current).map((part, idx) => (
              <span key={`${idx}-${part}`} className="flex min-w-0 items-center">
                <span className="shrink-0 px-px text-text-muted">/</span>
                <button type="button" onClick={() => crumbClick(idx)} className="min-w-0 max-w-[140px] truncate hover:text-brand">{part}</button>
              </span>
            ))}
          </div>
          <div className="mt-2 flex items-center gap-2">
            <input value={search} onChange={(e) => setSearch(e.target.value)} placeholder="搜索当前目录…" className="flex-1 rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[14px]" />
            {current && <button type="button" onClick={up} className="rounded-[var(--radius-control)] border border-border-strong px-2 py-1 text-[14px]">上一级</button>}
            {levelSelectable && (
              <button type="button" onClick={() => onSelect(current, true)} className="rounded-[var(--radius-control)] bg-brand px-2 py-1 text-[14px] text-card">选择当前目录</button>
            )}
          </div>
        </div>
        <div className="max-h-[48vh] overflow-y-auto p-2">
          {isLoading ? (
            <div className="p-8 text-center text-[14px] text-text-muted">加载中…</div>
          ) : error ? (
            <div className="p-8 text-center text-[14px] text-failed">无法读取目录，请检查远端配置和区域工作节点状态</div>
          ) : dirs.length === 0 && files.length === 0 ? (
            <div className="p-8 text-center text-[14px] text-text-muted">暂无内容</div>
          ) : (
            <div className="space-y-1">
              {dirs.map((name) => (
                <div key={name} className="flex items-center justify-between rounded-[var(--radius-control)] px-2 py-1.5 hover:bg-surface-sub">
                  <button type="button" onClick={() => navigate(name)} className="flex min-w-0 flex-1 items-center gap-2 text-left">
                    <FolderIcon className="shrink-0 text-brand" size={15} />
                    <span className="truncate text-[14px] text-text-body">{name}</span>
                  </button>
                  {dirSelectable && <button type="button" onClick={() => onSelect(joinPath(current, name), true)} className="ml-2 rounded-[var(--radius-control)] border border-border-strong px-2 py-0.5 text-[13px] text-text-sub hover:text-brand">选择</button>}
                </div>
              ))}
              {files.map((name) => (
                <div key={name} className="flex items-center justify-between rounded-[var(--radius-control)] px-2 py-1.5 hover:bg-surface-sub">
                  <span className="flex min-w-0 flex-1 items-center gap-2">
                    <FileTextIcon className="shrink-0 text-text-muted" size={15} />
                    <span className="truncate text-[14px] text-text-body">{name}</span>
                  </span>
                  {fileSelectable && <button type="button" onClick={() => onSelect(joinPath(current, name), false)} className="ml-2 rounded-[var(--radius-control)] border border-border-strong px-2 py-0.5 text-[13px] text-text-sub hover:text-brand">选择</button>}
                </div>
              ))}
              {truncated && <div className="px-2 py-1 text-[13px] text-text-muted">结果过多，仅显示前 1000 项，请使用搜索</div>}
            </div>
          )}
        </div>
        <div className="border-t border-border px-4 py-2 text-right">
          <button type="button" onClick={onClose} className="rounded-[var(--radius-control)] border border-border-strong px-3 py-1.5 text-[14px]">关闭</button>
        </div>
      </div>
    </div>
  )
}
