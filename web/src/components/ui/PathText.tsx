import { useState } from 'react'
import { cn } from '@/lib/utils'

interface PathTextProps {
  path?: string
  /** 显示复制按钮。 */
  copyable?: boolean
  className?: string
}

/**
 * 工作节点上的绝对路径展示。
 *
 * 用户不关心 `/var/lib/dataflux-agent/work/insight-tasks/<id>/processor/`
 * 这层前缀，默认折叠成末段文件名，点击展开全文。这样同一张卡里可以并列
 * 展示四条产物路径而不被撑爆。
 */
export function PathText({ path, copyable, className }: PathTextProps) {
  const [expanded, setExpanded] = useState(false)
  const [copied, setCopied] = useState(false)
  if (!path) return <span className="text-text-hint">—</span>

  const segments = path.split('/')
  const tail = segments[segments.length - 1] || path
  const canCollapse = segments.length > 1 && tail !== path

  const copy = async () => {
    try {
      await navigator.clipboard.writeText(path)
      setCopied(true)
      window.setTimeout(() => setCopied(false), 1500)
    } catch {
      // 剪贴板不可用（非 https / 权限拒绝）时静默降级：路径本身可见可选中。
    }
  }

  return (
    <span className={cn('group inline-flex max-w-full items-baseline gap-1.5', className)}>
      <button
        type="button"
        onClick={() => canCollapse && setExpanded((current) => !current)}
        title={path}
        className={cn(
          'min-w-0 break-all text-left font-mono text-[13px] text-text',
          canCollapse && 'cursor-pointer hover:text-brand',
          !canCollapse && 'cursor-default',
        )}
      >
        {expanded || !canCollapse ? path : tail}
        {canCollapse && !expanded && <span className="ml-1 font-sans text-[12px] text-text-muted">…</span>}
      </button>
      {copyable && (
        <button
          type="button"
          onClick={copy}
          className="shrink-0 rounded-[var(--radius-control)] px-1 text-[12px] text-text-muted opacity-0 transition-opacity hover:text-brand focus-visible:opacity-100 group-hover:opacity-100"
          aria-label={copied ? '已复制' : '复制路径'}
        >
          {copied ? '已复制' : '复制'}
        </button>
      )}
    </span>
  )
}