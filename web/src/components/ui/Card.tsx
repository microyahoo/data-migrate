import type { ReactNode } from 'react'
import { cn } from '@/lib/utils'

interface CardProps {
  /** 卡片主标题。留空则不渲染 header 区。 */
  title?: ReactNode
  /** header 右上的操作区（按钮、徽章等）。 */
  action?: ReactNode
  children: ReactNode
  className?: string
  /** 内容区是否去掉内边距（表格类内容自己控制）。 */
  flush?: boolean
}

/**
 * 页面卡片。带 header 分栏 + 顶部强调线，尺寸与阴影走 @theme 令牌，
 * 改版式时只改 index.css。
 */
export function Card({ title, action, children, className, flush }: CardProps) {
  const hasHeader = title != null || action != null
  return (
    <section
      className={cn(
        'rounded-[var(--radius-card)] border border-border bg-card shadow-[var(--shadow-card)]',
        className,
      )}
    >
      {hasHeader && (
        <header className="flex flex-wrap items-center justify-between gap-3 border-b border-border px-[18px] py-3">
          {title != null && <h2 className="font-serif text-[15px] font-semibold tracking-wide text-text">{title}</h2>}
          {action != null && <div className="flex flex-wrap items-center gap-2">{action}</div>}
        </header>
      )}
      <div className={flush ? '' : 'px-[18px] py-4'}>{children}</div>
    </section>
  )
}
