import type { ReactNode } from 'react'
import { cn } from '@/lib/utils'

interface FieldProps {
  label: string
  value: ReactNode
  /** 等宽显示（路径、ID、工作节点名）。 */
  mono?: boolean
  /** 跨两列，用于长路径。 */
  full?: boolean
  /** 鼠标悬停时的补充说明。 */
  hint?: string
}

/**
 * 一个「标签 + 值」字段。
 *
 * 标签 12px / --color-text-muted（4.7:1 对比度），值 14px / --color-text。
 * 之前标签用 11px + 低对比度灰色，在小字上不达标；12.5px 这种半像素
 * 字号在非 2x 屏会糊，一并弃用。
 */
export function Field({ label, value, mono, full, hint }: FieldProps) {
  return (
    <div className={cn('min-w-0', full && 'sm:col-span-2 lg:col-span-3')}>
      <dt className="text-[12px] font-medium leading-5 text-text-muted" title={hint}>
        {label}
      </dt>
      <dd
        className={cn(
          'mt-0.5 break-words text-[14px] font-medium leading-5 text-text',
          mono && 'font-mono text-[13px]',
        )}
      >
        {value}
      </dd>
    </div>
  )
}

const COLS: Record<number, string> = {
  1: 'grid-cols-1',
  2: 'grid-cols-1 sm:grid-cols-2',
  3: 'grid-cols-2 sm:grid-cols-3',
  4: 'grid-cols-2 sm:grid-cols-3 lg:grid-cols-4',
}

interface FieldGridProps {
  /** 宽屏下的列数。默认 3。 */
  cols?: 1 | 2 | 3 | 4
  children: ReactNode
  className?: string
}

/**
 * 字段网格。统一替代详情页里三套实现：InfoRow 的 grid、产出文件的 dl、
 * 执行详情的 dl，它们之前各自用不同的列数和间距。
 */
export function FieldGrid({ cols = 3, children, className }: FieldGridProps) {
  return (
    <dl className={cn('grid gap-x-6 gap-y-4', COLS[cols], className)}>{children}</dl>
  )
}