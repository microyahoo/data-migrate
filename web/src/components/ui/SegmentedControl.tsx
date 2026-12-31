import type { ReactNode } from 'react'
import { cn } from '@/lib/utils'

export interface SegmentOption<T extends string> {
  value: T
  label: string
  /** 副标题。给了就把控件渲染成 md 大卡片，没给就是紧凑的 sm 分段。 */
  description?: string
  /** 左侧图标。只有 md 尺寸显示。 */
  icon?: ReactNode
  disabled?: boolean
}

interface SegmentedControlProps<T extends string> {
  options: ReadonlyArray<SegmentOption<T>>
  value: T
  onChange: (value: T) => void
  size?: 'sm' | 'md'
  className?: string
}

/**
 * 单选控件。
 *
 * 创建页原本三组相邻的单选（任务类型 / 列举方式 / 清单来源）用了三种视觉：
 * 一种带 font-medium、一种没有 hover、一种突然变成带图标的大卡片。同一种
 * 交互三种样子，用户会当成三个不同层级。
 *
 * 统一规则：有 description 就是 md（带图标的大卡片），没有就是 sm（紧凑分段）。
 */
export function SegmentedControl<T extends string>({
  options,
  value,
  onChange,
  size = 'sm',
  className,
}: SegmentedControlProps<T>) {
  const md = size === 'md'
  return (
    <div
      role="radiogroup"
      className={cn('grid gap-2', md ? 'grid-cols-1 sm:grid-cols-2 lg:grid-cols-3' : 'flex flex-wrap', className)}
    >
      {options.map((option) => {
        const selected = option.value === value
        return (
          <button
            key={option.value}
            type="button"
            role="radio"
            aria-checked={selected}
            disabled={option.disabled}
            title={option.description}
            onClick={() => onChange(option.value)}
            className={cn(
              'text-left transition-colors',
              'focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--color-brand)]/30',
              'disabled:cursor-not-allowed disabled:opacity-50',
              md
                ? 'inline-flex min-h-[58px] items-start gap-2 rounded-[var(--radius-control)] border px-3 py-2'
                : 'rounded-[var(--radius-control)] border px-3 py-1.5',
              selected
                ? 'border-brand bg-info-bg text-brand'
                : 'border-border-strong bg-card text-text-sub hover:border-[var(--color-text-hint)]',
            )}
          >
            {md && option.icon && <span className="mt-0.5 shrink-0">{option.icon}</span>}
            <span className="min-w-0">
              <span className={cn('block', md ? 'text-[14px] font-medium' : 'text-[14px]')}>{option.label}</span>
              {md && option.description && (
                <span className="mt-0.5 block text-[12px] font-normal leading-5 text-text-muted">
                  {option.description}
                </span>
              )}
            </span>
          </button>
        )
      })}
    </div>
  )
}