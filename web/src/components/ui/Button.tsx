import type { ButtonHTMLAttributes, ReactNode } from 'react'
import { cn } from '@/lib/utils'

export type ButtonVariant = 'primary' | 'secondary' | 'ghost' | 'danger'
export type ButtonSize = 'sm' | 'md'

const VARIANT: Record<ButtonVariant, string> = {
  primary: 'border border-brand bg-brand text-card hover:border-brand-hover hover:bg-brand-hover',
  secondary: 'border border-text-hint bg-card text-text-body hover:border-text-muted hover:bg-surface-sub',
  ghost: 'border border-transparent text-text-sub hover:bg-surface-sub',
  danger: 'border border-danger-border bg-card text-failed hover:bg-danger-bg',
}

const SIZE: Record<ButtonSize, string> = {
  sm: 'px-2.5 py-1 text-[13px]',
  md: 'px-3.5 py-1.5 text-[13px] tracking-wide',
}

interface ButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  variant?: ButtonVariant
  size?: ButtonSize
  children: ReactNode
}

/**
 * 统一按钮。替掉散落各处的 `rounded-[var(--radius-control)] border border-border-strong px-3 py-1.5`。
 *
 * 所有变体都带 focus-visible ring：之前只有部分按钮有，键盘操作时看不到焦点。
 */
export function Button({ variant = 'secondary', size = 'md', className, children, ...rest }: ButtonProps) {
  return (
    <button
      type="button"
      className={cn(
        'inline-flex items-center justify-center gap-1.5 rounded-[var(--radius-control)] font-medium transition-all active:translate-y-px',
        'focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--color-brand)]/30',
        'disabled:cursor-not-allowed disabled:opacity-50',
        VARIANT[variant],
        SIZE[size],
        className,
      )}
      {...rest}
    >
      {children}
    </button>
  )
}
