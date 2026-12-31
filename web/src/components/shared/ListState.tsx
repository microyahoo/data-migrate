import type { ReactNode } from 'react'
import { WarningIcon } from './icons'

type Props = {
  icon: ReactNode
  title: string
  hint?: string
  action?: ReactNode
  error?: boolean
}

export function ListState({ icon, title, hint, action, error }: Props) {
  return (
    <div role={error ? 'alert' : 'status'} className="flex flex-col items-center gap-2 whitespace-normal px-4 py-9 text-center">
      <span className={`mb-1 grid size-10 place-items-center rounded-full ${error ? 'bg-danger-bg text-failed' : 'bg-surface-sub text-brand'}`}>
        {error ? <WarningIcon size={20} /> : icon}
      </span>
      <p className="max-w-xl break-words text-sm font-medium text-text-sub">{title}</p>
      {hint && <p className="text-xs text-text-muted">{hint}</p>}
      {action && <div className="mt-1 text-[13px] font-medium text-brand hover:underline">{action}</div>}
    </div>
  )
}

export function ListStateRow({ columns, ...props }: Props & { columns: number }) {
  return (
    <tr>
      <td colSpan={columns}>
        <div className="sticky left-0 w-[100cqw] max-w-full">
          <ListState {...props} />
        </div>
      </td>
    </tr>
  )
}
