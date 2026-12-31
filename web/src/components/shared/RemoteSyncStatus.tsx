import type { Remote } from '@/api/types'

const labels = { running: '同步中', succeeded: '同步成功', failed: '同步失败', timed_out: '同步超时', skipped: '离线跳过' }

export function RemoteSyncStatus({ remote }: { remote: Remote }) {
  const sync = remote.sync
  if (!sync) return <span className="text-text-muted">未记录</span>
  const running = sync.status === 'running'
  const workers = sync.workers ?? []
  const done = workers.filter((w) => w.status !== 'running').length
  const skipped = workers.filter((w) => w.status === 'skipped').length
  const tone = running ? 'text-brand' : sync.status === 'succeeded' ? 'text-success-text' : 'text-danger-text'
  return (
    <div className="w-[136px] whitespace-normal sm:w-auto sm:min-w-[130px]">
      <div role="status" className={`flex items-center gap-1.5 ${tone}`}>
        {running && <span aria-hidden="true" className="h-3.5 w-3.5 shrink-0 animate-spin rounded-full border-2 border-current border-r-transparent" />}
        <span>{labels[sync.status]}{running ? ` ${done}/${workers.length}` : ''}</span>
      </div>
      {skipped > 0 && <div className="text-[12px] text-text-muted">{skipped} 个离线跳过</div>}
      {remote.type === 'local' && <div className="text-[12px] text-text-muted">无需下发配置</div>}
      {remote.type !== 'local' && workers.length === 0 && !running && <div className="text-[12px] text-text-muted">无工作节点，连接后自动同步</div>}
      {workers.length > 0 && (
        <details className="mt-1 text-[12px] text-text-muted">
          <summary className="cursor-pointer">工作节点详情</summary>
          <ul className="mt-1 max-h-48 max-w-[360px] space-y-1 overflow-auto whitespace-normal break-words">
            {workers.map((worker) => <li key={worker.worker_id}>{worker.worker_id}：{labels[worker.status]}{worker.error && ` · ${worker.error}`}</li>)}
          </ul>
        </details>
      )}
    </div>
  )
}
