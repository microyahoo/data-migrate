import type { WorkerUpgrade } from '@/api/workers'
import type { Worker } from '@/api/types'
import { confirmDialog } from '@/components/shared/ConfirmDialog'

export const upgradeStatus: Record<string, string> = {
  withdrawn: '已撤回', waiting: '等待批次名额', skipped: '跳过（节点、版本或升级状态已变更）',
  queued: '等待投递', running: '升级中', succeeded: '升级成功', rolled_back: '已回滚', failed: '升级失败',
  interrupted: '升级中断', expired: '请求已过期', unknown: '结果待确认', current: '已是目标版本',
}

export function hasAgentUpgrade(worker: Worker) {
  return Boolean(worker.upgrade_available && worker.available_agent_version && worker.agent_capabilities?.includes('agent_upgrade_v1'))
}

export function upgradeProgressLabel(upgrade?: WorkerUpgrade | null) {
  const status = upgrade?.status
  if (status === 'unknown' && upgrade?.awaiting_receipt) return upgradeStatus.unknown
  if (status === 'waiting' || status === 'queued' || status === 'running') return upgradeStatus[status]
}

export function confirmWorkerUpgrade(worker: Worker, target: string, includeRclone = false) {
  const title = includeRclone ? '升级 Agent 和 rclone' : '升级 Agent'
  return confirmDialog({ title, message: includeRclone
      ? `将 ${worker.id} 的 Agent 和 rclone 切换至发布包 ${target}。正在执行的分片会中断并标记为失败，升级完成后请手动重试。升级期间请保持禁止调度并暂停新的清单操作。`
      : `将 ${worker.id} 的 Agent 从 ${worker.agent_version} 切换至 ${target}。正在运行的 rclone 传输会继续。`, confirmText: title })
}
