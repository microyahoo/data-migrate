import { useState, type FormEvent } from 'react'
import { ApiError } from '@/api/client'
import { resolveRCDAssignment, type RCDResolution } from '@/api/tasks'
import type { Shard, Task } from '@/api/types'
import { toast } from '@/components/shared/Toast'

const inputStyle = 'block w-full rounded-[var(--radius-control)] border border-text-hint bg-card px-2 py-1'
const buttonStyle = 'rounded-[var(--radius-control)] border border-text-hint bg-card px-3 py-1 text-sm disabled:opacity-50'

export function RCDResolutionForm({ shard, task, refresh }: { shard: Shard; task: Task; refresh: () => Promise<void> }) {
  const [open, setOpen] = useState(false)
  const [saving, setSaving] = useState(false)
  const stopping = ['canceling', 'canceled', 'deleting'].includes(task.status)
  const allowCancel = stopping || (task.status === 'failed' && task.manifest_state === 'reverted')
  const [disposition, setDisposition] = useState<RCDResolution['disposition']>(stopping ? 'canceled' : 'failed')
  const { attempt_id, assignment_version, scheduler_epoch } = shard
  if (!attempt_id || !assignment_version || !scheduler_epoch ||
      !Number.isSafeInteger(assignment_version) || !Number.isSafeInteger(scheduler_epoch)) return null

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (saving || !attempt_id || !assignment_version || !scheduler_epoch) return
    const data = new FormData(event.currentTarget)
    const evidence = String(data.get('evidence') ?? '').trim()
    const fence = String(data.get('execution_fence') ?? '').trim()
    const bytes = new TextEncoder()
    if (!evidence || !fence || [evidence, fence].some(text => bytes.encode(text).length > 4096)) {
      toast('请填写核验证据，每项最多 4096 字节', 'error')
      return
    }
    const body: RCDResolution = { task_id: shard.task_id, attempt_id, assignment_version, scheduler_epoch, disposition, evidence, execution_fence: fence }
    if (data.has('state_store_lost')) body.state_store_lost = true
    if (disposition === 'succeeded') {
      const counts = ['verified_files', 'verified_bytes'] as const
      for (const name of counts) {
        const value = String(data.get(name) ?? '')
        if (!/^\d+$/.test(value) || !Number.isSafeInteger(Number(value))) {
          toast('请填写可准确表示的非负整数', 'error')
          return
        }
        body[name] = Number(value)
      }
    }
    setSaving(true)
    try {
      await resolveRCDAssignment(shard.id, body)
      setOpen(false)
      toast('核验已记录，原分配配额已释放', 'success')
      await refresh()
    } catch (err) {
      if (err instanceof ApiError && err.status === 409) {
        setOpen(false)
        toast('处置条件已变化，请重新核对分配和任务状态', 'warn')
        await refresh()
      } else {
        toast((err as Error).message, 'error')
      }
    } finally {
      setSaving(false)
    }
  }

  if (!open) return <button type="button" className={buttonStyle + ' mt-3'} onClick={() => setOpen(true)}>核验并处置</button>
  return (
    <form onSubmit={submit} className="mt-3 max-w-2xl space-y-3 rounded-[var(--radius-control)] border border-warn-border bg-card p-4 text-sm">
      <p className="font-semibold">处置已丢失的 rcd 结果</p>
      <p>本次处置将释放工作节点配额。原分配为 {attempt_id}，版本 {assignment_version}，调度代次 {scheduler_epoch}。</p>
      <label className="block">执行隔离证据
        <textarea required name="execution_fence" className={inputStyle} placeholder="记录原作业何时停止写入，以及如何阻止在途命令再次启动。此操作不会停止 rcd。" />
      </label>
      <label><input type="checkbox" name="state_store_lost" /> 已核实原 SQLite 永久丢失，无法补报结果</label>
      <label className="block">核验依据
        <textarea required name="evidence" className={inputStyle} placeholder="记录目标文件的核对结果；Move 还须核对源端剩余文件。" />
      </label>
      <label className="block">处置结果
        <select className={inputStyle} value={disposition} onChange={e => setDisposition(e.target.value as RCDResolution['disposition'])}>
          {!stopping && <option value="failed">失败</option>}
          {!stopping && !task.dry_run && task.task_type !== 'insight' && <option value="succeeded">已核实传输完成</option>}
          {allowCancel && <option value="canceled">已取消</option>}
        </select>
      </label>
      {disposition === 'succeeded' && <div className="grid grid-cols-2 gap-3">
        <label>已核实文件数<input className={inputStyle} required inputMode="numeric" pattern="[0-9]+" name="verified_files" /></label>
        <label>已核实字节数<input className={inputStyle} required inputMode="numeric" pattern="[0-9]+" name="verified_bytes" /></label>
      </div>}
      <div className="flex gap-2">
        <button className={buttonStyle} disabled={saving} type="submit">确认处置并释放配额</button>
        <button className={buttonStyle} disabled={saving} type="button" onClick={() => setOpen(false)}>返回</button>
      </div>
    </form>
  )
}
