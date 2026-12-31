import { describe, expect, it } from 'vitest'
import { fireEvent, render, screen } from '@testing-library/react'
import { InsightTrendChart } from './InsightTrendChart'
import type { InsightRun } from '@/api/types'

const runs: InsightRun[] = [
  { run_at: '2026-09-01T10:00:00Z', snapshot_count: 2, bytes_done: 2000, files_done: 20 },
  { run_at: '2026-09-10T10:00:00Z', snapshot_count: 2, bytes_done: 4000, files_done: 40 },
  { run_at: '2026-09-20T10:00:00Z', snapshot_count: 2, bytes_done: 8000, files_done: 80 },
]

describe('InsightTrendChart', () => {
  it('filters completed run points by the selected range', () => {
    render(<InsightTrendChart runs={runs} />)
    const toggle = screen.getByRole('button', { name: /历史趋势查看趋势/ })
    expect(toggle).toHaveAttribute('aria-expanded', 'false')
    expect(screen.queryByText('容量')).not.toBeInTheDocument()

    fireEvent.click(toggle)
    expect(toggle).toHaveAttribute('aria-expanded', 'true')
    expect(screen.getByText('容量')).toBeInTheDocument()
    expect(screen.getByText('文件数')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: '全部' }))
    expect(screen.getByRole('img', { name: '洞察历史趋势图' })).toBeInTheDocument()
    expect(screen.getAllByRole('img', { name: '洞察历史趋势图' })).toHaveLength(1)
    expect(document.querySelectorAll('circle')).toHaveLength(6)

    fireEvent.click(toggle)
    expect(toggle).toHaveAttribute('aria-expanded', 'false')
    expect(screen.queryByRole('img', { name: '洞察历史趋势图' })).not.toBeInTheDocument()
  })

  it('supports custom date filtering and empty state', () => {
    render(<InsightTrendChart runs={runs} />)
    fireEvent.click(screen.getByRole('button', { name: /历史趋势查看趋势/ }))
    fireEvent.click(screen.getByRole('button', { name: '自定义' }))
    const from = screen.getByLabelText('趋势开始日期')
    const to = screen.getByLabelText('趋势结束日期')
    fireEvent.change(from, { target: { value: '2026-09-10' } })
    fireEvent.change(to, { target: { value: '2026-09-10' } })
    expect(document.querySelectorAll('circle')).toHaveLength(2)

    fireEvent.change(from, { target: { value: '2026-08-01' } })
    fireEvent.change(to, { target: { value: '2026-08-02' } })
    expect(screen.getByText('暂无历史趋势，完成一次洞察任务后将生成趋势')).toBeInTheDocument()
  })

  it('shows loading state before the history request completes', () => {
    render(<InsightTrendChart loading />)
    expect(screen.queryByText('加载趋势数据…')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: /历史趋势查看趋势/ }))
    expect(screen.getByText('加载趋势数据…')).toBeInTheDocument()
    expect(screen.queryByRole('img', { name: '洞察历史趋势图' })).not.toBeInTheDocument()
  })
})
