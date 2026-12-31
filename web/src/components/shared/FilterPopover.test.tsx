import { describe, it, expect, vi } from 'vitest'
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { FilterPopover } from './FilterPopover'

const options = [
  { value: 'running', label: '运行中', dot: '#2f7d4e', count: 3 },
  { value: 'failed', label: '失败', dot: '#b3372c', count: 1 },
  { value: 'waiting', label: '等待中', dot: '#b26a18', count: 5 },
  { value: 'completed', label: '已完成', dot: '#2f7d4e', count: 2 },
]

describe('FilterPopover', () => {
  it('opens on click and applies multi-select draft', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    render(<FilterPopover label="状态" options={options} activeValues={[]} onChange={onChange} />)

    await user.click(screen.getByRole('button', { name: /状态/ }))
    await user.click(screen.getByRole('button', { name: /运行中/ }))
    await user.click(screen.getByRole('button', { name: '完成' }))
    expect(onChange).toHaveBeenCalledWith(['running'])
  })

  it('shows active count badge when values selected', () => {
    render(<FilterPopover label="状态" options={options} activeValues={['running', 'failed']} onChange={vi.fn()} />)
    expect(screen.getByText('2')).toBeInTheDocument()
  })

  it('clear resets draft before apply', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    render(<FilterPopover label="状态" options={options} activeValues={['running']} onChange={onChange} />)

    await user.click(screen.getByRole('button', { name: /状态/ }))
    await user.click(screen.getByRole('button', { name: /清除/ }))
    await user.click(screen.getByRole('button', { name: '完成' }))
    expect(onChange).toHaveBeenCalledWith([])
  })

  it('single mode replaces draft instead of toggling', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    render(<FilterPopover label="状态" options={options} activeValues={['running']} onChange={onChange} single />)

    await user.click(screen.getByRole('button', { name: /状态/ }))
    await user.click(screen.getByRole('button', { name: /失败/ }))
    await user.click(screen.getByRole('button', { name: '完成' }))
    expect(onChange).toHaveBeenCalledWith(['failed'])
  })

  it('searches and filters the option list', async () => {
    const user = userEvent.setup()
    render(<FilterPopover label="状态" options={options} activeValues={[]} onChange={vi.fn()} searchable />)

    await user.click(screen.getByRole('button', { name: /状态/ }))
    await user.type(screen.getByRole('textbox', { name: '搜索状态' }), '等待')
    expect(screen.getByRole('button', { name: /等待中/ })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /运行中/ })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /已完成/ })).not.toBeInTheDocument()
  })

  it('clears the search via the inline clear button', async () => {
    const user = userEvent.setup()
    render(<FilterPopover label="状态" options={options} activeValues={[]} onChange={vi.fn()} searchable />)

    await user.click(screen.getByRole('button', { name: /状态/ }))
    await user.type(screen.getByRole('textbox', { name: '搜索状态' }), '运行')
    expect(screen.getByRole('button', { name: /运行中/ })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /失败/ })).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: '清除搜索' }))
    expect(screen.getByRole('button', { name: /失败/ })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /运行中/ })).toBeInTheDocument()
  })

  it('hides the search box unless searchable is set', async () => {
    const user = userEvent.setup()
    render(<FilterPopover label="状态" options={options} activeValues={[]} onChange={vi.fn()} />)

    await user.click(screen.getByRole('button', { name: /状态/ }))
    expect(screen.queryByRole('textbox', { name: '搜索状态' })).not.toBeInTheDocument()
  })

  it('keeps the in-panel draft when the parent rerenders with a fresh array', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    // 列表页轮询（shards 3s）/ SSE 无差别 invalidate 会频繁 rerender：
    // activeValues 内容相同但每次都是新数组引用，不得重置弹层内正在编辑的 draft
    const { rerender } = render(
      <FilterPopover label="状态" options={options} activeValues={[]} onChange={onChange} />,
    )

    await user.click(screen.getByRole('button', { name: /状态/ }))
    await user.click(screen.getByRole('button', { name: /运行中/ }))
    rerender(<FilterPopover label="状态" options={options} activeValues={[]} onChange={onChange} />)

    await user.click(screen.getByRole('button', { name: '完成' }))
    expect(onChange).toHaveBeenCalledWith(['running'])
  })
})
