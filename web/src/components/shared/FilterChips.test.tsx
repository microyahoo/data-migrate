import { describe, it, expect, vi } from 'vitest'
import { render, screen, fireEvent } from '@testing-library/react'
import { FilterChips } from './FilterChips'

describe('FilterChips', () => {
  it('renders nothing when empty', () => {
    const { container } = render(<FilterChips items={[]} onRemove={vi.fn()} />)
    expect(container).toBeEmptyDOMElement()
  })

  it('renders chips and calls onRemove', () => {
    const onRemove = vi.fn()
    render(<FilterChips items={[{ key: 'running', label: '运行中', dot: '#2f7d4e' }]} onRemove={onRemove} />)
    fireEvent.click(screen.getByRole('button', { name: '✕' }))
    expect(onRemove).toHaveBeenCalledWith('running')
  })

  it('renders clear-all button when provided', () => {
    const onClear = vi.fn()
    render(<FilterChips items={[{ key: 'running', label: '运行中' }]} onRemove={vi.fn()} onClear={onClear} />)
    fireEvent.click(screen.getByRole('button', { name: '清除全部' }))
    expect(onClear).toHaveBeenCalled()
  })
})
