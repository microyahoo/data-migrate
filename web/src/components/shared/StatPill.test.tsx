import { describe, it, expect, vi } from 'vitest'
import { render, screen, fireEvent } from '@testing-library/react'
import { StatPill } from './StatPill'

describe('StatPill', () => {
  it('renders label and count', () => {
    render(<StatPill label="运行中" count={5} />)
    expect(screen.getByText('运行中')).toBeInTheDocument()
    expect(screen.getByText('5')).toBeInTheDocument()
  })

  it('renders as button and fires onClick', () => {
    const onClick = vi.fn()
    render(<StatPill label="全部" count={9} onClick={onClick} />)
    fireEvent.click(screen.getByRole('button', { name: /9/ }))
    expect(onClick).toHaveBeenCalled()
  })

  it('renders as span when no onClick', () => {
    const { container } = render(<StatPill label="全部" count={9} />)
    expect(container.querySelector('span')).not.toBeNull()
    expect(screen.queryByRole('button')).not.toBeInTheDocument()
  })

  it('applies active styles', () => {
    render(<StatPill label="全部" count={9} active onClick={vi.fn()} />)
    const btn = screen.getByRole('button', { name: /9/ })
    expect(btn.className).toContain('text-brand')
  })
})
