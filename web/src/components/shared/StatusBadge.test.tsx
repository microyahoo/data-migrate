import { describe, it, expect } from 'vitest'
import { render, screen } from '@testing-library/react'
import { StatusBadge } from './StatusBadge'

describe('StatusBadge', () => {
  it('renders label text', () => {
    render(<StatusBadge tone="green">运行中</StatusBadge>)
    expect(screen.getByText('运行中')).toBeInTheDocument()
  })

  it('renders pulsing dot when enabled', () => {
    const { container } = render(<StatusBadge tone="green" pulsing>运行中</StatusBadge>)
    expect(container.querySelector('.animate-pulse')).toBeInTheDocument()
  })

  it('does not render dot by default', () => {
    const { container } = render(<StatusBadge tone="green">运行中</StatusBadge>)
    expect(container.querySelector('.animate-pulse')).not.toBeInTheDocument()
  })

  it('passes title attribute', () => {
    render(<StatusBadge tone="red" title="Agent 已断连">断连</StatusBadge>)
    expect(screen.getByText('断连')).toHaveAttribute('title', 'Agent 已断连')
  })
})
