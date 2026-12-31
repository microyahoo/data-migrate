import { describe, it, expect, vi } from 'vitest'
import { render, screen, fireEvent } from '@testing-library/react'
import { Pager, pageSlots } from './Pager'

describe('Pager', () => {
  it('renders empty state for zero total', () => {
    render(<Pager page={1} totalPages={1} start={0} end={0} total={0} onPage={vi.fn()} />)
    expect(screen.getByText('共 0 条')).toBeInTheDocument()
  })

  it('renders range summary', () => {
    render(<Pager page={1} totalPages={3} start={1} end={10} total={25} onPage={vi.fn()} />)
    expect(screen.getByText('显示 1-10 / 共 25 条')).toBeInTheDocument()
  })

  it('collapses page numbers with ellipsis when many pages', () => {
    render(<Pager page={5} totalPages={20} start={41} end={50} total={200} onPage={vi.fn()} />)
    expect(screen.getAllByText('…').length).toBeGreaterThan(0)
    expect(screen.getByRole('button', { name: '5' })).toBeInTheDocument()
  })

  it('keeps a fixed 7-slot layout across every page', () => {
    const fmt = (page: number, total: number) =>
      pageSlots(page, total).map((s) => (s.kind === 'page' ? String(s.value) : '…')).join(' ')
    expect(fmt(1, 20)).toBe('1 2 3 4 5 … 20')
    expect(fmt(4, 20)).toBe('1 2 3 4 5 … 20')
    expect(fmt(5, 20)).toBe('1 … 4 5 6 … 20')
    expect(fmt(10, 20)).toBe('1 … 9 10 11 … 20')
    expect(fmt(16, 20)).toBe('1 … 15 16 17 … 20')
    expect(fmt(17, 20)).toBe('1 … 16 17 18 19 20')
    expect(fmt(20, 20)).toBe('1 … 16 17 18 19 20')
    for (let p = 1; p <= 20; p++) expect(pageSlots(p, 20)).toHaveLength(7)
    expect(fmt(3, 7)).toBe('1 2 3 4 5 6 7')
  })

  it('disables prev on first page and next on last page', () => {
    render(<Pager page={1} totalPages={1} start={1} end={10} total={10} onPage={vi.fn()} />)
    expect(screen.getByRole('button', { name: '‹' })).toBeDisabled()
    expect(screen.getByRole('button', { name: '›' })).toBeDisabled()
  })

  it('calls onPage with next page', () => {
    const onPage = vi.fn()
    render(<Pager page={2} totalPages={5} start={11} end={20} total={50} onPage={onPage} />)
    fireEvent.click(screen.getByRole('button', { name: '›' }))
    expect(onPage).toHaveBeenCalledWith(3)
    fireEvent.click(screen.getByRole('button', { name: '3' }))
    expect(onPage).toHaveBeenCalledWith(3)
  })
})
