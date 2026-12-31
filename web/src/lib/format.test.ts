import { describe, it, expect } from 'vitest'
import { fmtTime, fmtBytes, fmtSpeed, fmtFileSpeed, fmtCount } from './format'

describe('fmtTime', () => {
  it('renders em dash for missing or zero values', () => {
    expect(fmtTime(undefined)).toBe('—')
    expect(fmtTime(null)).toBe('—')
    expect(fmtTime('')).toBe('—')
    expect(fmtTime('0001-01-01T00:00:00Z')).toBe('—')
  })
  it('renders em dash for invalid dates', () => {
    expect(fmtTime('not-a-date')).toBe('—')
  })
  it('formats valid timestamps', () => {
    const out = fmtTime('2026-09-04T08:30:00Z')
    expect(out).not.toBe('—')
    expect(out).toContain('2026')
  })
})

describe('fmtBytes', () => {
  it('renders em dash for empty values', () => {
    expect(fmtBytes()).toBe('—')
    expect(fmtBytes(0)).toBe('—')
    expect(fmtBytes(null)).toBe('—')
  })
  it('formats binary units', () => {
    expect(fmtBytes(512)).toBe('512 B')
    expect(fmtBytes(2048)).toBe('2.0 KiB')
    expect(fmtBytes(5 * 1024 * 1024)).toBe('5.0 MiB')
    expect(fmtBytes(3 * 1024 ** 3)).toBe('3.00 GiB')
    expect(fmtBytes(2 * 1024 ** 4)).toBe('2.00 TiB')
  })
})

describe('fmtSpeed', () => {
  it('renders empty for missing or zero values', () => {
    expect(fmtSpeed()).toBe('')
    expect(fmtSpeed(0)).toBe('')
    expect(fmtSpeed(null)).toBe('')
  })
  it('formats B/s and larger units', () => {
    expect(fmtSpeed(500)).toBe('500 B/s')
    expect(fmtSpeed(2048)).toBe('2.0 KiB/s')
    expect(fmtSpeed(8 * 1024 * 1024)).toBe('8.0 MiB/s')
  })
})

describe('fmtFileSpeed', () => {
  it('renders empty for missing or non-positive values', () => {
    expect(fmtFileSpeed()).toBe('')
    expect(fmtFileSpeed(0)).toBe('')
    expect(fmtFileSpeed(null)).toBe('')
    expect(fmtFileSpeed(-5)).toBe('')
  })
  it('keeps one decimal below 10 files/sec', () => {
    expect(fmtFileSpeed(2.5)).toBe('2.5 文件/秒')
  })
  it('rounds and groups larger rates', () => {
    expect(fmtFileSpeed(1234.6)).toBe('1,235 文件/秒')
  })
})

describe('fmtCount', () => {
  it('formats numbers with zh-CN grouping', () => {
    expect(fmtCount(1234567)).toContain('1,234,567')
    expect(fmtCount()).toBe('0')
  })
})
