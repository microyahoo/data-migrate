import { describe, it, expect } from 'vitest'
import { validateCron } from './cron'

// These cases are the contract the server enforces in internal/api/api.go.
// They must stay in sync: the client copy exists only to give earlier feedback,
// so anything it accepts that the server rejects is a bug.
describe('validateCron', () => {
  it('accepts the supported field syntax', () => {
    for (const expr of [
      '* * * * *',
      '0 2 * * *',
      '*/15 * * * *',
      '0 9-17 * * 1-5',
      '0 2,14 * * *',
      '0 1 1 * *',
      '0 3 * * 0',
      '0 3 * * 7', // 7 is Sunday, same as 0
      '5,10-12,*/20 * * * *',
    ]) {
      expect(validateCron(expr), expr).toEqual({ ok: true, error: '' })
    }
  })

  it('rejects a wrong field count', () => {
    expect(validateCron('0 2 * *').ok).toBe(false)
    expect(validateCron('0 2 * * * *').ok).toBe(false)
    expect(validateCron('').ok).toBe(false)
    expect(validateCron('   ').ok).toBe(false)
  })

  it('rejects out-of-range values with a field-specific message', () => {
    expect(validateCron('60 2 * * *').error).toMatch(/分钟/)
    expect(validateCron('0 25 * * *').error).toMatch(/小时/)
    expect(validateCron('0 2 32 * *').error).toMatch(/日字段/)
    expect(validateCron('0 2 * 13 *').error).toMatch(/月/)
    expect(validateCron('0 2 * * 8').error).toMatch(/星期/)
  })

  it('rejects forms the server does not implement', () => {
    // Named weekdays, macros and step/range combos all fail server-side.
    expect(validateCron('0 2 * * MON').ok).toBe(false)
    expect(validateCron('@daily').ok).toBe(false)
    expect(validateCron('1-5/2 * * * *').ok).toBe(false)
  })

  it('rejects malformed ranges and steps', () => {
    expect(validateCron('0 17-9 * * *').ok).toBe(false)
    expect(validateCron('*/0 * * * *').ok).toBe(false)
    expect(validateCron('0 2,,3 * * *').ok).toBe(false)
  })
})