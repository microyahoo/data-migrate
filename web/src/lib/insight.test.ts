import { describe, it, expect } from 'vitest'
import type { Task } from '@/api/types'
import { insightStageLabel, manifestListingSpeed } from './insight'

describe('manifest listing speed', () => {
  it('uses listing duration, not sorting or total job duration', () => {
    const task = { insight_kind: 'export', source_lines: 600, source_started_at: '2026-09-16T00:00:00Z', source_completed_at: '2026-09-16T00:00:10Z' } as Task
    expect(manifestListingSpeed(task)).toBe(60)
  })
  it('does not invent live speed while counts are unavailable', () => {
    expect(manifestListingSpeed({ source_lines: 600 } as Task)).toBe(0)
  })
})

describe('insightStageLabel', () => {
  it('reads the stage and falls back to the status', () => {
    expect(insightStageLabel({ insight_stage: 'attributing', status: 'running' } as Task)).toBe('生成属性中')
    expect(insightStageLabel({ status: 'canceling' } as Task)).toBe('取消中')
  })

  it('returns an unknown stage verbatim instead of an empty label', () => {
    expect(insightStageLabel({ insight_stage: 'warming_up', status: 'running' } as Task)).toBe('warming_up')
  })
})
