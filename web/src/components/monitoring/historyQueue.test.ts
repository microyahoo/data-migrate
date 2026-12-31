import { afterEach, expect, it, vi } from 'vitest'
import { ApiError, getJSON } from '@/api/client'
import { historyPolicy } from './historyQueue'

afterEach(() => vi.unstubAllGlobals())

it.each([
  ['30', 30000],
  ['Mon, 01 Jan 2024 00:00:30 GMT', 30000],
  ['unknown', 2000],
])('schedules a rate-limited history read using Retry-After %s', async (wait, delay) => {
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response('{}', {
    status: 429, headers: { 'Date': 'Mon, 01 Jan 2024 00:00:00 GMT', 'Retry-After': wait },
  })))
  const error = await getJSON('/history').catch(error => error)
  if (!(error instanceof ApiError)) throw new Error('expected a rate-limited API response')
  expect(historyPolicy.retry(0, error)).toBe(true)
  expect(historyPolicy.retryDelay(0, error)).toBe(delay)
  expect(historyPolicy.retry(2, error)).toBe(false)
})
