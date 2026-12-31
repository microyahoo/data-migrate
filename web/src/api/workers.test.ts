import { describe, it, expect, vi, afterEach } from 'vitest'
import { setWorkerScheduling } from './workers'

describe('setWorkerScheduling wire format', () => {
  afterEach(() => {
    vi.unstubAllGlobals()
  })

  it('sends the backend-contract field name disabled', async () => {
    const fetchMock = vi.fn().mockResolvedValue(
      new Response(JSON.stringify({ id: 'w1', scheduling_disabled: true }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      }),
    )
    vi.stubGlobal('fetch', fetchMock)

    await setWorkerScheduling('w1', true)
    const [url, init] = fetchMock.mock.calls[0]
    expect(url).toBe('/api/workers/w1/scheduling')
    expect(JSON.parse(init.body as string)).toEqual({ disabled: true })
  })

  it('includes max_shards and region when saving config', async () => {
    const fetchMock = vi.fn().mockResolvedValue(
      new Response(JSON.stringify({ id: 'w1' }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      }),
    )
    vi.stubGlobal('fetch', fetchMock)

    await setWorkerScheduling('w1', false, { max_shards: 16, region: 'hz' })
    const [, init] = fetchMock.mock.calls[0]
    expect(JSON.parse(init.body as string)).toEqual({ disabled: false, max_shards: 16, region: 'hz' })
  })
})
