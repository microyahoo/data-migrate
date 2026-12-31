import { describe, expect, it, vi, afterEach } from 'vitest'
import { checkPath } from './fs'

function mockFetch(response: { ok: boolean; status: number; text?: string; json?: unknown }) {
  vi.stubGlobal(
    'fetch',
    vi.fn().mockResolvedValue({
      ok: response.ok,
      status: response.status,
      text: async () => response.text ?? '',
      json: async () => response.json,
    }),
  )
}

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('checkPath', () => {
  it('maps the stat response to a path check result', async () => {
    mockFetch({ ok: true, status: 200, json: { exists: true, is_dir: true } })
    await expect(checkPath('nas:/data', '', 'region-a')).resolves.toEqual({
      exists: true,
      type: 'directory',
    })
  })

  it('keeps a missing path distinct from an indeterminate one', async () => {
    mockFetch({ ok: true, status: 200, json: { exists: false } })
    await expect(checkPath('nas:/nope', '', 'region-a')).resolves.toEqual({
      exists: false,
      type: 'unknown',
    })
  })

  it('surfaces the detail of a JSON error body', async () => {
    mockFetch({
      ok: false,
      status: 400,
      text: JSON.stringify({ title: 'Bad Request', status: 400, detail: '路径不在远端挂载点内' }),
    })
    await expect(checkPath('nas:/etc/passwd', '', 'region-a')).rejects.toMatchObject({
      message: '路径不在远端挂载点内',
      status: 400,
    })
  })

  it('forwards the abort signal so a superseded probe can be cancelled', async () => {
    mockFetch({ ok: true, status: 200, json: { exists: true, is_dir: false } })
    const controller = new AbortController()
    await checkPath('nas:/data', '', 'region-a', controller.signal)
    expect(fetch).toHaveBeenCalledWith(
      expect.stringContaining('/api/fs/stat?'),
      expect.objectContaining({ signal: controller.signal }),
    )
  })

  it('falls back to the raw body for a non-JSON error', async () => {
    mockFetch({ ok: false, status: 502, text: 'bad gateway' })
    await expect(checkPath('nas:/data', '', 'region-a')).rejects.toMatchObject({
      message: 'bad gateway',
      status: 502,
    })
  })
})