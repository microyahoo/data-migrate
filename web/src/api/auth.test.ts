import { describe, it, expect, vi, afterEach } from 'vitest'
import { me } from './auth'

describe('me wire format', () => {
  afterEach(() => {
    vi.unstubAllGlobals()
  })

  // me() maps the response field by field rather than spreading it, so a new
  // top-level field is silently dropped unless it is added here. That is exactly
  // how console_max_shards_per_worker was lost, leaving the shard-limit select
  // with a single option.
  it('carries the top-level console shard limit into the user object', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(
      new Response(JSON.stringify({
        auth_enabled: true,
        console_max_shards_per_worker: 8,
        user: { username: 'alice', is_admin: true },
      }), { status: 200, headers: { 'Content-Type': 'application/json' } }),
    ))

    const u = await me()
    expect(u?.console_max_shards_per_worker).toBe(8)
    expect(u?.is_admin).toBe(true)
  })

  it('falls back to the nested value when the top level omits it', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(
      new Response(JSON.stringify({
        user: { username: 'bob', console_max_shards_per_worker: 2 },
      }), { status: 200, headers: { 'Content-Type': 'application/json' } }),
    ))

    expect((await me())?.console_max_shards_per_worker).toBe(2)
  })
})
