import { describe, it, expect, beforeEach } from 'vitest'
import { useAuthStore } from './auth'

describe('auth store', () => {
  beforeEach(() => {
    useAuthStore.setState({ user: null, capabilities: {}, loading: true })
  })

  it('starts unauthenticated', () => {
    expect(useAuthStore.getState().can('task.create')).toBe(false)
    expect(useAuthStore.getState().isAdmin()).toBe(false)
  })

  it('stores capabilities from user and evaluates can()', () => {
    useAuthStore.getState().setUser({
      username: 'alice',
      capabilities: { 'task.create': true },
    })
    const s = useAuthStore.getState()
    expect(s.can('task.create')).toBe(true)
    expect(s.can('task.delete')).toBe(false)
    expect(s.loading).toBe(false)
  })

  it('admin can do everything', () => {
    useAuthStore.getState().setUser({
      username: 'root',
      is_admin: true,
      capabilities: {},
    })
    expect(useAuthStore.getState().can('anything.at.all')).toBe(true)
    expect(useAuthStore.getState().isAdmin()).toBe(true)
  })

  it('setUser(null) resets auth state', () => {
    useAuthStore.getState().setUser({ username: 'alice', capabilities: { 'task.create': true } })
    useAuthStore.getState().setUser(null)
    const s = useAuthStore.getState()
    expect(s.user).toBeNull()
    expect(s.can('task.create')).toBe(false)
  })
})
