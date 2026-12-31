import type { UserInfo } from '@/api/types'

export interface RouteCapability {
  read?: string
  create?: string
}

export const routeCapabilities: Record<string, RouteCapability> = {
  '/tasks': { read: 'task.list', create: 'task.create' },
  '/tasks/new': { read: 'task.list', create: 'task.create' },
  '/sync/new': { read: 'task.list', create: 'task.create' },
  '/landing': { read: 'landing.list', create: 'landing.create' },
  '/landing/new': { read: 'landing.list', create: 'landing.create' },
  '/warmup': { read: 'warmup.list', create: 'warmup.create' },
  '/warmup/new': { read: 'warmup.list', create: 'warmup.create' },
  '/insight': { read: 'insight.list', create: 'insight.create' },
  '/insight/new': { read: 'insight.list', create: 'insight.create' },
  '/workers': { read: 'worker.manage' },
  '/remotes': { read: 'remote.manage' },
  '/remotes/new': { read: 'remote.manage', create: 'remote.create' },
  '/regions': { read: 'remote.manage' },
}

export function hasAnyUserCapability(user: UserInfo | null) {
  if (!user) return false
  if (user.is_admin) return true
  return Boolean(user.capabilities && Object.values(user.capabilities).some(Boolean))
}
