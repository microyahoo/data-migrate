import { getJSON, postJSON } from './client'
import type { UserInfo } from './types'

interface MeResponse extends UserInfo {
  auth_enabled?: boolean
  user?: UserInfo
  console_max_shards_per_worker?: number
}

export async function me() {
  const data = await getJSON<MeResponse>('/api/auth/me')
  const nested = data.user || {}
  return {
    username: nested.username || data.username,
    display_name: nested.display_name || data.display_name,
    is_admin: nested.is_admin ?? data.is_admin,
    capabilities: data.capabilities ?? nested.capabilities,
    capabilities_available: data.capabilities_available ?? nested.capabilities_available,
    ownership_id: data.ownership_id ?? nested.ownership_id,
    feishu_enabled: data.feishu_enabled ?? nested.feishu_enabled,
    email: data.email ?? nested.email,
    // Top-level in the response, not inside `user`: it is a rendering hint for the
    // console rather than a property of the authenticated identity.
    console_max_shards_per_worker:
      data.console_max_shards_per_worker ?? nested.console_max_shards_per_worker,
  } as UserInfo
}

export async function logout() {
  const data = await postJSON<{ logout_url?: string }>('/api/auth/logout')
  const logoutURL = data.logout_url || '/login'
  window.location.assign(logoutURL)
  return data
}
