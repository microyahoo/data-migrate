import { create } from 'zustand'
import type { UserInfo } from '@/api/types'

interface AuthState {
  user: UserInfo | null
  capabilities: Record<string, boolean>
  loading: boolean
  setUser: (user: UserInfo | null) => void
  can: (capability: string) => boolean
  isAdmin: () => boolean
}

export const useAuthStore = create<AuthState>((set, get) => ({
  user: null,
  capabilities: {},
  loading: true,
  setUser(user) {
    set({
      user,
      capabilities: user?.capabilities ?? {},
      loading: false,
    })
  },
  can(capability) {
    const { user, capabilities } = get()
    if (!user) return false
    if (user.is_admin) return true
    return Boolean(capabilities[capability])
  },
  isAdmin() {
    return Boolean(get().user?.is_admin)
  },
}))
