import { useEffect } from 'react'
import { useAuthStore } from '@/stores/auth'
import * as authApi from '@/api/auth'

export function useAuth() {
  const { user, loading, setUser } = useAuthStore()

  useEffect(() => {
    let cancelled = false
    authApi.me()
      .then((u) => { if (!cancelled) setUser(u) })
      .catch(() => { if (!cancelled) setUser(null) })
    return () => { cancelled = true }
  }, [setUser])

  return { user, loading }
}
