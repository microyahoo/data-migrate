import { logout } from '@/api/auth'
import { useAuthStore } from '@/stores/auth'
import { WarningIcon } from '@/components/shared/icons'

export function PermissionDeniedPage() {
  const user = useAuthStore((s) => s.user)

  async function handleLogout() {
    try {
      await logout()
    } catch {
      window.location.assign('/login')
    }
  }

  return (
    <div className="flex min-h-[calc(100vh-120px)] items-center justify-center p-6">
      <div className="w-full max-w-[440px] rounded-control border border-border-strong border-t-[3px] border-t-brand bg-card px-8 py-9 text-center shadow-[0_24px_60px_-30px_rgba(23,43,77,0.35)]">
        <div className="mx-auto mb-4 flex h-12 w-12 items-center justify-center rounded-full bg-info-bg text-brand">
          <WarningIcon size={24} />
        </div>
        <h1 className="mb-2 font-serif text-[20px] font-semibold tracking-tight text-text">暂无访问权限</h1>
        <p className="mb-2 text-sm text-text-muted">当前账号未绑定 DataFlux 角色，请联系管理员分配权限。</p>
        <p className="mb-6 text-xs text-text-muted">{user?.display_name || user?.username || ''}</p>
        <button
          type="button"
          onClick={handleLogout}
          className="min-w-[96px] rounded-[var(--radius-control)] border border-border-strong bg-card px-3.5 py-1.5 text-sm text-text-muted transition-colors hover:border-brand hover:text-brand"
        >
          退出登录
        </button>
      </div>
    </div>
  )
}
