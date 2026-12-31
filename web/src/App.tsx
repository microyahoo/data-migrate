import type { ReactNode } from 'react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { HashRouter, Routes, Route } from 'react-router-dom'
import { AppShell } from '@/components/layout/AppShell'
import { ToastViewport } from '@/components/shared/Toast'
import { ConfirmDialogViewport } from '@/components/shared/ConfirmDialog'
import { useAuth } from '@/hooks/useAuth'
import { registerWorkerQueryDefaults, useSSE } from '@/hooks/useSSE'
import { OverviewPage } from '@/pages/OverviewPage'
import { TasksPage } from '@/pages/TasksPage'
import { TaskDetailPage } from '@/pages/TaskDetailPage'
import { TaskCreatePage } from '@/pages/TaskCreatePage'
import { WorkersPage } from '@/pages/WorkersPage'
import { WorkerDetailPage } from '@/pages/WorkerDetailPage'
import { RegionsPage } from '@/pages/RegionsPage'
import { PoolsPage } from '@/pages/PoolsPage'
import { RemotesPage } from '@/pages/RemotesPage'
import { RemoteFormPage } from '@/pages/RemoteFormPage'
import { PlaceholderPage } from '@/pages/PlaceholderPage'
import { PermissionDeniedPage } from '@/pages/PermissionDeniedPage'
import { MonitoringPage } from '@/pages/MonitoringPage'
import { useAuthStore } from '@/stores/auth'
import { routeCapabilities, hasAnyUserCapability } from '@/lib/auth'

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      refetchOnWindowFocus: false,
      retry: 1,
    },
  },
})
registerWorkerQueryDefaults(queryClient)

function Shell() {
  const { loading } = useAuth()
  const user = useAuthStore((s) => s.user)
  useSSE()

  if (loading) {
    return (
      <div className="flex h-screen w-screen items-center justify-center bg-page text-[14px] text-text-muted">
        加载中…
      </div>
    )
  }

  if (!user || (!user.is_admin && !hasAnyUserCapability(user))) {
    return <PermissionDeniedPage />
  }

  const hasCapability = (capability?: string) => {
    if (user?.is_admin) return true
    return Boolean(capability && user?.capabilities?.[capability])
  }

  function fallbackTask() {
    if (hasCapability(routeCapabilities['/tasks'].read)) return <TasksPage taskType="sync" />
    if (hasCapability(routeCapabilities['/landing'].read)) return <TasksPage taskType="landing" />
    if (user?.is_admin && hasCapability(routeCapabilities['/warmup'].read)) return <TasksPage taskType="warmup" />
    if (hasCapability(routeCapabilities['/insight'].read)) return <TasksPage taskType="insight" />
    return <PermissionDeniedPage />
  }

  function guarded(capability: string | undefined, element: ReactNode) {
    if (!capability) return element
    return hasCapability(capability) ? element : fallbackTask()
  }

  function guardedTaskList(taskType: 'sync' | 'landing' | 'warmup' | 'insight', capability: string | undefined, element: ReactNode) {
    // Insight is owner-scoped and landing is permission-driven: an ordinary
    // user with the list capability can open them, and the server limits the
    // rows by ownership/public visibility. Warmup stays admin-only.
    if (taskType === 'warmup' && !user?.is_admin) return fallbackTask()
    return guarded(capability, element)
  }

  function guardedTaskCreate(taskType: 'sync' | 'landing' | 'warmup' | 'insight', capability: string | undefined, element: ReactNode) {
    if (taskType === 'warmup' && !user?.is_admin) return fallbackTask()
    const listCapability = routeCapabilities[taskType === 'sync' ? '/tasks' : `/${taskType}`].read
    if (!user?.is_admin && !hasCapability(listCapability)) return fallbackTask()
    return guarded(capability, element)
  }

  return (
    <AppShell>
      <ToastViewport />
      <ConfirmDialogViewport />
      <Routes>
        <Route path="/" element={user.is_admin ? <OverviewPage /> : guarded(routeCapabilities['/tasks'].read, <TasksPage taskType="sync" />)} />
        <Route path="/tasks" element={guarded(routeCapabilities['/tasks'].read, <TasksPage taskType="sync" />)} />
        <Route path="/tasks/new" element={guardedTaskCreate('sync', routeCapabilities['/tasks'].create, <TaskCreatePage taskType="sync" />)} />
        <Route path="/sync/new" element={guardedTaskCreate('sync', routeCapabilities['/tasks'].create, <TaskCreatePage taskType="sync" />)} />
        <Route path="/landing" element={guardedTaskList('landing', routeCapabilities['/landing'].read, <TasksPage taskType="landing" />)} />
        <Route path="/landing/new" element={guardedTaskCreate('landing', routeCapabilities['/landing'].create, <TaskCreatePage taskType="landing" />)} />
        <Route path="/warmup" element={guardedTaskList('warmup', routeCapabilities['/warmup'].read, <TasksPage taskType="warmup" />)} />
        <Route path="/warmup/new" element={guardedTaskCreate('warmup', routeCapabilities['/warmup'].create, <TaskCreatePage taskType="warmup" />)} />
        <Route path="/insight" element={guardedTaskList('insight', routeCapabilities['/insight'].read, <TasksPage taskType="insight" />)} />
        <Route path="/insight/new" element={guardedTaskCreate('insight', routeCapabilities['/insight'].create, <TaskCreatePage taskType="insight" />)} />
        <Route path="/task/:id" element={<TaskDetailPage />} />
        <Route path="/workers" element={guarded(routeCapabilities['/workers'].read, <WorkersPage />)} />
        <Route path="/workers/:id" element={guarded(routeCapabilities['/workers'].read, <WorkerDetailPage />)} />
        <Route path="/remotes" element={guarded(routeCapabilities['/remotes'].read, <RemotesPage />)} />
        <Route path="/remotes/new" element={guarded(routeCapabilities['/remotes/new'].create, <RemoteFormPage mode="create" />)} />
        <Route path="/remotes/:id" element={guarded(routeCapabilities['/remotes'].read, <RemoteFormPage mode="view" />)} />
        <Route path="/remotes/:id/edit" element={guarded(routeCapabilities['/remotes'].read, <RemoteFormPage mode="edit" />)} />
        <Route path="/remotes/:id/clone" element={guarded(routeCapabilities['/remotes'].read, <RemoteFormPage mode="clone" />)} />
        <Route path="/regions" element={guarded(routeCapabilities['/regions'].read, <RegionsPage />)} />
        <Route path="/pools" element={user?.is_admin ? <PoolsPage /> : fallbackTask()} />
        <Route path="/monitoring" element={<MonitoringPage />} />
        <Route path="/monitoring/:dashboard" element={<MonitoringPage />} />
        <Route path="*" element={<PlaceholderPage title="页面不存在" />} />
      </Routes>
    </AppShell>
  )
}

export function App() {
  return (
    <QueryClientProvider client={queryClient}>
      <HashRouter>
        <Shell />
      </HashRouter>
    </QueryClientProvider>
  )
}
