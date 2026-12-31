import { beforeEach, describe, expect, it, vi } from 'vitest'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter, Route, Routes } from 'react-router-dom'
import { MonitoringPage } from './MonitoringPage'
import { useAuthStore } from '@/stores/auth'
import type { MonitoringConfig } from '@/api/monitoring'

const api = vi.hoisted(() => ({ getConfig: vi.fn() }))
vi.mock('@/api/monitoring', () => ({ monitoringQuery: { queryKey: ['admin', 'monitoring'], queryFn: api.getConfig, staleTime: Infinity } }))

function configuration(environment = 'east'): MonitoringConfig {
  return { enabled: true, environment, dashboards: ['business', 'server', 'workers'].map((id, index) => ({
    id: id as 'business' | 'server' | 'workers', title: ['业务监控', 'Server 监控', '工作节点监控'][index],
    embed_url: `https://grafana.example/d/${id}-embed?var-datasource=${environment}`, external_url: `https://grafana.example/d/${id}?var-datasource=${environment}`,
  })) }
}

function renderPage(route = '/monitoring/business') {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[route]}><Routes>
    <Route path="/monitoring" element={<MonitoringPage />} />
    <Route path="/monitoring/:dashboard" element={<MonitoringPage />} />
  </Routes></MemoryRouter></QueryClientProvider>)
}

beforeEach(() => {
  useAuthStore.setState({ user: { username: 'admin', is_admin: true }, loading: false })
  api.getConfig.mockResolvedValue(configuration())
})

describe('MonitoringPage', () => {
  it('mounts one frame, switches tabs and reloads without sharing another environment', async () => {
    const { container } = renderPage('/monitoring?var-datasource=production')
    await screen.findByTitle('业务监控')
    const initial = container.querySelector('iframe')!
    expect(initial.src).toContain('var-datasource=east')
    expect(container.querySelectorAll('iframe')).toHaveLength(1)
    fireEvent.load(initial)
    expect(screen.queryByRole('status')).not.toBeInTheDocument()
    expect(screen.queryByText(/加载成功/)).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('link', { name: 'Server 监控' }))
    await screen.findByTitle('Server 监控')
    expect(initial.isConnected).toBe(false)
    expect(container.querySelectorAll('iframe')).toHaveLength(1)
    expect(screen.getByRole('link', { name: '在 Grafana 中打开' })).toHaveAttribute('href', 'https://grafana.example/d/server?var-datasource=east')
    const previous = container.querySelector('iframe')!
    fireEvent.click(screen.getByRole('button', { name: '重新加载' }))
    expect(container.querySelector('iframe')).not.toBe(previous)
    expect(api.getConfig).toHaveBeenCalledTimes(1)
  })

  it('keeps business bookmarks usable with native service monitoring enabled', async () => {
    api.getConfig.mockResolvedValue({ ...configuration(), server_panels: [{ id: 'cpu' }] })
    renderPage('/monitoring/business?task_id=test-task')
    expect(await screen.findByTitle('业务监控')).toHaveAttribute('src', configuration().dashboards[0].embed_url)
  })

  it('supports direct west Worker links and unmounts the frame', async () => {
    api.getConfig.mockResolvedValue(configuration('west'))
    const { container, unmount } = renderPage('/monitoring/workers')
    await screen.findByTitle('工作节点监控')
    expect(screen.getByText('WEST')).toBeInTheDocument()
    const frame = container.querySelector('iframe')!
    expect(frame.src).toContain('var-datasource=west')
    expect(frame.getAttribute('sandbox')).not.toContain('allow-top-navigation')
    unmount()
    expect(frame.isConnected).toBe(false)
  })

  it('denies ordinary users without requesting configuration', async () => {
    useAuthStore.setState({ user: { username: 'ordinary', is_admin: false }, loading: false })
    const { container } = renderPage()
    expect(screen.getByRole('alert')).toHaveTextContent('仅管理员')
    expect(container.querySelector('iframe')).toBeNull()
    expect(api.getConfig).not.toHaveBeenCalled()
  })

  it('shows disabled configuration without creating a frame', async () => {
    api.getConfig.mockResolvedValue({ enabled: false, environment: '', dashboards: [] })
    const { container } = renderPage()
    await screen.findByText(/当前环境尚未启用/)
    expect(container.querySelector('iframe')).toBeNull()
  })

  it('supports retry after a configuration failure', async () => {
    api.getConfig.mockRejectedValueOnce(new Error('unavailable'))
    renderPage()
    expect(await screen.findByRole('alert')).toHaveTextContent('无法读取')
    fireEvent.click(screen.getByRole('button', { name: '重试' }))
    await screen.findByTitle('业务监控')
    expect(api.getConfig).toHaveBeenCalledTimes(2)
  })

  it('redirects unknown dashboard IDs to business', async () => {
    renderPage('/monitoring/untrusted')
    await waitFor(() => expect(screen.getByTitle('业务监控')).toBeInTheDocument())
  })
})
