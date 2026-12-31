import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter } from 'react-router-dom'
import { PoolsPage } from './PoolsPage'
import { ToastViewport } from '@/components/shared/Toast'
import type { PoolItem, Worker } from '@/api/types'

const api = vi.hoisted(() => ({
  DEFAULT_POOL: 'default',
  listPools: vi.fn(),
  createPool: vi.fn(),
  updatePool: vi.fn(),
  deletePool: vi.fn(),
  setPoolMembers: vi.fn(),
  setPoolWorkers: vi.fn(),
}))
const workersApi = vi.hoisted(() => ({ listWorkers: vi.fn() }))
const dialogs = vi.hoisted(() => ({ confirmDialog: vi.fn(), alertDialog: vi.fn() }))

vi.mock('@/api/pools', () => api)
vi.mock('@/api/workers', () => workersApi)
vi.mock('@/components/shared/ConfirmDialog', () => dialogs)

function makeWorker(overrides: Partial<Worker>): Worker {
  return {
    id: 'w1',
    rc_addr: 'rc1',
    status: 'online',
    active_shards: 0,
    last_seen: '2026-11-01T00:00:00Z',
    scheduling_disabled: false,
    max_shards: 8,
    region: 'hz',
    connection_state: 'connected',
    health_state: 'healthy',
    scheduling_state: 'enabled',
    ...overrides,
  }
}

const pools: PoolItem[] = [
  { id: 'p0', code: 'default', name: '默认资源池', built_in: true, members: [], worker_ids: ['w2'] },
  { id: 'p1', code: 'biz_a', name: '业务 A', built_in: false, members: ['alice', 'bob'], worker_ids: ['w1', 'w4'] },
  { id: 'p2', code: 'biz_b', name: '业务 B', built_in: false, members: [], worker_ids: ['w3'] },
]

const workers: Worker[] = [
  makeWorker({ id: 'w1', pool: 'biz_a' }),
  makeWorker({ id: 'w2' }),
  makeWorker({ id: 'w3', pool: 'biz_b', region: 'sh' }),
  makeWorker({ id: 'w4', pool: 'biz_a', status: 'offline', connection_state: 'disconnected', health_state: 'unknown' }),
]

function renderPage() {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={['/pools']}>
        <PoolsPage />
        <ToastViewport />
      </MemoryRouter>
    </QueryClientProvider>,
  )
}

async function findCard(name: string) {
  const heading = await screen.findByRole('heading', { name })
  return heading.closest('article') as HTMLElement
}

beforeEach(() => {
  vi.clearAllMocks()
  api.listPools.mockResolvedValue({ items: pools })
  api.createPool.mockResolvedValue({})
  api.updatePool.mockResolvedValue({})
  api.deletePool.mockResolvedValue(undefined)
  api.setPoolMembers.mockResolvedValue({})
  api.setPoolWorkers.mockResolvedValue({})
  workersApi.listWorkers.mockResolvedValue(workers)
  dialogs.confirmDialog.mockResolvedValue(true)
})

describe('PoolsPage', () => {
  it('renders built-in and dedicated pools with worker and member counts', async () => {
    renderPage()
    const defaultCard = await findCard('默认资源池')
    expect(within(defaultCard).getByText('内置')).toBeInTheDocument()
    expect(within(defaultCard).getByLabelText('1 / 1')).toBeInTheDocument()
    expect(within(defaultCard).getByText('—')).toBeInTheDocument()
    expect(within(defaultCard).queryByRole('button')).not.toBeInTheDocument()

    const bizA = await findCard('业务 A')
    expect(within(bizA).getByText('专属')).toBeInTheDocument()
    await waitFor(() => expect(within(bizA).getByLabelText('1 / 2')).toBeInTheDocument())
    expect(within(bizA).getByText('alice')).toBeInTheDocument()
    expect(within(bizA).getByText('bob')).toBeInTheDocument()
    expect(within(bizA).getByRole('button', { name: '删除' })).toBeInTheDocument()
  })

  it('creates a pool with a lowercase code', async () => {
    const user = userEvent.setup()
    renderPage()
    await findCard('默认资源池')
    await user.click(screen.getByRole('button', { name: '+ 添加资源池' }))
    await user.type(screen.getByLabelText(/资源池名称/), '业务 C')
    await user.type(screen.getByLabelText(/资源池标识/), 'Biz_C')
    await user.click(screen.getByRole('button', { name: '保存' }))
    await waitFor(() => expect(api.createPool).toHaveBeenCalledWith({ code: 'biz_c', name: '业务 C' }))
    expect(await screen.findByText('资源池已创建')).toBeInTheDocument()
  })

  it('renames a pool without changing its code', async () => {
    const user = userEvent.setup()
    renderPage()
    await user.click(within(await findCard('业务 A')).getByRole('button', { name: '修改' }))
    expect(screen.getByLabelText(/资源池标识/)).toBeDisabled()
    const nameInput = screen.getByLabelText(/资源池名称/)
    await user.clear(nameInput)
    await user.type(nameInput, '业务 A2')
    await user.click(screen.getByRole('button', { name: '保存' }))
    await waitFor(() => expect(api.updatePool).toHaveBeenCalledWith('p1', { name: '业务 A2' }))
  })

  it('normalizes member usernames before saving', async () => {
    const user = userEvent.setup()
    renderPage()
    await user.click(within(await findCard('业务 A')).getByRole('button', { name: '成员' }))
    const textarea = screen.getByLabelText(/成员用户名/)
    expect(textarea).toHaveValue('alice\nbob')
    await user.clear(textarea)
    await user.type(textarea, 'Zed, bob；Alice{enter}bob')
    await user.click(screen.getByRole('button', { name: '保存' }))
    await waitFor(() => expect(api.setPoolMembers).toHaveBeenCalledWith('p1', ['alice', 'bob', 'zed']))
    expect(await screen.findByText('成员已更新')).toBeInTheDocument()
  })

  it('assigns workers and warns when moving one from another dedicated pool', async () => {
    const user = userEvent.setup()
    renderPage()
    await user.click(within(await findCard('业务 A')).getByRole('button', { name: '工作节点' }))
    expect(screen.getByRole('checkbox', { name: /w1/ })).toBeChecked()
    expect(screen.getByRole('checkbox', { name: /w2/ })).not.toBeChecked()
    expect(screen.getByText('当前属于 业务 B，勾选后将移入')).toBeInTheDocument()
    await user.click(screen.getByRole('checkbox', { name: /w4/ }))
    await user.click(screen.getByRole('checkbox', { name: /w3/ }))
    await user.click(screen.getByRole('button', { name: '保存' }))
    await waitFor(() => expect(api.setPoolWorkers).toHaveBeenCalledWith('p1', ['w1', 'w3']))
  })

  it('shows the API error when saving fails', async () => {
    api.setPoolMembers.mockRejectedValue(new Error('user bob already belongs to pool biz_b'))
    const user = userEvent.setup()
    renderPage()
    await user.click(within(await findCard('业务 A')).getByRole('button', { name: '成员' }))
    await user.click(screen.getByRole('button', { name: '保存' }))
    expect(await screen.findByText('保存失败: user bob already belongs to pool biz_b')).toBeInTheDocument()
    expect(screen.getByText('编辑成员：业务 A')).toBeInTheDocument()
  })

  it('deletes a pool after confirmation', async () => {
    const user = userEvent.setup()
    renderPage()
    await user.click(within(await findCard('业务 B')).getByRole('button', { name: '删除' }))
    await waitFor(() => expect(api.deletePool).toHaveBeenCalledWith('p2'))
    expect(dialogs.confirmDialog).toHaveBeenCalledWith(expect.objectContaining({ message: '确认删除资源池“业务 B”？' }))
    expect(await screen.findByText('资源池已删除')).toBeInTheDocument()
  })

  it('does not delete when confirmation is cancelled', async () => {
    dialogs.confirmDialog.mockResolvedValue(false)
    const user = userEvent.setup()
    renderPage()
    await user.click(within(await findCard('业务 B')).getByRole('button', { name: '删除' }))
    await waitFor(() => expect(dialogs.confirmDialog).toHaveBeenCalled())
    expect(api.deletePool).not.toHaveBeenCalled()
  })
})
