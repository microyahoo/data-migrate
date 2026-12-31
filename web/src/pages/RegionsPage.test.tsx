import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter } from 'react-router-dom'
import { RegionsPage } from './RegionsPage'
import { ToastViewport } from '@/components/shared/Toast'
import { useAuthStore } from '@/stores/auth'

const api = vi.hoisted(() => ({
  listRegions: vi.fn(),
  listWorkers: vi.fn(),
  listAllRemotes: vi.fn(),
  createRegion: vi.fn(),
  updateRegion: vi.fn(),
  deleteRegion: vi.fn(),
  setRegionLandingTarget: vi.fn(),
  clearRegionLandingTarget: vi.fn(),
}))
const dialogs = vi.hoisted(() => ({
  confirmDialog: vi.fn(),
  alertDialog: vi.fn(),
}))

vi.mock('@/api/regions', () => api)
vi.mock('@/api/workers', () => ({ listWorkers: api.listWorkers }))
vi.mock('@/api/remotes', () => ({ listAllRemotes: api.listAllRemotes }))
vi.mock('@/components/shared/ConfirmDialog', () => dialogs)

const regions = {
  items: [
    { id: 'r1', code: 'hz', name: '杭州', built_in: false, created_at: '2026-09-04T00:00:00Z' },
    { id: 'r2', code: 'sh', name: '上海', built_in: false, created_at: '2026-09-04T00:00:00Z' },
  ],
}

const workers = [
  { id: 'w1', status: 'online', connection_state: 'connected', health_state: 'healthy', scheduling_disabled: false, region: 'hz' },
  { id: 'w2', status: 'online', connection_state: 'connected', health_state: 'healthy', scheduling_disabled: true, region: 'hz' },
  { id: 'w3', status: 'offline', connection_state: 'disconnected', health_state: 'unknown', scheduling_disabled: false, region: 'hz' },
  { id: 'w4', status: 'online', connection_state: 'connected', health_state: 'healthy', scheduling_disabled: false, region: 'sh' },
]

const remotes = [
  { id: 'rem1', name: 's3-hz', type: 's3', params: { dm_region: 'hz' }, created_at: '2026-09-04T00:00:00Z', updated_at: '2026-09-04T00:00:00Z' },
  { id: 'rem2', name: 'local-hz', type: 'local', params: { dm_region: 'hz' }, created_at: '2026-09-04T00:00:00Z', updated_at: '2026-09-04T00:00:00Z' },
  { id: 'rem3', name: 's3-sh', type: 's3', params: { dm_region: 'sh' }, created_at: '2026-09-04T00:00:00Z', updated_at: '2026-09-04T00:00:00Z' },
]

function renderPage() {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const utils = render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={['/regions']}>
        <RegionsPage />
        <ToastViewport />
      </MemoryRouter>
    </QueryClientProvider>,
  )
  return { ...utils, queryClient }
}

beforeEach(() => {
  vi.clearAllMocks()
  useAuthStore.setState({
    user: { username: 'admin', is_admin: true },
    capabilities: {},
    loading: false,
  })
  api.listRegions.mockResolvedValue(regions)
  api.listWorkers.mockResolvedValue(workers)
  api.listAllRemotes.mockResolvedValue(remotes)
  api.setRegionLandingTarget.mockResolvedValue(undefined)
  api.clearRegionLandingTarget.mockResolvedValue(undefined)
  dialogs.confirmDialog.mockResolvedValue(true)
})

describe('RegionsPage', () => {
  it('renders region list', async () => {
    renderPage()
    expect(await screen.findByText('杭州')).toBeInTheDocument()
    expect(screen.getByText('上海')).toBeInTheDocument()
    expect(screen.getByText('hz')).toBeInTheDocument()
    expect(screen.getAllByRole('article')).toHaveLength(2)
    expect(screen.queryByRole('table')).not.toBeInTheDocument()
  })

  it('shows schedulable worker and remote counts per region', async () => {
    renderPage()
    const hangzhou = (await screen.findByText('杭州')).closest('article')!
    const shanghai = screen.getByText('上海').closest('article')!
    expect(within(hangzhou).getByLabelText('1 / 3')).toBeInTheDocument()
    expect(within(hangzhou).getByLabelText('1 / 3').querySelector('.text-success')).toBeInTheDocument()
    expect(hangzhou.querySelectorAll('dd')[1]).toHaveTextContent('2')
    expect(within(shanghai).getByLabelText('1 / 1')).toBeInTheDocument()
    expect(shanghai.querySelectorAll('dd')[1]).toHaveTextContent('1')
    expect(within(hangzhou).queryByRole('link')).not.toBeInTheDocument()
  })

  it('refreshes region, worker, and remote data together', async () => {
    const user = userEvent.setup()
    const { queryClient } = renderPage()
    await screen.findByText('杭州')
    const initialCalls = {
      regions: api.listRegions.mock.calls.length,
      workers: api.listWorkers.mock.calls.length,
      remotes: api.listAllRemotes.mock.calls.length,
    }
    await user.click(screen.getByRole('button', { name: /刷新/ }))
    await waitFor(() => {
      expect(api.listRegions.mock.calls.length).toBeGreaterThan(initialCalls.regions)
      expect(api.listWorkers.mock.calls.length).toBeGreaterThan(initialCalls.workers)
      expect(api.listAllRemotes.mock.calls.length).toBeGreaterThan(initialCalls.remotes)
    })
    expect(queryClient.getQueryData(['remotes', 'region-counts'])).toEqual(remotes)
  })

  it('creates a region with trimmed lowercased code', async () => {
    const user = userEvent.setup()
    api.createRegion.mockResolvedValue({ id: 'r3', code: 'bj', name: '北京', built_in: false })
    renderPage()
    await screen.findByText('杭州')
    await user.click(screen.getByRole('button', { name: /添加区域/ }))
    await user.type(screen.getByPlaceholderText('如 华为云'), '北京')
    await user.type(screen.getByPlaceholderText('如 huawei'), 'BJ')
    await user.click(screen.getByRole('button', { name: '保存区域' }))
    await waitFor(() => expect(api.createRegion).toHaveBeenCalledWith({ code: 'bj', name: '北京', manifest_dir: '' }))
    expect(await screen.findByText('区域已创建')).toBeInTheDocument()
  })

  it('shows warning when code or name missing', async () => {
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('杭州')
    await user.click(screen.getByRole('button', { name: /添加区域/ }))
    await user.click(screen.getByRole('button', { name: '保存区域' }))
    expect(api.createRegion).not.toHaveBeenCalled()
    expect(await screen.findByText('请填写区域名称和标识')).toBeInTheDocument()
  })

  it('edits region name via prefilled form', async () => {
    const user = userEvent.setup()
    api.updateRegion.mockResolvedValue({})
    renderPage()
    await screen.findByText('杭州')
    await user.click(screen.getAllByRole('button', { name: '修改' })[0])
    const nameInput = screen.getByPlaceholderText('如 华为云') as HTMLInputElement
    await user.clear(nameInput)
    await user.type(nameInput, '杭州西')
    await user.click(screen.getByRole('button', { name: '保存区域' }))
    await waitFor(() => expect(api.updateRegion).toHaveBeenCalledWith('r1', { code: 'hz', name: '杭州西', manifest_dir: '' }))
  })

  it('deletes region after confirm', async () => {
    const user = userEvent.setup()
    api.deleteRegion.mockResolvedValue({})
    renderPage()
    await screen.findByText('杭州')
    await user.click(screen.getAllByRole('button', { name: '删除' })[0])
    await waitFor(() => expect(api.deleteRegion).toHaveBeenCalledWith('r1'))
    expect(await screen.findByText('区域已删除')).toBeInTheDocument()
  })

  it('shows empty state', async () => {
    api.listRegions.mockResolvedValue({ items: [] })
    renderPage()
    expect(await screen.findByText('暂无区域')).toBeInTheDocument()
  })

  it('shows and updates a region default landing target', async () => {
    const user = userEvent.setup()
    api.listRegions.mockResolvedValue({
      items: [
        {
          ...regions.items[0],
          landing_target: { remote_id: 'rem1', remote_name: 's3-hz', bucket: 'archive-a' },
        },
        regions.items[1],
      ],
    })
    renderPage()
    expect(await screen.findByText('s3-hz:archive-a')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: '修改默认目标端' }))
    await user.click(screen.getByRole('button', { name: '保存默认归档目标端' }))
    await waitFor(() => expect(api.setRegionLandingTarget).toHaveBeenCalledWith('hz', {
      remote_id: 'rem1',
      bucket: 'archive-a',
    }))
  })

  it('sets a default landing target and pre-fills the selected remote bucket', async () => {
    const user = userEvent.setup()
    api.listAllRemotes.mockResolvedValue([
      ...remotes,
      {
        id: 'rem4',
        name: 's3-hz-2',
        type: 's3',
        params: { dm_region: 'hz', dm_landing_bucket: 'seed-bucket' },
        created_at: '2026-09-04T00:00:00Z',
        updated_at: '2026-09-04T00:00:00Z',
      },
    ])
    renderPage()
    const buttons = await screen.findAllByRole('button', { name: '设置默认目标端' })
    await user.click(buttons[0])
    const regionSelect = screen.getByRole('combobox', { name: /目标端区域/ }) as HTMLSelectElement
    // 未选择区域时目标远端不可选，避免跨区域同名远端混淆。
    expect(screen.getByRole('combobox', { name: /目标远端/ })).toBeDisabled()
    await user.selectOptions(regionSelect, 'hz')
    expect(screen.getByRole('combobox', { name: /目标远端/ })).toBeEnabled()
    const targetSelect = screen.getAllByRole('combobox').find((select) =>
      Array.from((select as HTMLSelectElement).options).some((option) => option.textContent === 's3-hz-2'),
    ) as HTMLSelectElement
    await user.selectOptions(targetSelect, 'rem4')
    expect(screen.getByPlaceholderText('如 cfs-archive')).toHaveValue('seed-bucket')
    await user.click(screen.getByRole('button', { name: '保存默认归档目标端' }))
    await waitFor(() => expect(api.setRegionLandingTarget).toHaveBeenCalledWith('hz', {
      remote_id: 'rem4',
      bucket: 'seed-bucket',
    }))
  })

  it('filters landing target remotes by the chosen region', async () => {
    const user = userEvent.setup()
    api.listAllRemotes.mockResolvedValue([
      ...remotes,
      { id: 'rem9', name: 's3-hz', type: 's3', params: { dm_region: 'sh' }, created_at: '2026-09-04T00:00:00Z', updated_at: '2026-09-04T00:00:00Z' },
    ])
    renderPage()
    const buttons = await screen.findAllByRole('button', { name: '设置默认目标端' })
    await user.click(buttons[0])
    const regionSelect = screen.getByRole('combobox', { name: /目标端区域/ }) as HTMLSelectElement
    await user.selectOptions(regionSelect, 'hz')
    const targetSelect = screen.getByRole('combobox', { name: /目标远端/ }) as HTMLSelectElement
    expect(Array.from(targetSelect.options).map((option) => option.value)).toEqual(['', 'rem1'])
    await user.selectOptions(regionSelect, 'sh')
    expect(Array.from(targetSelect.options).map((option) => option.value)).toEqual(['', 'rem3', 'rem9'])
    // Switching regions clears a remote chosen from the previous region.
    await user.selectOptions(targetSelect, 'rem9')
    await user.selectOptions(regionSelect, 'hz')
    expect((screen.getByRole('combobox', { name: /目标远端/ }) as HTMLSelectElement).value).toBe('')
  })

  it('clears a region default landing target after confirmation', async () => {
    const user = userEvent.setup()
    api.listRegions.mockResolvedValue({
      items: [
        {
          ...regions.items[0],
          landing_target: { remote_id: 'rem1', remote_name: 's3-hz', bucket: 'archive-a' },
        },
        regions.items[1],
      ],
    })
    renderPage()
    await screen.findByText('s3-hz:archive-a')
    await user.click(screen.getByRole('button', { name: '清除' }))
    await waitFor(() => expect(api.clearRegionLandingTarget).toHaveBeenCalledWith('hz'))
  })
})

it('warns prominently when a region has no manifest_dir', async () => {
  renderPage()
  expect(await screen.findByText(/未配置 manifest_dir/)).toBeInTheDocument()
})
