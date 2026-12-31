import { describe, it, expect, vi, beforeEach } from 'vitest'
import { act, render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter } from 'react-router-dom'
import { WorkersPage } from './WorkersPage'
import { useAuthStore } from '@/stores/auth'
import { ToastViewport } from '@/components/shared/Toast'
import type { Worker } from '@/api/types'

const api = vi.hoisted(() => ({
  listWorkers: vi.fn(),
  upgradeWorkerAgent: vi.fn(),
  getWorkerUpgrade: vi.fn(),
  createWorkerUpgradeBatch: vi.fn(),
  getWorkerUpgradeBatch: vi.fn(),
  releaseWorkerUpgradeSlot: vi.fn(),
  deleteWorker: vi.fn(),
  setWorkerScheduling: vi.fn(),
}))
const dialogs = vi.hoisted(() => ({
  confirmDialog: vi.fn(),
  alertDialog: vi.fn(),
}))

vi.mock('@/api/workers', () => api)
vi.mock('@/components/shared/ConfirmDialog', () => dialogs)
vi.mock('@/api/regions', () => ({
  listRegions: vi.fn().mockResolvedValue({
    items: [
      { id: 'r1', code: 'hz', name: '杭州', built_in: false },
      { id: 'r2', code: 'sh', name: '上海', built_in: false },
    ],
  }),
}))
const poolsApi = vi.hoisted(() => ({
  DEFAULT_POOL: 'default',
  listPools: vi.fn(),
}))
vi.mock('@/api/pools', () => poolsApi)

function loginAsAdmin() {
  useAuthStore.setState({
    user: { username: 'admin', is_admin: true, capabilities: { 'worker.update': true, 'worker.delete': true } },
    capabilities: { 'worker.update': true, 'worker.delete': true },
    loading: false,
  })
}

function makeWorker(overrides: Partial<Worker>): Worker {
  return {
    id: 'w1',
    rc_addr: 'rc1',
    status: 'online',
    active_shards: 1,
    last_seen: '2026-09-04T00:00:00Z',
    scheduling_disabled: false,
    max_shards: 8,
    node_uid: 'node-1',
    ip_address: '10.0.0.1',
    agent_version: 'v1.2.0',
    rclone_version: 'v1.60',
    region: 'hz',
    connection_state: 'connected',
    health_state: 'healthy',
    scheduling_state: 'enabled',
    ...overrides,
  }
}

const workers: Worker[] = [
  makeWorker({ id: 'w1', node_uid: 'node-1', region: 'hz', connection_state: 'connected', ip_address: '10.0.0.1' }),
  makeWorker({ id: 'w2', node_uid: 'node-2', region: 'sh', connection_state: 'connected', scheduling_disabled: true, scheduling_state: 'disabled', ip_address: '10.0.0.2' }),
  makeWorker({ id: 'w3', node_uid: 'node-3', region: 'hz', status: 'offline', connection_state: 'disconnected', health_state: 'unknown', ip_address: '10.0.0.3' }),
  makeWorker({ id: 'w5', node_uid: 'node-5', region: 'hz', status: 'online', connection_state: 'disconnected', health_state: 'unknown', ip_address: '10.0.0.5' }),
  makeWorker({ id: 'w4', node_uid: 'node-4', region: 'sh', connection_state: 'connected', health_state: 'unhealthy', health_reason: 'missing_region', ip_address: '10.0.0.4' }),
]

function renderPage(path = '/workers') {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const utils = render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={[path]}>
        <WorkersPage />
        <ToastViewport />
      </MemoryRouter>
    </QueryClientProvider>,
  )
  return { ...utils, queryClient }
}

beforeEach(() => {
  vi.clearAllMocks()
  useAuthStore.setState({
    user: { username: 'alice', capabilities: { 'worker.update': true, 'worker.delete': true } },
    capabilities: { 'worker.update': true, 'worker.delete': true },
    loading: false,
  })
  api.getWorkerUpgrade.mockResolvedValue({ upgrade: null })
  api.listWorkers.mockResolvedValue(workers)
  poolsApi.listPools.mockResolvedValue({
    items: [
      { id: 'p0', code: 'default', name: '默认资源池', built_in: true, members: [], worker_ids: [] },
      { id: 'p1', code: 'biz_a', name: '业务 A', built_in: false, members: ['alice'], worker_ids: ['w2'] },
    ],
  })
  dialogs.confirmDialog.mockResolvedValue(true)
  dialogs.alertDialog.mockResolvedValue(undefined)
})

describe('WorkersPage', () => {
  it('显示磁盘剩余空间告警，保留零字节', async () => {
    api.listWorkers.mockResolvedValueOnce([makeWorker({ resource_summary: {
      sample_state: 'fresh', availability_state: 'complete', coverage_state: 'complete',
      pressure_state: 'critical', connected: true, collection_error_count: 0, window_valid_duration_seconds: 60,
      pressure_reasons: [{ resource: 'filesystem_available', mount_point: '/data', available_bytes: 0, threshold_bytes: 10737418240 }],
    } })])
    renderPage()
    expect(await screen.findByText('/data 可用 0 B，低于 10.00 GiB')).toBeInTheDocument()
  })

  it('批量操作跳过不健康和系统禁调度节点，刷新后清理已移除的选择', async () => {
    const eligible = makeWorker({ id: 'ok' })
    api.listWorkers.mockResolvedValue([
      eligible, makeWorker({ id: 'bad', health_state: 'unhealthy' }),
      makeWorker({ id: 'blocked', scheduling_disabled: true, scheduling_reason: 'remote_config_pending' }),
    ])
    const { queryClient } = renderPage()
    await screen.findByText('ok')
    await userEvent.click(within(screen.getByRole('table')).getAllByRole('checkbox')[0])
    const bar = screen.getByText(/已选 3 个工作节点/).closest('div') as HTMLElement
    await userEvent.click(within(bar).getByRole('button', { name: '禁止调度' }))
    expect(api.setWorkerScheduling).toHaveBeenCalledTimes(1)
    expect(api.setWorkerScheduling).toHaveBeenCalledWith('ok', true)
    expect(await screen.findByText(/已选 2 个工作节点/)).toBeInTheDocument()
    api.listWorkers.mockResolvedValue([eligible])
    await act(async () => { await queryClient.invalidateQueries({ queryKey: ['workers'] }) })
    await waitFor(() => expect(screen.queryByText(/已选 2 个工作节点/)).not.toBeInTheDocument())
  })

  it('标识过期采样，刷新失败时保留数据并提示', async () => {
    api.listWorkers.mockResolvedValueOnce([makeWorker({
      connection_state: 'connected', status: 'online',
      resource_summary: {
        sample_state: 'stale', availability_state: 'complete', coverage_state: 'complete',
        pressure_state: 'critical', connected: true, cpu_utilization_ratio: 0.25,
        collection_error_count: 0, window_valid_duration_seconds: 60,
      },
    })]).mockRejectedValueOnce(new Error('network'))
    const { queryClient } = renderPage()
    expect(await screen.findByText('采样已过期')).toBeInTheDocument()
    expect(screen.queryByText('资源压力严重')).not.toBeInTheDocument()
    await act(async () => { await queryClient.invalidateQueries({ queryKey: ['workers'] }) })
    expect(await screen.findByText(/节点刷新失败/)).toBeInTheDocument()
    expect(screen.getByText('采样已过期')).toBeInTheDocument()
  })

  it('按服务端最近通信时间显示相对时间，资源采样时间独立', async () => {
    const date = new Date(Date.now() - 185_000)
    api.listWorkers.mockResolvedValue([makeWorker({
      last_seen: date.toISOString(), metrics_sampled_at: new Date().toISOString(),
    })])
    renderPage()
    const time = await screen.findByText('3 分钟前')
    expect(time).toHaveAttribute('datetime', date.toISOString())
    expect(time).toHaveAttribute('title', date.toLocaleString('zh-CN', { hour12: false }))
  })

  it('pins selected eligible releases, submits the concurrency limit and links failed workers to retry', async () => {
    loginAsAdmin()
    api.listWorkers.mockResolvedValue([
      makeWorker({ id: 'a', upgrade_available: true, available_agent_version: 'hash-a', agent_capabilities: ['agent_upgrade_v1'] }),
      makeWorker({ id: 'b', upgrade_available: true, available_agent_version: 'v2', agent_capabilities: ['agent_upgrade_v1'] }),
      makeWorker({ id: 'legacy', upgrade_available: true, available_agent_version: 'v2' }),
    ])
    const items = [{ worker_id: 'a', target_version: 'hash-a', status: 'failed' }, { worker_id: 'b', target_version: 'v2', status: 'waiting' }]
    const batch = { batch_id: 'abe690ae-ab14-4184-952d-57b1250aac69', max_concurrent: 2, items }
    api.createWorkerUpgradeBatch.mockResolvedValue(batch)
    api.getWorkerUpgradeBatch.mockResolvedValue(batch)
    renderPage()
    await screen.findByText('legacy')
    const user = userEvent.setup()
    await user.click(within(screen.getAllByRole('row')[0]).getByRole('checkbox'))
    const max = screen.getByRole('spinbutton', { name: '升级最大并发' })
    await user.clear(max)
    await user.type(max,'2')
    await user.click(screen.getByRole('button', { name: '批量升级 Agent（2 台）' }))
    await screen.findByText('等待批次名额')
    expect(api.createWorkerUpgradeBatch).toHaveBeenCalledWith(expect.any(String),2,[
      { worker_id: 'a', target_version: 'hash-a' }, { worker_id: 'b', target_version: 'v2' },
    ])
    expect(screen.getByRole('link', { name: '查看并单独重试' })).toHaveAttribute('href','/workers/a')
  })

  it('releases only the selected overdue batch command and keeps its outcome visible', async () => {
    loginAsAdmin()
    const batch = { batch_id: 'batch-a', max_concurrent: 2, items: [
      { worker_id: 'a', command_id: 'old-a', target_version: 'v2', status: 'unknown' },
      { worker_id: 'b', command_id: 'active-b', target_version: 'v2', status: 'running' },
    ] }
    api.getWorkerUpgradeBatch.mockResolvedValue(batch)
    api.releaseWorkerUpgradeSlot.mockResolvedValue({ ...batch, items: [{ ...batch.items[0], slot_released: true }, batch.items[1]] })
    renderPage('/workers?upgrade_batch=batch-a')
    const button = await screen.findByRole('button', { name: '释放名额' })
    const user = userEvent.setup()
    dialogs.confirmDialog.mockResolvedValueOnce(false)
    await user.click(button)
    expect(api.releaseWorkerUpgradeSlot).not.toHaveBeenCalled()
    await user.click(button)
    await screen.findByText('名额已释放')
    expect(api.releaseWorkerUpgradeSlot).toHaveBeenCalledWith('batch-a', 'old-a')
    expect(screen.getByText('结果待确认')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: '释放名额' })).not.toBeInTheDocument()
  })

  it('renders worker table with region names and badges', async () => {
    renderPage()
    expect(await screen.findByText('node-1')).toBeInTheDocument()
    expect(screen.getByText('10.0.0.1')).toBeInTheDocument()
    expect(screen.getAllByText('杭州').length).toBeGreaterThan(0)
    expect(screen.getAllByText('在线').length).toBeGreaterThan(0)
    expect(screen.getByText('不健康')).toBeInTheDocument()
    expect(screen.getByText('区域缺失（Agent 未配置 region）')).toBeVisible()
    expect(screen.queryByText('新鲜')).not.toBeInTheDocument()
    expect(screen.queryByText('正常')).not.toBeInTheDocument()
    expect(screen.queryByText(/数据质量/)).not.toBeInTheDocument()
    expect(screen.queryByText(/覆盖/)).not.toBeInTheDocument()
  })

  it('filters the list by the upgrade status reported by the server', async () => {
    api.listWorkers.mockResolvedValue([
      makeWorker({ id: 'with-release', upgrade_available: true, available_agent_version: 'v1.3.0' }),
      makeWorker({ id: 'legacy-worker' }),
      makeWorker({ id: 'branch-build', agent_capabilities: ['agent_upgrade_v1'], agent_version: '7361d4912345', available_agent_version: 'v0.5.4', upgrade_available: true }),
      makeWorker({ id: 'matching-build', agent_version: 'v0.5.4', available_agent_version: 'v0.5.4', upgrade_available: false }),
    ])
    renderPage()
    const release = await screen.findByRole('link', { name: /with-release/ })
    expect(release).toHaveAccessibleDescription('有可升级版本 · v1.3.0 · 需在节点执行安装命令')
    expect(screen.getByRole('link', { name: 'branch-build' })).toHaveAccessibleDescription('有可升级版本 · v0.5.4 · 可远程升级')
    expect(screen.getByRole('link', { name: 'matching-build' })).not.toHaveAttribute('aria-describedby')
    expect(screen.queryByRole('button', { name: 'Agent升级' })).not.toBeInTheDocument()
    const user = userEvent.setup()
    const filter = screen.getByRole('button', { name: /^可升级\s*2$/, pressed: false })
    await user.click(filter)
    expect(filter).toHaveAttribute('aria-pressed', 'true')
    expect(screen.queryByText('legacy-worker')).not.toBeInTheDocument()
    expect(screen.queryByText('matching-build')).not.toBeInTheDocument()
    expect(screen.getByText('branch-build')).toBeInTheDocument()
    expect(screen.getByText('with-release')).toBeInTheDocument()
    await user.click(filter)
    expect(filter).toHaveAttribute('aria-pressed', 'false')
    expect(screen.getByText('matching-build')).toBeInTheDocument()
  })

  it('confirms a single Agent upgrade for the selected capable Worker', async () => {
    loginAsAdmin()
    const release = { available_agent_version: 'v2', upgrade_available: true }
    api.listWorkers.mockResolvedValue([
      makeWorker({ id: 'supported', ...release, agent_capabilities: ['agent_upgrade_v1'] }),
      makeWorker({ id: 'manual', ...release }),
    ])
    api.upgradeWorkerAgent.mockResolvedValue({ upgrade: { target_version: 'v2', status: 'queued' } })
    renderPage()
    const action = await screen.findByRole('button', { name: 'Agent升级' })
    await waitFor(() => expect(action).toBeEnabled())
    expect(action.parentElement?.lastElementChild).toBe(action)
    dialogs.confirmDialog.mockResolvedValueOnce(false)
    await userEvent.click(action)
    expect(api.upgradeWorkerAgent).not.toHaveBeenCalled()
    await userEvent.click(action)
    expect(api.upgradeWorkerAgent).toHaveBeenCalledWith('supported', 'v2')
    expect(await screen.findByText('supported · 等待投递')).toBeInTheDocument()
    expect(action).toHaveTextContent('等待投递')
    expect(action).toBeDisabled()
  })

  it.each([['failed', '升级失败'], ['rolled_back', '已回滚'], ['interrupted', '升级中断'], ['expired', '请求已过期']])(
    'shows the detail link when the single upgrade submitted here ends as %s', async (status, label) => {
      loginAsAdmin()
      const worker = makeWorker({ upgrade_available: true, available_agent_version: 'v2', agent_capabilities: ['agent_upgrade_v1'] })
      const command = { command_id: 'this-command', target_version: 'v2' }
      api.listWorkers.mockResolvedValue([worker])
      api.getWorkerUpgrade.mockResolvedValue({ upgrade: { ...command, command_id: 'older-command', status } })
      api.upgradeWorkerAgent.mockResolvedValue({ upgrade: { ...command, status: 'queued' } })
      const { queryClient } = renderPage()
      const action = await screen.findByRole('button', { name: 'Agent升级' })
      await waitFor(() => expect(action).toBeEnabled())
      expect(screen.queryByRole('link', { name: '查看详情' })).toBeNull()
      await userEvent.click(action)
      await screen.findByRole('button', { name: '等待投递' })
      api.getWorkerUpgrade.mockResolvedValue({ upgrade: { ...command, status } })
      await act(async () => { await queryClient.invalidateQueries({ queryKey: ['worker-upgrade', worker.id] }) })
      const details = await screen.findByRole('link', { name: '查看详情' })
      expect(details).toHaveAttribute('href', '/workers/w1')
      expect(details.parentElement).toHaveTextContent(label)
      expect(action).toBeEnabled()
    },
  )

  it.each([['waiting', '等待批次名额'], ['queued', '等待投递'], ['running', '升级中']])(
    'disables the row upgrade action while the server reports %s', async (status, label) => {
      loginAsAdmin()
      api.listWorkers.mockResolvedValue([makeWorker({
        upgrade_available: true, available_agent_version: 'v2', agent_capabilities: ['agent_upgrade_v1'],
      })])
      api.getWorkerUpgrade.mockResolvedValue({ upgrade: { status, target_version: 'v2' } })
      renderPage()
      const action = await screen.findByRole('button', { name: label })
      expect(action).toBeDisabled()
      expect(action.parentElement?.lastElementChild).toBe(action)
      await userEvent.click(action)
      expect(dialogs.confirmDialog).not.toHaveBeenCalled()
    },
  )

  it('discovers active upgrades on first load even when the Workers have no version difference to report', async () => {
    loginAsAdmin()
    api.listWorkers.mockResolvedValue([
      makeWorker({ id: 'restarting', status: 'offline', connection_state: 'disconnected', upgrade_available: false }),
      makeWorker({ id: 'reconnected', agent_version: 'v2', available_agent_version: 'v2', upgrade_available: false }),
    ])
    api.getWorkerUpgrade.mockImplementation(async (id: string) => ({
      upgrade: id === 'restarting' ? { status: 'running' } : { status: 'unknown', awaiting_receipt: true },
    }))
    renderPage()
    const restarting = await screen.findByRole('row', { name: /restarting/ })
    const reconnected = screen.getByRole('row', { name: /reconnected/ })
    expect(await within(restarting).findByRole('button', { name: '升级中' })).toBeDisabled()
    expect(await within(reconnected).findByRole('button', { name: '结果待确认' })).toBeDisabled()
  })

  it('keeps following a known upgrade across disconnect and target-version registration until settlement', async () => {
    loginAsAdmin()
    const worker = makeWorker({ upgrade_available: true, available_agent_version: 'v2', agent_capabilities: ['agent_upgrade_v1'] })
    api.listWorkers.mockResolvedValue([worker])
    api.getWorkerUpgrade.mockResolvedValue({ upgrade: { status: 'running', target_version: 'v2' } })
    const { queryClient } = renderPage()
    await screen.findByRole('button', { name: '升级中' })

    for (const updated of [
      { ...worker, upgrade_available: false, connection_state: 'disconnected', agent_capabilities: [] },
      { ...worker, upgrade_available: false, agent_version: 'v2' },
    ]) {
      await act(async () => { queryClient.setQueryData(['workers'], [updated]) })
      await waitFor(() => expect(screen.getByRole('link', { name: worker.id })).not.toHaveAttribute('aria-describedby'))
      expect(screen.getByRole('button', { name: '升级中' })).toBeDisabled()
    }
    api.getWorkerUpgrade.mockResolvedValue({ upgrade: { status: 'rolled_back', target_version: 'v2' } })
    await act(async () => { await queryClient.invalidateQueries({ queryKey: ['worker-upgrade', worker.id] }) })
    await waitFor(() => expect(screen.queryByRole('button', { name: '升级中' })).toBeNull())
    expect(api.getWorkerUpgrade).toHaveBeenCalledTimes(2)
  })

  it.each([true, false])('blocks an unknown upgrade only for its original installation (awaiting receipt: %s)', async (awaitingReceipt) => {
    loginAsAdmin()
    api.listWorkers.mockResolvedValue([makeWorker({
      upgrade_available: true, available_agent_version: 'v2', agent_capabilities: ['agent_upgrade_v1'],
    })])
    api.getWorkerUpgrade.mockResolvedValue({ upgrade: { status: 'unknown', awaiting_receipt: awaitingReceipt } })
    renderPage()
    if (awaitingReceipt) {
      expect(await screen.findByRole('button', { name: '结果待确认' })).toBeDisabled()
    } else {
      await waitFor(() => expect(screen.getByRole('button', { name: 'Agent升级' })).toBeEnabled())
    }
  })

  it('lets an admin retry a failed status read without submitting an upgrade', async () => {
    loginAsAdmin()
    api.listWorkers.mockResolvedValue([makeWorker({
      upgrade_available: true, available_agent_version: 'v2', agent_capabilities: ['agent_upgrade_v1'],
    })])
    api.getWorkerUpgrade.mockRejectedValueOnce(new Error('HTTP 503'))
    renderPage()
    const retry = await screen.findByRole('button', { name: '状态获取失败，重试' })
    expect(retry).toHaveAttribute('title', 'HTTP 503')
    await userEvent.click(retry)
    expect(await screen.findByRole('button', { name: 'Agent升级' })).toBeEnabled()
    expect(api.upgradeWorkerAgent).not.toHaveBeenCalled()
  })

  it('offers a status retry when an offline Worker has no available upgrade', async () => {
    loginAsAdmin()
    api.listWorkers.mockResolvedValue([makeWorker({
      status: 'offline', connection_state: 'disconnected', upgrade_available: false,
    })])
    api.getWorkerUpgrade.mockRejectedValueOnce(new Error('HTTP 503'))
      .mockResolvedValueOnce({ upgrade: { status: 'running' } })
    renderPage()
    await userEvent.click(await screen.findByRole('button', { name: '状态获取失败，重试' }))
    expect(await screen.findByRole('button', { name: '升级中' })).toBeDisabled()
    expect(api.upgradeWorkerAgent).not.toHaveBeenCalled()
  })

  it('shows CPU, memory and one-minute load per available CPU core', async () => {
    api.listWorkers.mockResolvedValue([
      makeWorker({
        resource_summary: {
          sample_state: 'fresh', availability_state: 'complete', coverage_state: 'complete', pressure_state: 'normal', connected: true,
          collection_error_count: 1, window_valid_duration_seconds: 0,
          cpu_utilization_ratio: 0.42, memory_utilization_ratio: 0.53,
          filesystem_max_used_ratio: 0.85, disk_busy_ratio: 0.2, host_load1: 1.23, host_load5: 3, cpu_capacity_cores: 4,
          resource_errors: [{ domain: 'RESOURCE_DOMAIN_CPU', scope_id: 'worker', code: 'COLLECTION_ERROR_CODE_PARSE_ERROR', message: 'invalid counter' }],
        },
      }),
    ])
    renderPage()
    await screen.findByText('node-1')
    expect(screen.getByText('CPU').parentElement).toHaveTextContent('42%')
    expect(screen.getByText('内存').parentElement).toHaveTextContent('53%')
    const load = screen.getByText('负载/核').parentElement
    expect(load).toHaveTextContent('1.23 / 4')
    expect(load).toHaveTextContent('0.31')
    expect(screen.getByText('磁盘').parentElement).toHaveTextContent('85%')
    expect(screen.queryByText(/IO 20%/)).not.toBeInTheDocument()
    expect(screen.queryByText('采集错误 1 项')).not.toBeInTheDocument()
    expect(screen.queryByText(/invalid counter/)).not.toBeInTheDocument()
    expect(screen.queryByText('新鲜')).not.toBeInTheDocument()
    expect(screen.queryByText('正常')).not.toBeInTheDocument()
    expect(screen.queryByText(/数据质量/)).not.toBeInTheDocument()
  })

  it.each([
    [0.8, 0.8, 8, '2.00'],
    [0.801, 0.45, 8.01, '>2.00'],
    [0.25, 0.91, 4, '1.00'],
    [0.9, 0.95, 10, '2.50'],
  ] as const)('highlights only exceeded resource thresholds for CPU %s, memory %s and load %s', async (cpu, memory, load, expectedLoad) => {
    api.listWorkers.mockResolvedValue([makeWorker({
      resource_summary: {
        sample_state: 'fresh', availability_state: 'complete', coverage_state: 'complete', pressure_state: 'normal', connected: true,
        collection_error_count: 0, window_valid_duration_seconds: 0,
        cpu_utilization_ratio: cpu, memory_utilization_ratio: memory, host_load1: load, cpu_capacity_cores: 4,
      },
    })])
    renderPage()
    await screen.findByText('负载/核')
    for (const [label, ratio, color] of [['CPU', cpu, 'bg-brand'], ['内存', memory, 'bg-teal']] as const) {
      const row = screen.getByText(label).parentElement!
      expect(row.querySelector('[aria-hidden="true"] > span')).toHaveClass(ratio > 0.8 ? 'bg-failed' : color)
      expect(within(row).getByText(/%$/).classList.contains('text-failed')).toBe(ratio > 0.8)
    }
    if (cpu === 0.801) expect(screen.getByText('>80%')).toBeInTheDocument()
    const loadRow = screen.getByText('负载/核').parentElement!
    expect(within(loadRow).getByText(expectedLoad).classList.contains('text-failed')).toBe(load > 8)
    expect(within(loadRow).getByText(/\/ 4$/)).not.toHaveClass('text-failed')
  })

  it.each([
    [0, 8, '0.00'],
    [1.25, 0.5, '2.50'],
    [1.25, 0, '—'],
    [1.25, undefined, '—'],
    [undefined, 4, '—'],
  ] as const)('handles load %s and available cores %s', async (load, cores, expected) => {
    api.listWorkers.mockResolvedValue([makeWorker({
      resource_summary: {
        sample_state: 'fresh', availability_state: 'partial', coverage_state: 'partial', pressure_state: 'normal', connected: true,
        collection_error_count: 0, window_valid_duration_seconds: 0,
        cpu_utilization_ratio: 0, host_load1: load, cpu_capacity_cores: cores,
      },
    })])
    renderPage()
    const row = (await screen.findByText('负载/核')).parentElement!
    expect(within(row).getByText(expected)).toBeInTheDocument()
    expect(screen.getByText('CPU').parentElement).toHaveTextContent('0%')
    expect(screen.getByText('内存').parentElement).toHaveTextContent('—')
  })

  it('renders the worker deployment environment and falls back for legacy workers', async () => {
    api.listWorkers.mockResolvedValue([
      makeWorker({
        id: 'container-worker',
        resource_summary: {
          sample_state: 'fresh', availability_state: 'complete', coverage_state: 'complete', pressure_state: 'normal', connected: true,
          collection_error_count: 0, window_valid_duration_seconds: 0,
          environment: 'RESOURCE_ENVIRONMENT_CONTAINER',
        },
      }),
      makeWorker({
        id: 'bare-metal-worker',
        resource_summary: {
          sample_state: 'fresh', availability_state: 'complete', coverage_state: 'complete', pressure_state: 'normal', connected: true,
          collection_error_count: 0, window_valid_duration_seconds: 0,
          environment: 'RESOURCE_ENVIRONMENT_BARE_METAL',
        },
      }),
      makeWorker({ id: 'legacy-worker' }),
    ])
    renderPage()
    expect(await screen.findByText('container-worker')).toBeInTheDocument()
    expect(screen.getByText('容器')).toBeInTheDocument()
    expect(screen.getByText('裸金属')).toBeInTheDocument()
    expect(screen.getByText('未知')).toBeInTheDocument()
  })

  it('shows resource observation downgrade without implying scheduling impact', async () => {
    api.listWorkers.mockResolvedValue([
      makeWorker({
        id: 'legacy-worker',
        resource_summary: {
          sample_state: 'missing',
          availability_state: 'unavailable',
          coverage_state: 'insufficient',
          pressure_state: 'unknown',
          connected: true,
          collection_error_count: 0,
          window_valid_duration_seconds: 0,
          resource_observation_degradation_reason: 'resource_metrics_v2_not_negotiated',
        },
      }),
    ])
    renderPage()
    expect(await screen.findByText('legacy-worker')).toBeInTheDocument()
    expect(screen.queryByText('能力未协商')).not.toBeInTheDocument()
    expect(screen.getByText('资源')).toBeInTheDocument()
  })

  it('filters by region via filter popover', async () => {
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('node-1')
    await user.click(screen.getByRole('button', { name: /区域/ }))
    await user.click(screen.getByRole('button', { name: /上海/ }))
    await user.click(screen.getByRole('button', { name: '完成' }))
    expect(screen.queryByText('node-1')).not.toBeInTheDocument()
    expect(screen.getByText('node-2')).toBeInTheDocument()
  })

  it('filters by connection status pill', async () => {
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('node-1')
    await user.click(screen.getByRole('button', { name: /^离线\s*2$/ }))
    expect(screen.queryByText('node-1')).not.toBeInTheDocument()
    expect(screen.getByText('node-3')).toBeInTheDocument()
  })

  it('searches by worker id', async () => {
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('node-1')
    await user.type(screen.getByPlaceholderText(/搜索/), 'w2')
    expect(screen.queryByText('node-1')).not.toBeInTheDocument()
    expect(screen.getByText('node-2')).toBeInTheDocument()
  })

  it('combines deep-linked worker id, IP address and region filters', async () => {
    renderPage('/workers?worker_id=w2&ip_address=10.0.0.2&region=sh')
    expect(await screen.findByText('node-2')).toBeInTheDocument()
    expect(screen.queryByText('node-1')).not.toBeInTheDocument()
    expect(screen.getByRole('searchbox', { name: '工作节点 ID' })).toHaveValue('w2')
    expect(screen.getByRole('searchbox', { name: 'IP 地址' })).toHaveValue('10.0.0.2')

    const user = userEvent.setup()
    await user.clear(screen.getByRole('searchbox', { name: 'IP 地址' }))
    await user.type(screen.getByRole('searchbox', { name: 'IP 地址' }), '10.0.0.3')
    expect(screen.queryByText('node-2')).not.toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: '清除全部' }))
    expect(await screen.findByText('node-1')).toBeInTheDocument()
    expect(screen.getByRole('searchbox', { name: '工作节点 ID' })).toHaveValue('')
    expect(screen.getByRole('searchbox', { name: 'IP 地址' })).toHaveValue('')
  })

  it('toggles scheduling after confirm on connected worker', async () => {
    const user = userEvent.setup()
    api.setWorkerScheduling.mockResolvedValue({})
    renderPage()
    await screen.findByText('node-1')
    const btns = screen.getAllByRole('button', { name: '禁止调度' })
    await user.click(btns[0])
    await waitFor(() => expect(api.setWorkerScheduling).toHaveBeenCalledWith('w1', true))
  })

  it('reports a rejected resume from the Worker list', async () => {
    api.listWorkers.mockResolvedValue([makeWorker({ scheduling_disabled: true, scheduling_reason: 'operator_disabled' })])
    api.setWorkerScheduling.mockRejectedValueOnce(new Error('upgrade in progress'))
    renderPage()
    await userEvent.click(await screen.findByRole('button', { name: '恢复调度' }))
    expect(await screen.findByText('w1 恢复调度失败：upgrade in progress')).toBeInTheDocument()
  })

  it('disables scheduling action for unhealthy worker', async () => {
    renderPage()
    await screen.findByText('node-1')
    const disabledBtn = screen.getAllByRole('button', { name: '禁止调度' }).find((b) => (b as HTMLButtonElement).disabled)
    expect(disabledBtn).toBeTruthy()
  })

  it('marks contradictory remote-config state as 状态异常 instead of 最新', async () => {
    api.listWorkers.mockResolvedValue([
      makeWorker({
        id: 'w9', node_uid: 'node-9', region: 'hz',
        scheduling_disabled: true, scheduling_state: 'disabled',
        scheduling_reason: 'remote_config_pending',
        effective_config_version: 'sha256-abc', pending_config_version: '',
      }),
    ])
    renderPage()
    expect(await screen.findByText('node-9')).toBeInTheDocument()
    expect(screen.getByText('状态异常')).toBeInTheDocument()
    expect(screen.queryByText('最新')).not.toBeInTheDocument()
    const resumeBtn = screen.getByRole('button', { name: '恢复调度' })
    expect((resumeBtn as HTMLButtonElement).disabled).toBe(true)
  })

  it('disables edit for disconnected worker and keeps delete only on offline rows', async () => {
    renderPage()
    await screen.findByText('node-1')
    // w1 connected -> 修改配置 enabled
    const editButtons = screen.getAllByRole('button', { name: '修改配置' })
    expect(editButtons.some((b) => !(b as HTMLButtonElement).disabled)).toBe(true)
    // w3 is persisted offline and can be deleted; w5 is only disconnected and
    // remains protected until the server marks it offline.
    expect(screen.getAllByRole('button', { name: '删除' })).toHaveLength(1)
  })

  it('shows disconnected online workers as offline but excludes them from cleanup', async () => {
    const user = userEvent.setup()
    api.deleteWorker.mockResolvedValue(undefined)
    renderPage()
    await screen.findByText('node-5')

    expect(screen.getByRole('button', { name: /^离线\s*2$/ })).toBeInTheDocument()
    const cleanup = screen.getByRole('button', { name: /清理离线工作节点/ })
    expect(cleanup).toHaveTextContent('1')

    await user.click(cleanup)
    await waitFor(() => expect(api.deleteWorker).toHaveBeenCalledWith('w3'))
    expect(api.deleteWorker).not.toHaveBeenCalledWith('w5')
    expect(dialogs.confirmDialog).toHaveBeenCalledWith(expect.objectContaining({
      message: expect.anything(),
    }))
  })

  it('opens edit modal and saves config', async () => {
    const user = userEvent.setup()
    api.setWorkerScheduling.mockResolvedValue({})
    renderPage()
    await screen.findByText('node-1')
    const editBtns = screen.getAllByRole('button', { name: '修改配置' })
    await user.click(editBtns[0])
    expect(screen.getByText('修改工作节点配置')).toBeInTheDocument()
    const spin = screen.getByRole('spinbutton')
    await user.clear(spin)
    await user.type(spin, '16')
    await user.click(screen.getByRole('button', { name: '保存' }))
    await waitFor(() => expect(api.setWorkerScheduling).toHaveBeenCalledWith('w1', false, { max_shards: 16, region: 'hz' }))
  })

  it('bulk disables scheduling for selected connected workers', async () => {
    const user = userEvent.setup()
    api.setWorkerScheduling.mockResolvedValue({})
    renderPage()
    await screen.findByText('node-1')
    const checkboxes = within(screen.getByRole('table')).getAllByRole('checkbox')
    await user.click(checkboxes[1])
    await user.click(checkboxes[2])
    const bar = screen.getByText(/已选 2 个工作节点/).closest('div') as HTMLElement
    await user.click(within(bar).getByRole('button', { name: '禁止调度' }))
    await waitFor(() => {
      expect(api.setWorkerScheduling).toHaveBeenCalledWith('w1', true)
      expect(api.setWorkerScheduling).toHaveBeenCalledWith('w2', true)
    })
  })

  it('keeps the failed Worker selected after a partial batch resume', async () => {
    api.setWorkerScheduling.mockResolvedValueOnce({}).mockRejectedValueOnce(new Error('waiting for upgrade'))
    renderPage()
    await screen.findByText('node-1')
    const checkboxes = within(screen.getByRole('table')).getAllByRole('checkbox')
    await userEvent.click(checkboxes[1])
    await userEvent.click(checkboxes[2])
    const bar = screen.getByText(/已选 2 个工作节点/).closest('div') as HTMLElement
    await userEvent.click(within(bar).getByRole('button', { name: '恢复调度' }))
    await waitFor(() => expect(dialogs.alertDialog).toHaveBeenCalled())
    const { message } = dialogs.alertDialog.mock.lastCall![0]
    expect(render(message).getByText('w2：waiting for upgrade')).toBeInTheDocument()
    expect(checkboxes[1]).not.toBeChecked()
    expect(checkboxes[2]).toBeChecked()
  })

  it('cleans up all offline workers after confirmation', async () => {
    const user = userEvent.setup()
    api.deleteWorker.mockResolvedValue(undefined)
    renderPage()
    await screen.findByText('node-1')
    const cleanup = screen.getByRole('button', { name: /清理离线工作节点/ })
    expect(cleanup).toHaveTextContent('1')
    await user.click(cleanup)
    await waitFor(() => expect(api.deleteWorker).toHaveBeenCalledWith('w3'))
    expect(dialogs.confirmDialog).toHaveBeenCalledWith(expect.objectContaining({
      title: '清理离线工作节点',
      message: expect.anything(),
      confirmText: '全部删除',
    }))
    expect(await screen.findAllByText('已清理 1 个离线工作节点')).not.toHaveLength(0)
  })

  it('shows cleanup worker details and paginates the confirmation list', async () => {
    const user = userEvent.setup()
    const offlineWorkers = Array.from({ length: 6 }, (_, index) => makeWorker({
      id: `offline-${index + 1}`,
      node_uid: `node-offline-${index + 1}`,
      ip_address: `10.0.1.${index + 1}`,
      region: index % 2 === 0 ? 'hz' : 'sh',
      status: 'offline',
      connection_state: 'disconnected',
    }))
    api.listWorkers.mockResolvedValue(offlineWorkers)
    api.deleteWorker.mockResolvedValue(undefined)
    renderPage()
    await screen.findByText('node-offline-1')

    await user.click(screen.getByRole('button', { name: /清理离线工作节点/ }))
    const request = dialogs.confirmDialog.mock.calls.at(-1)?.[0]
    const details = render(<>{request.message}</>)
    expect(details.container).toHaveTextContent('offline-1')
    expect(details.container).toHaveTextContent('node-offline-1')
    expect(details.container).toHaveTextContent('10.0.1.1')
    expect(details.container).toHaveTextContent('杭州')
    expect(details.container).not.toHaveTextContent('offline-6')

    const nextPage = details.getAllByRole('button', { name: '›' }).find((button) => !(button as HTMLButtonElement).disabled)
    expect(nextPage).toBeDefined()
    await user.click(nextPage!)
    expect(details.container).toHaveTextContent('offline-6')
    expect(details.container).toHaveTextContent('node-offline-6')
    expect(details.container).toHaveTextContent('10.0.1.6')
    expect(details.container).toHaveTextContent('上海')
  })

  it('clears a search with no matches and restores the list', async () => {
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('node-1')
    const search = screen.getByPlaceholderText('搜索工作节点 ID / NODE NAME / IP...')
    await user.type(search, 'no-match-999')
    await screen.findByText('没有符合条件的工作节点')
    await user.click(screen.getByRole('button', { name: '清除搜索和筛选' }))
    expect(search).toHaveValue('')
    expect(await screen.findByText('node-1')).toBeInTheDocument()
  })

  it('shows empty state', async () => {
    api.listWorkers.mockResolvedValue([])
    renderPage()
    expect(await screen.findByText('暂无工作节点')).toBeInTheDocument()
  })

  it('hides the pool column and selector from non-admins', async () => {
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('node-1')
    expect(screen.queryByRole('columnheader', { name: '资源池' })).not.toBeInTheDocument()
    expect(poolsApi.listPools).not.toHaveBeenCalled()
    await user.click(screen.getAllByRole('button', { name: '修改配置' })[0])
    expect(screen.queryByRole('combobox', { name: '资源池' })).not.toBeInTheDocument()
  })

  it('shows pool names to admins', async () => {
    loginAsAdmin()
    api.listWorkers.mockResolvedValue([
      makeWorker({ id: 'w1', node_uid: 'node-1' }),
      makeWorker({ id: 'w2', node_uid: 'node-2', pool: 'biz_a' }),
    ])
    renderPage()
    await screen.findByText('node-1')
    expect(screen.getByRole('columnheader', { name: '资源池' })).toBeInTheDocument()
    expect(within(screen.getByText('node-2').closest('tr') as HTMLElement).getByText('业务 A')).toBeInTheDocument()
    expect(within(screen.getByText('node-1').closest('tr') as HTMLElement).getByText('默认资源池')).toBeInTheDocument()
  })

  it('lets admins move a worker to another pool from the edit dialog', async () => {
    loginAsAdmin()
    const user = userEvent.setup()
    api.setWorkerScheduling.mockResolvedValue({})
    renderPage()
    await screen.findByText('node-1')
    await user.click(screen.getAllByRole('button', { name: '修改配置' })[0])
    const select = await screen.findByRole('combobox', { name: '资源池' })
    expect(select).toHaveValue('default')
    await waitFor(() => expect(within(select).getByRole('option', { name: '业务 A' })).toBeInTheDocument())
    await user.selectOptions(select, 'biz_a')
    const poolLoads = poolsApi.listPools.mock.calls.length
    await user.click(screen.getByRole('button', { name: '保存' }))
    await waitFor(() => expect(api.setWorkerScheduling).toHaveBeenCalledWith('w1', false, { max_shards: 8, region: 'hz', pool: 'biz_a' }))
    await waitFor(() => expect(poolsApi.listPools.mock.calls.length).toBeGreaterThan(poolLoads))
  })
})

it('清理离线节点限制并发，等待全部请求结束后报告失败', async () => {
  const { runWorkerBatch } = await import('@/lib/workerState')
  const targets = Array.from({ length: 13 }, (_, i) => makeWorker({ id: String(i) }))
  let running = 0
  let peak = 0
  const completed = new Set<string>()
  const failures = await runWorkerBatch(targets, async id => {
    peak = Math.max(peak, ++running)
    await Promise.resolve()
    running--
    completed.add(id)
    if (id === '1' || id === '11') throw new Error('节点已重连')
  })
  expect(peak).toBe(5)
  expect(completed.size).toBe(13)
  expect([...failures.keys()]).toEqual(['1', '11'])
})
