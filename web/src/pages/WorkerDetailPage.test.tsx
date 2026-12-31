import { ApiError } from '@/api/client'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter, Route, Routes } from 'react-router-dom'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { WorkerDetailPage } from './WorkerDetailPage'
import { useAuthStore } from '@/stores/auth'
import type { Worker } from '@/api/types'

const api = vi.hoisted(() => ({
  getWorker: vi.fn(),
  getWorkerUpgrade: vi.fn(),
  upgradeWorkerAgent: vi.fn(),
  getWorkerResources: vi.fn(),
  setWorkerScheduling: vi.fn(),
  deleteWorker: vi.fn(),
}))
const dialogs = vi.hoisted(() => ({
  confirmDialog: vi.fn(),
  alertDialog: vi.fn(),
}))

vi.mock('@/api/workers', () => api)
vi.mock('@/api/regions', () => ({ listRegions: vi.fn().mockResolvedValue({ items: [{ id: 'r1', code: 'hz', name: '杭州' }] }) }))
vi.mock('@/components/shared/ConfirmDialog', () => dialogs)
const poolsApi = vi.hoisted(() => ({
  DEFAULT_POOL: 'default',
  listPools: vi.fn(),
}))
vi.mock('@/api/pools', () => poolsApi)

const worker: Worker = {
  id: 'worker-v2', rc_addr: 'rc', status: 'online', active_shards: 1, last_seen: '2026-09-17T00:00:00Z',
  scheduling_disabled: false, max_shards: 8, region: 'hz', connection_state: 'connected', health_state: 'healthy',
  metrics_sampled_at: '2026-09-17T00:00:00Z', agent_version: 'v1', rclone_version: 'v1',
  resource_summary: {
    sample_state: 'fresh', availability_state: 'complete', coverage_state: 'complete', pressure_state: 'unknown', connected: true,
    environment: 'RESOURCE_ENVIRONMENT_CONTAINER', cgroup_mode: 'CGROUP_MODE_V2', collection_error_count: 1, window_valid_duration_seconds: 0,
    cpu_usage_cores: 0.75, cpu_capacity_cores: 2, cpu_utilization_ratio: 0.375,
    rclone_cpu_usage_cores: 0.02,
    resource_errors: [{ domain: 'RESOURCE_DOMAIN_MEMORY', scope_id: 'worker', code: 'COLLECTION_ERROR_CODE_PARSE_ERROR', message: 'bad memory file' }],
  },
}

function renderPage() {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(<QueryClientProvider client={queryClient}><MemoryRouter initialEntries={['/workers/worker-v2']}><Routes><Route path="/workers/:id" element={<WorkerDetailPage />} /></Routes></MemoryRouter></QueryClientProvider>)
}

beforeEach(() => {
  vi.clearAllMocks()
  useAuthStore.setState({ user: { username: 'alice', capabilities: { 'worker.update': true, 'worker.delete': true } }, capabilities: { 'worker.update': true, 'worker.delete': true }, loading: false })
  api.getWorkerUpgrade.mockResolvedValue({ upgrade: null })
  api.getWorker.mockResolvedValue(worker)
  api.getWorkerResources.mockResolvedValue({ resource_summary: worker.resource_summary, snapshot: {
    service_cgroup: { cpu: { usage_nanoseconds_total: 1_234_567_890, capacity_cores: 2, pressure: { some_avg10: 1.2, full_avg10: 0.3, some_stall_microseconds_total: 10, full_stall_microseconds_total: 2 } }, memory: { current_bytes: 4096, working_set_bytes: 2048, limit_bytes: 8192, oom_total: 1 } },
    rclone_process: { process: { pid: 4242, cpu_usage_nanoseconds_total: 1234, resident_memory_bytes: 1048576, read_bytes_total: 2048, write_bytes_total: 4096, threads: 11 } },
    rclone_info: { rc_address: '127.0.0.1:5572', binary: '/usr/bin/rclone', config_file: '/etc/rclone/rclone.conf', log_file: '/var/lib/dataflux-agent/logs/rclone/rclone.log', log_level: 'INFO', supervise: true, transfer_speed_bytes_per_second: 1048576, bytes_transferred_total: 1073741824, transfers_completed_total: 42, transfers_pending: 2, transfers_in_progress: 1, retry_errors: 0 },
    filesystems: [{ path: '/data', total_bytes: 1000, available_bytes: 150, filesystem_type: 'ext4', inodes_total: 100, inodes_available: 20, mount_source: '/dev/sda1', mount_options: 'rw,relatime', mount_point: '/data' }],
    block_devices: Array.from({ length: 10 }, (_, i) => ({ device_id: `sd${String.fromCharCode(97 + i)}`, read_bytes_total: 100, write_bytes_total: 200, read_ops_total: 3, write_ops_total: 4 })),
    network_interfaces: Array.from({ length: 10 }, (_, i) => ({ interface_id: `eth${i}`, receive_bytes_total: 100, transmit_bytes_total: 200, receive_packets_total: 5, transmit_packets_total: 6, receive_errors_total: 1, transmit_errors_total: 2, receive_drops_total: 3, transmit_drops_total: 4 })),
    host_load: { load1: 1.5, load5: 1.2, load15: 1 },
  }, block_device_busy_ratios: { sda: 0.25 }, block_device_rates: { sda: { read_bytes_per_second: 1024, write_bytes_per_second: 2048, read_iops: 3, write_iops: 4 } }, network_interface_rates: { eth0: { receive_bytes_per_second: 1024, transmit_bytes_per_second: 2048, receive_packets_per_second: 10, transmit_packets_per_second: 20 } }, network_packet_loss_rates: { eth0: { receive: 0.01, transmit: 0.02 } } })
  api.setWorkerScheduling.mockResolvedValue({})
  api.deleteWorker.mockResolvedValue({})
  dialogs.confirmDialog.mockResolvedValue(true)
  dialogs.alertDialog.mockResolvedValue(undefined)
  poolsApi.listPools.mockResolvedValue({
    items: [
      { id: 'p0', code: 'default', name: '默认资源池', built_in: true, members: [], worker_ids: [] },
      { id: 'p1', code: 'biz_a', name: '业务 A', built_in: false, members: ['alice'], worker_ids: ['worker-v2'] },
    ],
  })
})

describe('WorkerDetailPage', () => {
  it('shows the upgrade phase beside the Worker identity', async () => {
    useAuthStore.setState({ user: { username: 'admin', is_admin: true } })
    api.getWorkerUpgrade.mockResolvedValue({ upgrade: { target_version: 'build-123', status: 'running' } })
    renderPage()
    await screen.findByText('升级中')
    expect(screen.getByText('已连接')).toBeInTheDocument()
  })

  it('submits the displayed release only for a capable Worker and shows a rollback', async () => {
    useAuthStore.setState({ user: { username: 'admin', is_admin: true } })
    api.getWorker.mockResolvedValue({ ...worker, available_agent_version: 'build-123', upgrade_available: true, agent_capabilities: ['agent_upgrade_v1'] })
    const receipt = {command_id: 'request', target_version: 'build-123', status: 'rolled_back'}
    api.upgradeWorkerAgent.mockImplementation(async () => {
      api.getWorkerUpgrade.mockResolvedValue({upgrade: receipt})
      return {upgrade: {...receipt, status: 'queued'}}
    })
    renderPage()
    await userEvent.click(await screen.findByRole('button', {name: '升级 Agent'}))
    expect(api.upgradeWorkerAgent).toHaveBeenCalledWith('worker-v2', 'build-123')
    expect(await screen.findByText('build-123 · 已回滚')).toBeInTheDocument()
  })

  it('can upgrade the bundled rclone after an Agent-only rollout', async () => {
    useAuthStore.setState({ user: { username: 'admin', is_admin: true } })
    api.getWorker.mockResolvedValue({ ...worker, agent_version: 'same', available_agent_version: 'same', upgrade_available: false, scheduling_disabled: true,
      scheduling_reason: 'operator_disabled', agent_capabilities: ['agent_upgrade_v1', 'rclone_upgrade_v1'] })
    api.upgradeWorkerAgent.mockResolvedValue({ upgrade: {target_version: 'same', status: 'queued', include_rclone: true} })
    renderPage()
    await userEvent.click(await screen.findByRole('button', {name: '升级 Agent 和 rclone'}))
    await userEvent.click(screen.getByRole('button',{name: '确认升级'}))
    expect(api.upgradeWorkerAgent).toHaveBeenCalledWith('worker-v2','same',true)
  })

  it.each([true, false])('blocks an unknown upgrade only for the installation awaiting its receipt (%s)', async (awaitingReceipt) => {
    useAuthStore.setState({ user: { username: 'admin', is_admin: true } })
    api.getWorker.mockResolvedValue({ ...worker, available_agent_version: 'build', agent_capabilities: ['agent_upgrade_v1', 'rclone_upgrade_v1'] })
    api.getWorkerUpgrade.mockResolvedValue({ upgrade: { target_version: 'build', status: 'unknown', awaiting_receipt: awaitingReceipt } })
    renderPage()
    await screen.findByText('build · 结果待确认')
    const button = screen.getByRole('button', {name: '升级 Agent 和 rclone'})
    if (awaitingReceipt) {
      expect(button).toBeDisabled()
      expect(button).toHaveAccessibleDescription(/正在等待当前 Agent 回报上次升级结果/)
    } else {
      expect(button).toBeEnabled()
    }
  })

  it.each([
    ['running', true, false, true],
    ['unknown', true, true, true],
    ['unknown', true, false, false],
    ['succeeded', true, false, false],
    ['running', false, false, false],
  ] as const)('gates scheduling for %s (rclone %s, awaiting receipt %s)', async (status, includeRclone, awaitingReceipt, blocked) => {
    useAuthStore.setState({ user: { username: 'admin', is_admin: true } })
    api.getWorker.mockResolvedValue({ ...worker, scheduling_disabled: true, scheduling_reason: 'operator_disabled' })
    api.getWorkerUpgrade.mockResolvedValue({ upgrade: { target_version: 'build', status, include_rclone: includeRclone, awaiting_receipt: awaitingReceipt } })
    renderPage()
    await screen.findByText(/build · /)
    const resume = screen.getByRole('button', { name: '恢复调度' })
    if (blocked) {
      expect(resume).toBeDisabled()
      expect(resume).toHaveAccessibleDescription(/请等待 Agent 和 rclone 升级结果/)
    } else {
      expect(resume).toBeEnabled()
    }
  })

  it('shows the server reason when resuming scheduling is rejected before the next poll', async () => {
    api.getWorker.mockResolvedValue({ ...worker, scheduling_disabled: true, scheduling_reason: 'operator_disabled' })
    const reason = 'wait for the Agent and rclone upgrade result before enabling Worker scheduling'
    api.setWorkerScheduling.mockRejectedValueOnce(new Error(reason))
    renderPage()
    await userEvent.click(await screen.findByRole('button', { name: '恢复调度' }))
    expect(dialogs.alertDialog).toHaveBeenCalledWith({ title: '恢复调度失败', message: reason, tone: 'warning' })
  })

  it.each(['failed', 'interrupted', 'rolled_back'])('offers to retry a combined upgrade after %s', async (status) => {
    useAuthStore.setState({ user: { username: 'admin', is_admin: true } })
    api.getWorker.mockResolvedValue({ ...worker, available_agent_version: 'build', scheduling_disabled: true,
      scheduling_reason: 'operator_disabled', agent_capabilities: ['agent_upgrade_v1', 'rclone_upgrade_v1'] })
    api.getWorkerUpgrade.mockResolvedValue({ upgrade: { target_version: 'build', status, include_rclone: true } })
    renderPage()
    await userEvent.click(await screen.findByRole('button', {name: '继续升级 Agent 和 rclone'}))
    expect(screen.getByRole('button', {name: '确认升级'})).toBeEnabled()
  })

  it('renders environment, raw resources, PSI, load and errors', async () => {
    renderPage()
    expect(await screen.findByText('worker-v2')).toBeInTheDocument()
    expect(screen.getByText('容器')).toBeInTheDocument()
    expect(screen.getByText('cgroup v2')).toBeInTheDocument()
    expect(document.querySelector('.breath-dot')).not.toBeNull()
    expect(screen.getByText('可调度')).toBeInTheDocument()
    expect(screen.getByText('最近通信')).toBeInTheDocument()
    expect(screen.getByText('资源采样时间')).toBeInTheDocument()
    expect(screen.getByText('CPU PSI some avg10')).toBeInTheDocument()
    expect(screen.getByText('10.0 μs')).toBeInTheDocument()
    expect(screen.getAllByText('CPU 总量')).toHaveLength(2)
    expect(screen.getByText('CPU 当前使用')).toBeInTheDocument()
    expect(screen.getByText('0.75 cores')).toBeInTheDocument()
    expect(screen.getAllByText('CPU 使用率')).toHaveLength(2)
    expect(screen.getAllByText('37.5%')).toHaveLength(2)
    expect(screen.queryByText('CPU 累计使用')).not.toBeInTheDocument()
    expect(screen.getByText('2 cores')).toBeInTheDocument()
    expect(screen.getByText('内存总量')).toBeInTheDocument()
    expect(screen.getByText('rclone PID')).toBeInTheDocument()
    expect(screen.getByText('4242')).toBeInTheDocument()
    expect(screen.getByText('rclone CPU 使用量')).toBeInTheDocument()
    expect(screen.getByText('20m')).toBeInTheDocument()
    expect(screen.getByText('1.0 MiB')).toBeInTheDocument()
    expect(screen.getAllByText('2.0 KiB').length).toBeGreaterThan(0)
    expect(screen.getAllByText('4.0 KiB').length).toBeGreaterThan(0)
    expect(screen.getByText('rclone 线程')).toBeInTheDocument()
    expect(screen.queryByRole('heading', { name: 'rclone 进程' })).not.toBeInTheDocument()
    expect(screen.getByRole('heading', { name: 'rclone 运行信息' })).toBeInTheDocument()
    expect(screen.getByText('日志路径')).toBeInTheDocument()
    expect(screen.getByText('/var/lib/dataflux-agent/logs/rclone/rclone.log')).toBeInTheDocument()
    expect(screen.getByText('RC 地址')).toBeInTheDocument()
    expect(screen.getByText('127.0.0.1:5572')).toBeInTheDocument()
    expect(screen.getByText('启用（崩溃自动拉起）')).toBeInTheDocument()
    expect(screen.getByText('传输速率')).toBeInTheDocument()
    expect(screen.getByText('1.0 MiB/s')).toBeInTheDocument()
    expect(screen.getByText('42')).toBeInTheDocument()
    expect(screen.getByText('排队中')).toBeInTheDocument()
    expect(screen.queryByText(/最近错误/)).not.toBeInTheDocument()
    expect(screen.queryByRole('heading', { name: '系统负载' })).not.toBeInTheDocument()
    expect(screen.getByText('负载（1/5/15 分钟平均值）')).toBeInTheDocument()
    expect(screen.getByText('1.50 / 1.20 / 1.00')).toBeInTheDocument()
    expect(screen.getByText('总容量')).toBeInTheDocument()
    expect(screen.getByText('文件系统类型')).toBeInTheDocument()
    expect(screen.getByText('ext4')).toBeInTheDocument()
    expect(screen.getByText('/dev/sda1')).toBeInTheDocument()
    const filesystemTable = screen.getByRole('heading', { name: '文件系统 · 1 项' }).closest('section')?.querySelector('table')
    expect(filesystemTable).not.toBeNull()
    expect(within(filesystemTable as HTMLElement).getByRole('columnheader', { name: '挂载源' })).toHaveClass('whitespace-nowrap')
    expect(within(filesystemTable as HTMLElement).getByText('/dev/sda1')).toHaveClass('block', 'truncate')
    expect(screen.queryByRole('heading', { name: /块设备/ })).not.toBeInTheDocument()
    expect(screen.queryByText('磁盘 busy')).not.toBeInTheDocument()
    expect(screen.queryByText(/IOPS/)).not.toBeInTheDocument()
    expect(screen.getByText('系统盘已用').parentElement).toHaveTextContent('—')
    expect(screen.getByText('inode 使用率')).toBeInTheDocument()
    expect(screen.getByText('1000 B')).toBeInTheDocument()
    expect(screen.getByText('150 B')).toBeInTheDocument()
    expect(screen.getByText(/850 B \(85\.0%\)/)).toBeInTheDocument()
    expect(screen.getByText(/bad memory file/)).toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: '总接收字节' })).toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: '总发送字节' })).toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: '接收速率' })).toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: '发送速率' })).toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: '总接收包数' })).toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: '总发送包数' })).toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: '接收包速率' })).toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: '发送包速率' })).toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: '接收丢包率' })).toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: '发送丢包率' })).toBeInTheDocument()
    const networkTable = screen.getByRole('heading', { name: '网络接口 · 10 项' }).closest('section')?.querySelector('table')
    expect(networkTable).not.toBeNull()
    expect(within(networkTable as HTMLElement).getAllByText('5')).toHaveLength(8)
    expect(within(networkTable as HTMLElement).getAllByText('6')).toHaveLength(8)
    expect(within(networkTable as HTMLElement).getByText('1.0 KiB/s')).toBeInTheDocument()
    expect(within(networkTable as HTMLElement).getByText('2.0 KiB/s')).toBeInTheDocument()
    expect(within(networkTable as HTMLElement).getByText('10.00 包/s')).toBeInTheDocument()
    expect(within(networkTable as HTMLElement).getByText('20.00 包/s')).toBeInTheDocument()
    expect(within(networkTable as HTMLElement).getByText('1.0%')).toBeInTheDocument()
    expect(within(networkTable as HTMLElement).getByText('2.0%')).toBeInTheDocument()
    expect(screen.queryByText('25.0%')).not.toBeInTheDocument()
    expect(screen.queryByText('新鲜')).not.toBeInTheDocument()
    expect(screen.queryByText(/数据质量/)).not.toBeInTheDocument()
    expect(screen.queryByText('健康状态')).not.toBeInTheDocument()
    expect(screen.queryByText('最后资源采样')).not.toBeInTheDocument()
  })

  it('uses the root filesystem even when another mount is fuller and hides block device errors', async () => {
    api.getWorkerResources.mockResolvedValueOnce({
      resource_summary: {
        ...worker.resource_summary, cpu_capacity_cores: 0.5, filesystem_max_used_ratio: 0.99, disk_busy_ratio: 0.75,
        resource_errors: [{ domain: 'RESOURCE_DOMAIN_BLOCK_DEVICE', scope_id: 'sda', message: 'disk unavailable' }],
      },
      snapshot: { filesystems: [
        { path: '/remote', mount_point: '/remote', total_bytes: 100, available_bytes: 1 },
        { path: '/', role: 'root', total_bytes: 100, available_bytes: 68, status: { state: 1 } },
      ] },
    })
    renderPage()
    await screen.findByRole('heading', { name: '文件系统 · 2 项' })
    expect(screen.getByText('0.5 cores')).toBeInTheDocument()
    expect(screen.getByText('系统盘已用').parentElement).toHaveTextContent('32.0%')
    expect(screen.getByText('99 B (99.0%)')).toBeInTheDocument()
    expect(screen.queryByText(/磁盘 busy|disk unavailable|资源采集异常|资源采集错误/)).not.toBeInTheDocument()
  })

  it.each([
    [{ mount_point: '/', total_bytes: 100, available_bytes: 0 }, '100.0%'],
    [{ path: '/', total_bytes: 100, available_bytes: 100 }, '0.0%'],
    [{ path: '/', total_bytes: 0, available_bytes: 0 }, '—'],
    [{ path: '/', total_bytes: 100, available_bytes: 101 }, '—'],
    [{ path: '/', total_bytes: 100 }, '—'],
    [{ path: '/', total_bytes: 100, available_bytes: 20, status: { state: 2 } }, '—'],
    [{ path: '/remote', total_bytes: 100, available_bytes: 20 }, '—'],
  ] as const)('renders system disk usage for %j', async (filesystem, expected) => {
    api.getWorkerResources.mockResolvedValueOnce({
      resource_summary: { ...worker.resource_summary, filesystem_max_used_ratio: 0.8 },
      snapshot: { filesystems: [filesystem] },
    })
    renderPage()
    await screen.findByRole('heading', { name: '文件系统 · 1 项' })
    expect(screen.getByText('系统盘已用').parentElement).toHaveTextContent(expected)
  })

  it('paginates the network table', async () => {
    renderPage()
    await screen.findByRole('heading', { name: '网络接口 · 10 项' })
    expect(screen.getByText('显示 1-8 / 共 10 条')).toBeInTheDocument()
    expect(screen.getByText('eth0')).toBeInTheDocument()
    expect(screen.queryByText('eth8')).not.toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: '›' }))
    expect(screen.getByText('eth8')).toBeInTheDocument()
    expect(screen.queryByText('eth0')).not.toBeInTheDocument()
  })

  it('paginates filesystem rows', async () => {
    const user = userEvent.setup()
    api.getWorkerResources.mockResolvedValueOnce({
      resource_summary: worker.resource_summary,
      snapshot: {
        filesystems: Array.from({ length: 9 }, (_, index) => ({
          path: `/remote-${index}`,
          total_bytes: 1000,
          available_bytes: 500,
          filesystem_type: 'nfs4',
          mount_point: `/remote-${index}`,
        })),
      },
    })
    renderPage()
    const heading = await screen.findByRole('heading', { name: '文件系统 · 9 项' })
    const section = heading.closest('section') as HTMLElement
    const table = section.querySelector('table')
    expect(table).not.toBeNull()
    expect(within(table as HTMLElement).getAllByRole('row')).toHaveLength(9)
    await user.click(within(section).getByRole('button', { name: '2' }))
    expect(within(table as HTMLElement).getAllByText('/remote-8')).toHaveLength(2)
  })

  it('keeps worker management actions available', async () => {
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('worker-v2')
    await user.click(screen.getByRole('button', { name: '禁止调度' }))
    await waitFor(() => expect(api.setWorkerScheduling).toHaveBeenCalledWith('worker-v2', true))
    expect(screen.getByRole('button', { name: '修改配置' })).toBeInTheDocument()
  })

  it('renders bare metal environment and hides delete while online', async () => {
    api.getWorker.mockResolvedValue({ ...worker, resource_summary: { ...worker.resource_summary, environment: 'RESOURCE_ENVIRONMENT_BARE_METAL', cgroup_mode: 'CGROUP_MODE_NONE' } })
    api.getWorkerResources.mockResolvedValue({ resource_summary: { ...worker.resource_summary, environment: 'RESOURCE_ENVIRONMENT_BARE_METAL', cgroup_mode: 'CGROUP_MODE_NONE' }, snapshot: { host: { cpu: { capacity_cores: 2 }, memory: { current_bytes: 8589934592, available_bytes: 8589934592, cache_bytes: 1073741824, total_bytes: 17179869184 } } } })
    renderPage()
    expect(await screen.findByText('裸金属')).toBeInTheDocument()
    expect(screen.getByText('无 cgroup')).toBeInTheDocument()
    expect(screen.getByText('CPU 当前使用')).toBeInTheDocument()
    expect(screen.getByText('0.75 cores')).toBeInTheDocument()
    expect(screen.getByText('内存可用')).toBeInTheDocument()
    expect(screen.getByText('1.00 GiB')).toBeInTheDocument()
    expect(screen.queryByText('内存工作集')).not.toBeInTheDocument()
    expect(screen.queryByText('OOM 次数')).not.toBeInTheDocument()
    expect(screen.getAllByText('16.00 GiB')).toHaveLength(2)
    expect(screen.queryByRole('button', { name: '删除' })).not.toBeInTheDocument()
  })

  it('网络故障显示重试，不误报节点不存在', async () => {
    api.getWorker.mockRejectedValueOnce(new Error('network'))
    renderPage()
    expect(await screen.findByText('工作节点加载失败')).toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: '重试' }))
    expect(await screen.findByText('最近通信')).toBeInTheDocument()
  })

  it('shows 404 state when worker lookup fails', async () => {
    api.getWorker.mockRejectedValue(new ApiError('not found', 404))
    renderPage()
    expect(await screen.findByText('工作节点不存在或无权访问')).toBeInTheDocument()
  })

  it('shows capability downgrade as a resource error', async () => {
    api.getWorker.mockResolvedValue({
      ...worker,
      resource_summary: {
        ...worker.resource_summary,
        resource_errors: [],
        resource_observation_degradation_reason: 'resource_metrics_v2_not_negotiated',
      },
    })
    api.getWorkerResources.mockResolvedValue({
      resource_summary: {
        ...worker.resource_summary,
        resource_errors: [],
        resource_observation_degradation_reason: 'resource_metrics_v2_not_negotiated',
      },
      snapshot: {},
    })
    renderPage()
    expect(await screen.findByText('资源观测不可用')).toBeInTheDocument()
    expect(screen.getByText('resource_metrics_v2 未协商')).toBeInTheDocument()
    expect(screen.queryByText('健康状态')).not.toBeInTheDocument()
  })

  it('disables actions for disconnected worker and allows offline deletion', async () => {
    api.getWorker.mockResolvedValue({ ...worker, status: 'offline', connection_state: 'disconnected' })
    renderPage()
    await screen.findByText('worker-v2')
    expect(screen.getByRole('button', { name: '禁止调度' })).toBeDisabled()
    expect(screen.getByRole('button', { name: '修改配置' })).toBeDisabled()
    expect(screen.getByRole('button', { name: '删除' })).toBeInTheDocument()
  })

  it('disables resume when scheduling is system-forced', async () => {
    api.getWorker.mockResolvedValue({ ...worker, scheduling_disabled: true, scheduling_reason: 'remote_config_pending' })
    renderPage()
    await screen.findByText('worker-v2')
    expect(screen.getByRole('button', { name: '恢复调度' })).toBeDisabled()
  })

  it('hides pool info and selector from non-admins', async () => {
    const user = userEvent.setup()
    api.getWorker.mockResolvedValue({ ...worker, pool: 'biz_a' })
    renderPage()
    await screen.findByText('worker-v2')
    expect(screen.queryByText('资源池')).not.toBeInTheDocument()
    expect(poolsApi.listPools).not.toHaveBeenCalled()
    await user.click(screen.getByRole('button', { name: '修改配置' }))
    expect(screen.queryByRole('combobox', { name: '资源池' })).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: '保存' }))
    await waitFor(() => expect(api.setWorkerScheduling).toHaveBeenCalledWith('worker-v2', false, { max_shards: 8, region: 'hz' }))
  })

  it('shows the pool to admins and saves a pool change', async () => {
    useAuthStore.setState({ user: { username: 'admin', is_admin: true, capabilities: { 'worker.update': true, 'worker.delete': true } }, capabilities: { 'worker.update': true, 'worker.delete': true }, loading: false })
    const user = userEvent.setup()
    api.getWorker.mockResolvedValue({ ...worker, pool: 'biz_a' })
    renderPage()
    await screen.findByText('worker-v2')
    expect(await screen.findByText('业务 A')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: '修改配置' }))
    const select = screen.getByRole('combobox', { name: '资源池' })
    expect(select).toHaveValue('biz_a')
    await user.selectOptions(select, 'default')
    await user.click(screen.getByRole('button', { name: '保存' }))
    await waitFor(() => expect(api.setWorkerScheduling).toHaveBeenCalledWith('worker-v2', false, { max_shards: 8, region: 'hz', pool: 'default' }))
  })
})
