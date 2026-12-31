import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter } from 'react-router-dom'
import { RemotesPage } from './RemotesPage'
import { ToastViewport, useToastStore } from '@/components/shared/Toast'

const api = vi.hoisted(() => ({
  listRemotes: vi.fn(),
  listRegions: vi.fn(),
  createRemote: vi.fn(),
  updateRemote: vi.fn(),
  deleteRemote: vi.fn(),
}))
const dialogs = vi.hoisted(() => ({
  confirmDialog: vi.fn(),
  alertDialog: vi.fn(),
}))

vi.mock('@/api/remotes', () => ({
  listRemotes: api.listRemotes,
  createRemote: api.createRemote,
  updateRemote: api.updateRemote,
  deleteRemote: api.deleteRemote,
}))
vi.mock('@/api/regions', () => ({ listRegions: api.listRegions }))
vi.mock('@/components/shared/ConfirmDialog', () => dialogs)

const regions = { items: [{ id: 'r0', code: 'idc', name: '深圳总部', built_in: true }, { id: 'r1', code: 'hz', name: '杭州', built_in: false }] }

const remotes = {
  items: [
    {
      id: 'rem1',
      name: 'prod-s3',
      type: 's3',
      params: { dm_region: 'hz', endpoint: 'https://s3.example.com', secret_access_key: 'secret' },
      created_at: '2026-09-04T00:00:00Z',
    },
    {
      id: 'rem2',
      name: 'local-box',
      type: 'local',
      params: { dm_region: 'hz' },
      mount_points: ['/data'],
      created_at: '2026-09-04T00:00:00Z',
    },
    {
      id: 'rem3',
      name: 'sharedfs02',
      type: 'local',
      params: { dm_region: 'hz', sftp_enabled: 'true', host: 'h', user: 'root' },
      mount_points: ['/mnt/sharedfs02'],
      created_at: '2026-09-04T00:00:00Z',
    },
  ],
  total: 3,
  page: 1,
  size: 10,
}

function renderPage(initial = '/remotes') {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const utils = render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={[initial]}>
        <RemotesPage />
        <ToastViewport />
      </MemoryRouter>
    </QueryClientProvider>,
  )
  return { ...utils, queryClient }
}

beforeEach(() => {
  vi.clearAllMocks()
  useToastStore.setState({ toasts: [] })
  api.listRemotes.mockResolvedValue(remotes)
  api.listRegions.mockResolvedValue(regions)
  dialogs.confirmDialog.mockResolvedValue(true)
})

describe('RemotesPage', () => {
  it('locks only the syncing remote and unlocks it after polling finishes', async () => {
    const sync = { id: 'sync-1', status: 'running', workers: [{ worker_id: 'worker-a', status: 'running' }, { worker_id: 'offline', status: 'skipped' }] }
    api.listRemotes.mockResolvedValue({ ...remotes, items: [{ ...remotes.items[0], sync }, remotes.items[1]] })
    const { queryClient } = renderPage()
    const row = (await screen.findByText('prod-s3')).closest('tr')!
    expect(within(row).getByRole('button', { name: '修改' })).toBeDisabled()
    expect(within(row).getByRole('button', { name: '删除' })).toBeDisabled()
    expect(within(row).getByRole('status')).toHaveTextContent('同步中 1/2')
    expect(within(row).getByText('1 个离线跳过')).toBeInTheDocument()
    expect(within(screen.getByText('local-box').closest('tr')!).getByRole('link', { name: '修改' })).toBeInTheDocument()
    api.listRemotes.mockResolvedValue({ ...remotes, items: [{ ...remotes.items[0], sync: { ...sync, status: 'timed_out', workers: [{ worker_id: 'worker-a', status: 'timed_out', error: 'context deadline exceeded' }] } }, remotes.items[1]] })
    await queryClient.invalidateQueries({ queryKey: ['remotes'] })
    await waitFor(() => expect(within(row).getByRole('status')).toHaveTextContent('同步超时'))
    expect(within(row).getByRole('link', { name: '修改' })).toBeInTheDocument()
    expect(within(row).getByRole('button', { name: '删除' })).toBeEnabled()
    await userEvent.click(within(row).getByText('工作节点详情'))
    expect(within(row).getByText(/context deadline exceeded/)).toBeVisible()
  })

  it('renders remote list with masked sensitive params', async () => {
    renderPage()
    expect(await screen.findByText('prod-s3')).toBeInTheDocument()
    expect(screen.getByText('local-box')).toBeInTheDocument()
    expect(screen.getByText('S3')).toBeInTheDocument()
    // secret_access_key is masked
    expect(screen.getByText(/secret_access_key=\*\*\*/)).toBeInTheDocument()
    expect(screen.getByText(/endpoint=https:\/\/s3\.example\.com/)).toBeInTheDocument()
  })

  it('shows an SFTP column: — for S3, 未开启 for pure filesystem, 已开启 when enabled', async () => {
    renderPage()
    await screen.findByText('prod-s3')
    const s3Row = screen.getByText('prod-s3').closest('tr')!
    const localRow = screen.getByText('local-box').closest('tr')!
    const sftpRow = screen.getByText('sharedfs02').closest('tr')!
    // S3 has no SFTP notion. (认证用户列在该 fixture 中同样显示 —)
    expect(within(s3Row).getAllByText('—').length).toBeGreaterThan(0)
    expect(within(s3Row).queryByText('已开启')).not.toBeInTheDocument()
    // Pure filesystem remote: SFTP not enabled.
    expect(within(localRow).getByText('未开启')).toBeInTheDocument()
    // Filesystem remote with SFTP on.
    expect(within(sftpRow).getByText('已开启')).toBeInTheDocument()
  })

  it('shows the 认证用户 column: list, 全部用户 and stripped view', async () => {
    const withUsers = {
      ...remotes,
      items: [
        { ...remotes.items[0], allowed_users: ['alice', 'bob'] },
        { ...remotes.items[1], allowed_users: [] },
        remotes.items[2], // 字段缺失 = 非管理员视角被剥掉
      ],
    }
    api.listRemotes.mockResolvedValue(withUsers)
    renderPage()
    await screen.findByText('prod-s3')

    const restrictedRow = screen.getByText('prod-s3').closest('tr')!
    // A count plus the names that fit, so the cell has a predictable width.
    expect(within(restrictedRow).getByText('2 个用户')).toBeInTheDocument()
    expect(within(restrictedRow).getByText(/alice, bob/)).toBeInTheDocument()
    const openRow = screen.getByText('local-box').closest('tr')!
    expect(within(openRow).getByText('全部用户')).toBeInTheDocument()
    const strippedRow = screen.getByText('sharedfs02').closest('tr')!
    expect(within(strippedRow).getAllByText('—').length).toBeGreaterThan(0)
  })

  it('links 添加远端 to the dedicated create page', async () => {
    renderPage()
    await screen.findByText('prod-s3')
    const link = screen.getByRole('link', { name: /添加远端/ })
    expect(link).toHaveAttribute('href', '/remotes/new')
  })

  it('deletes remote after confirm', async () => {
    const user = userEvent.setup()
    api.deleteRemote.mockResolvedValue({})
    renderPage()
    await screen.findByText('prod-s3')
    await user.click(screen.getAllByRole('button', { name: '删除' })[0])
    await waitFor(() => expect(api.deleteRemote).toHaveBeenCalledWith('rem1'))
    expect(await screen.findByText('远端已删除')).toBeInTheDocument()
  })

  it('shows empty state', async () => {
    api.listRemotes.mockResolvedValue({ items: [], total: 0, page: 1, size: 10 })
    renderPage()
    expect(await screen.findByText('暂无远端配置')).toBeInTheDocument()
  })
})

describe('RemotesPage path alias column', () => {
  beforeEach(() => {
    api.listRemotes.mockResolvedValue({
      items: [{
        id: 'rem-alias',
        name: 'cos-alias',
        type: 's3',
        params: { dm_region: 'hz', dm_path_display: '/sharedfs/', dm_path_actual: 'cfs-volume-a/' },
        created_at: '2026-09-04T00:00:00Z',
      }],
      total: 1,
      page: 1,
      size: 10,
    })
    api.listRegions.mockResolvedValue(regions)
  })

  it('renders the alias pair as a stacked cell', async () => {
    renderPage()
    // The display prefix is the headline; the real storage path sits below it,
    // clamped to two lines. The full pair stays available on hover.
    const display = await screen.findByText('/sharedfs/')
    expect(display).toBeInTheDocument()
    expect(display.getAttribute('title')).toBe('/sharedfs/')
    const actual = screen.getByText('cfs-volume-a/')
    expect(actual).toBeInTheDocument()
    expect(actual.getAttribute('title')).toBe('/sharedfs/ → cfs-volume-a/')
  })
})

// Long values used to stretch the table (parameters had no width bound at all)
// or get chopped mid-token in a fixed-width truncate. They now live in a
// clamped two-line cell with the full value on hover, matching the task list.
describe('RemotesPage long values', () => {
  beforeEach(() => {
    const manyUsers = Array.from({ length: 12 }, (_, i) => `user-with-a-fairly-long-name-${i + 1}`)
    api.listRemotes.mockResolvedValue({
      items: [{
        id: 'rem-long',
        name: 'long-remote',
        type: 's3',
        params: {
          dm_region: 'hz',
          provider: 'Alibaba',
          endpoint: 'https://oss-cn-hangzhou-with-a-very-long-hostname.example.internal',
          access_key_id: 'AKIAIOSFODNN7EXAMPLE',
          region: 'cn-hangzhou',
        },
        allowed_users: manyUsers,
        created_at: '2026-09-04T00:00:00Z',
      }],
      total: 1,
      page: 1,
      size: 10,
    })
    api.listRegions.mockResolvedValue(regions)
  })

  it('shows a count and a truncated preview instead of growing the cell', async () => {
    renderPage()
    // The row states how many users there are...
    const counted = await screen.findByText(/\d+ 个用户/)
    const cell = counted.closest('div')!
    // ...previews only the names that fit, ending in an ellipsis...
    expect(cell.textContent).toContain('…')
    expect(cell.textContent).toContain('user-with-a-fairly-long-name-1')
    expect(cell.textContent).not.toContain('user-with-a-fairly-long-name-12')
    // ...and keeps the whole list on the tooltip, one name per line, so nothing
    // is lost.
    const title = cell.getAttribute('title')!
    expect(title).toContain('user-with-a-fairly-long-name-1')
    expect(title).toContain('user-with-a-fairly-long-name-12')
    expect(title.split('\n').length).toBeGreaterThan(10)
    // Two lines exactly: the count above the names. A longer list must not add
    // rows, which is what the ellipsis and the tooltip are for.
    expect(cell.className).toContain('flex-col')
    expect(cell.children).toHaveLength(2)
  })

  it('clamps long parameter dumps instead of stretching the table', async () => {
    renderPage()
    const cell = await screen.findByText(/endpoint=https:\/\/oss-cn-hangzhou/)
    expect(cell.className).toContain('line-clamp-2')
    expect(cell.getAttribute('title')).toContain('provider=Alibaba')
  })

  it('pins the action column so it stays reachable when data columns scroll', async () => {
    renderPage()
    await screen.findByText('long-remote')
    const row = screen.getByText('long-remote').closest('tr')!
    const actionCell = Array.from(row.querySelectorAll('td')).find((td) => td.querySelector('a[href*="/clone"]'))
    expect(actionCell?.className).toContain('dm-pin-right')
  })
})

// The three long-value columns read 参数 → 认证用户 → 路径别名, matching how an
// admin scans a remote: what it connects to, who may use it, then the alias.
describe('RemotesPage column order', () => {
  it('orders the long-value columns 参数, 认证用户, 路径别名', async () => {
    renderPage()
    await screen.findByText('prod-s3')
    const headers = Array.from(document.querySelectorAll('thead th')).map((th) => th.textContent?.trim())
    expect(headers).toEqual([
      '名称', '类型', 'SFTP', '区域', '参数', '认证用户', '路径别名', '同步状态', '创建时间', '操作',
    ])
  })
})

describe('RemotesPage detail navigation', () => {
  it('links the remote name to its read-only detail page', async () => {
    renderPage()
    const link = await screen.findByRole('link', { name: 'prod-s3' })
    expect(link).toHaveAttribute('href', '/remotes/rem1')
  })
})
