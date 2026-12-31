import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter, Routes, Route, useNavigate } from 'react-router-dom'
import { RemoteFormPage } from './RemoteFormPage'
import { ToastViewport, useToastStore } from '@/components/shared/Toast'

const api = vi.hoisted(() => ({
  listRemotes: vi.fn(),
  listRegions: vi.fn(),
  createRemote: vi.fn(),
  updateRemote: vi.fn(),
  listKnownUsers: vi.fn(),
  getRemoteDefaults: vi.fn(),
}))

vi.mock('@/api/remotes', () => ({
  listRemotes: api.listRemotes,
  createRemote: api.createRemote,
  updateRemote: api.updateRemote,
  getRemoteDefaults: api.getRemoteDefaults,
}))
vi.mock('@/api/regions', () => ({ listRegions: api.listRegions }))
vi.mock('@/api/users', () => ({ listKnownUsers: api.listKnownUsers }))

const regions = { items: [{ id: 'r0', code: 'idc', name: '深圳总部', built_in: true }, { id: 'r1', code: 'hz', name: '杭州', built_in: false }] }

const remotes = {
  items: [
    {
      id: 'rem1',
      name: 'prod-s3',
      type: 's3',
      params: { dm_region: 'idc', endpoint: 'https://s3.example.com', access_key_id: 'ak-old', secret_access_key: 'sk-old' },
      allowed_users: ['alice', 'bob'],
      created_at: '2026-09-04T00:00:00Z',
    },
    {
      id: 'rem2',
      name: 'local-box',
      type: 'local',
      params: { dm_region: 'idc' },
      mount_points: ['/data'],
      created_at: '2026-09-04T00:00:00Z',
    },
  ],
  total: 2,
  page: 1,
  size: 10,
}

function renderPage(initial: string, setupCache?: (qc: QueryClient) => void) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  setupCache?.(queryClient)
  // edit/clone/create 路由渲染同一组件类型，实例被复用：用导航按钮模拟路由切换
  function NavButtons() {
    const nav = useNavigate()
    return (
      <>
        <button onClick={() => nav('/remotes/rem2/clone')}>nav-clone</button>
        <button onClick={() => nav('/remotes/rem2/edit')}>nav-edit</button>
        <button onClick={() => nav('/remotes/new')}>nav-create</button>
      </>
    )
  }
  const utils = render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={[initial]}>
        <Routes>
          <Route path="/remotes/new" element={<RemoteFormPage mode="create" />} />
          <Route path="/remotes/:id/edit" element={<RemoteFormPage mode="edit" />} />
          <Route path="/remotes/:id" element={<RemoteFormPage mode="view" />} />
          <Route path="/remotes/:id/clone" element={<RemoteFormPage mode="clone" />} />
        </Routes>
        <NavButtons />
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
  api.createRemote.mockResolvedValue({ remote: { sync: { status: 'running' } } })
  api.updateRemote.mockResolvedValue({ remote: { sync: { status: 'running' } } })
  api.listKnownUsers.mockResolvedValue([{ username: 'alice', display_name: '爱丽丝' }, { username: 'bob', display_name: '鲍勃' }, { username: 'alan' }])
  api.getRemoteDefaults.mockResolvedValue({
    types: [
      { type: 's3', candidates: [
        { key: 'env_auth', value: 'false', label: '禁用环境凭证探测' },
        { key: 'no_check_bucket', value: 'true', label: '跳过目标桶存在性检查' },
        { key: 'chunk_size', value: '64Mi', label: 'S3 上传分片大小' },
      ] },
      { type: 'sftp', candidates: [
        { key: 'disable_hashcheck', value: 'true', label: '关闭 SFTP hash 能力探测' },
        { key: 'idle_timeout', value: '0', label: 'SFTP 空闲超时' },
        { key: 'connections', value: '90', label: 'SFTP 并发连接数' },
        { key: 'set_modtime', value: 'false', label: '不同步目标文件修改时间' },
      ] },
    ],
  })
})

describe('RemoteFormPage', () => {
  it('creates an S3 remote from the dedicated page', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    expect(await screen.findByRole('heading', { name: '添加远端' })).toBeInTheDocument()

    await user.type(screen.getByLabelText(/名称/), 'my-s3')
    await user.type(screen.getByLabelText('provider'), 'AWS')
    await user.type(screen.getByLabelText('access_key_id'), 'ak1')
    await user.type(screen.getByLabelText('secret_access_key'), 'sk1')
    await user.click(screen.getByRole('button', { name: '保存远端' }))

    await waitFor(() => expect(api.createRemote).toHaveBeenCalledTimes(1))
    expect(api.createRemote).toHaveBeenCalledWith({
      name: 'my-s3',
      type: 's3',
      // 新建即采用服务端默认值（s3: env_auth / no_check_bucket / chunk_size）。
      params: { provider: 'AWS', access_key_id: 'ak1', secret_access_key: 'sk1', dm_region: 'idc', env_auth: 'false', no_check_bucket: 'true', chunk_size: '64Mi' },
      mount_points: [],
      allowed_users: [],
      defaults_disabled: [],
    })
    expect(await screen.findByText('远端已保存，正在后台同步工作节点配置')).toBeInTheDocument()
  })

  it('writes force_path_style=false when Virtual Hosted Style is checked', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })

    await user.type(screen.getByLabelText(/名称/), 'aws-s3')
    await user.type(screen.getByLabelText('access_key_id'), 'ak1')
    await user.type(screen.getByLabelText('secret_access_key'), 'sk1')
    await user.click(screen.getByRole('checkbox', { name: /Virtual Hosted Style/ }))
    await user.click(screen.getByRole('button', { name: '保存远端' }))

    await waitFor(() => expect(api.createRemote).toHaveBeenCalledTimes(1))
    expect(api.createRemote).toHaveBeenCalledWith({
      name: 'aws-s3',
      type: 's3',
      params: { access_key_id: 'ak1', secret_access_key: 'sk1', force_path_style: 'false', dm_region: 'idc', env_auth: 'false', no_check_bucket: 'true', chunk_size: '64Mi' },
      mount_points: [],
      allowed_users: [],
      defaults_disabled: [],
    })
  })

  it('warns and skips submit when name is missing', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    await user.click(screen.getByRole('button', { name: '保存远端' }))
    expect(await screen.findByText('请填写名称')).toBeInTheDocument()
    expect(api.createRemote).not.toHaveBeenCalled()
  })

  it('returns to the list without claiming background sync has finished', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    await user.type(screen.getByLabelText(/名称/), 'offline-push')
    await user.click(screen.getByRole('button', { name: '保存远端' }))
    expect(await screen.findByText('远端已保存，正在后台同步工作节点配置')).toBeInTheDocument()
    expect(screen.queryByText('远端创建成功，已同步到所有工作节点')).not.toBeInTheDocument()
  })

  it('creates a local remote with mount points', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })

    await user.type(screen.getByLabelText(/名称/), 'local-x')
    await user.selectOptions(screen.getByRole('combobox', { name: /类型/ }), 'local')
    await user.type(await screen.findByLabelText('挂载点 1'), '/data/storage')
    await user.click(screen.getByRole('button', { name: '添加挂载点' }))
    await user.type(await screen.findByLabelText('挂载点 2'), '/data2')
    await user.click(screen.getByRole('button', { name: '保存远端' }))

    await waitFor(() => expect(api.createRemote).toHaveBeenCalledTimes(1))
    expect(api.createRemote).toHaveBeenCalledWith({
      name: 'local-x',
      type: 'local',
      params: { dm_region: 'idc' },
      mount_points: ['/data/storage', '/data2'],
      allowed_users: [],
      defaults_disabled: [],
    })
  })

  it('rejects a local remote without any mount point', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })

    await user.type(screen.getByLabelText(/名称/), 'local-no-mount')
    await user.selectOptions(screen.getByRole('combobox', { name: /类型/ }), 'local')
    await user.click(screen.getByRole('button', { name: '保存远端' }))

    expect(await screen.findByText('文件系统远端至少需要一个挂载点')).toBeInTheDocument()
    expect(api.createRemote).not.toHaveBeenCalled()
  })

  it('rejects a filesystem remote with SFTP enabled but missing host/user', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })

    await user.type(screen.getByLabelText(/名称/), 'fs-no-sftp-host')
    await user.selectOptions(screen.getByRole('combobox', { name: /类型/ }), 'local')
    await user.type(await screen.findByLabelText('挂载点 1'), '/mnt/sharedfs02/public-data')
    await user.click(screen.getByRole('checkbox', { name: /开启 SFTP/ }))
    await user.click(screen.getByRole('button', { name: '保存远端' }))

    expect(await screen.findByText('开启 SFTP 时请完整填写：host、user')).toBeInTheDocument()
    expect(api.createRemote).not.toHaveBeenCalled()
  })

  it('creates a filesystem remote with SFTP enabled', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })

    await user.type(screen.getByLabelText(/名称/), 'sharedfs02')
    await user.selectOptions(screen.getByRole('combobox', { name: /类型/ }), 'local')
    await user.type(await screen.findByLabelText('挂载点 1'), '/mnt/sharedfs02/public-data')
    await user.click(screen.getByRole('checkbox', { name: /开启 SFTP/ }))
    await user.type(await screen.findByLabelText(/host/), 'sftp.example.com')
    await user.type(screen.getByLabelText(/user/), 'alice')
    await user.click(screen.getByRole('button', { name: '保存远端' }))

    await waitFor(() => expect(api.createRemote).toHaveBeenCalledTimes(1))
    expect(api.createRemote).toHaveBeenCalledWith({
      name: 'sharedfs02',
      type: 'local',
      params: { sftp_enabled: 'true', host: 'sftp.example.com', user: 'alice', dm_region: 'idc', disable_hashcheck: 'true', idle_timeout: '0', connections: '90', set_modtime: 'false' },
      mount_points: ['/mnt/sharedfs02/public-data'],
      allowed_users: [],
      defaults_disabled: [],
    })
  })

  it('clones an existing remote as a new one', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/rem2/clone')
    expect(await screen.findByRole('heading', { name: '复制远端' })).toBeInTheDocument()
    expect(await screen.findByDisplayValue('local-box-copy')).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: '保存远端' }))
    await waitFor(() => expect(api.createRemote).toHaveBeenCalledTimes(1))
    expect(api.createRemote).toHaveBeenCalledWith({
      name: 'local-box-copy',
      type: 'local',
      params: { dm_region: 'idc' },
      mount_points: ['/data'],
      allowed_users: [],
      defaults_disabled: [],
    })
    expect(api.updateRemote).not.toHaveBeenCalled()
  })

  it('keeps user edits when the remotes query refetches in clone mode', async () => {
    const user = userEvent.setup()
    api.listRemotes.mockResolvedValueOnce(remotes).mockResolvedValue({ ...remotes, items: remotes.items.map((r) => ({ ...r })) })
    const { queryClient } = renderPage('/remotes/rem2/clone')
    const nameInput = await screen.findByDisplayValue('local-box-copy')
    await user.clear(nameInput)
    await user.type(nameInput, 'my-clone')
    // 模拟 SSE 无差别 invalidate / focus refetch 返回新数组与对象引用
    await queryClient.refetchQueries({ queryKey: ['remotes', 'all'] })
    expect((screen.getByDisplayValue('my-clone') as HTMLInputElement).value).toBe('my-clone')
    expect(screen.getByLabelText('挂载点 1')).toHaveValue('/data')
  })

  it('edits an existing remote', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/rem1/edit')
    expect(await screen.findByRole('heading', { name: '修改远端' })).toBeInTheDocument()
    const nameInput = await screen.findByDisplayValue('prod-s3')
    expect(nameInput).toBeDisabled()

    await user.click(screen.getByRole('button', { name: '保存远端' }))
    await waitFor(() => expect(api.updateRemote).toHaveBeenCalledTimes(1))
    expect(api.updateRemote).toHaveBeenCalledWith('rem1', {
      name: 'prod-s3',
      type: 's3',
      params: { dm_region: 'idc', endpoint: 'https://s3.example.com', access_key_id: 'ak-old', secret_access_key: 'sk-old' },
      mount_points: [],
      allowed_users: ['alice', 'bob'],
      defaults_disabled: [],
    })
    expect(api.createRemote).not.toHaveBeenCalled()
    expect(await screen.findByText('远端已保存，正在后台同步工作节点配置')).toBeInTheDocument()
  })

  it('creates an S3 remote with each allowed user row having autocomplete and existence checks', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })

    // 挂载点风格的逐行输入（创建模式不再是 textarea）。
    const row1 = await screen.findByLabelText('认证用户 1')
    await user.type(row1, 'a')
    // 输入即筛：下拉只出现前缀匹配的用户名（alice / alan）。
    const aliceOption = await screen.findByRole('option', { name: /alice/ })
    expect(screen.getByRole('option', { name: /alan/ })).toBeInTheDocument()
    expect(screen.queryByRole('option', { name: /bob/ })).not.toBeInTheDocument()
    await user.click(aliceOption)

    await user.click(screen.getByRole('button', { name: '添加认证用户' }))
    const row2 = await screen.findByLabelText('认证用户 2')
    await user.type(row2, 'bob')
    await user.tab() // 失焦触发存在性校验

    await user.type(screen.getByLabelText(/名称/), 'my-s3')
    await user.type(screen.getByLabelText('provider'), 'AWS')
    await user.type(screen.getByLabelText('access_key_id'), 'ak1')
    await user.type(screen.getByLabelText('secret_access_key'), 'sk1')
    await user.click(screen.getByRole('button', { name: '保存远端' }))

    await waitFor(() => expect(api.createRemote).toHaveBeenCalledTimes(1))
    expect(api.createRemote).toHaveBeenCalledWith(expect.objectContaining({
      name: 'my-s3',
      type: 's3',
      allowed_users: ['alice', 'bob'],
    }))
  })

  it('warns but still creates the remote when an allowed user has no login record', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })

    await user.type(screen.getByLabelText(/名称/), 'ghost-s3')
    await user.type(await screen.findByLabelText('认证用户 1'), 'ghost')
    await user.tab() // 失焦校验：ghost 不在目录里，仅弹出 warning 图标

    // 行内改用图标标记（带可读的 aria-label），不再显示晦涩的文字角标
    expect(await screen.findByRole('img', { name: '暂无登录记录，可能不存在' })).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: '保存远端' }))

    await waitFor(() => expect(api.createRemote).toHaveBeenCalledTimes(1))
    expect(api.createRemote).toHaveBeenCalledWith(expect.objectContaining({
      name: 'ghost-s3',
      allowed_users: ['ghost'],
    }))
    expect(await screen.findByText(/以下认证用户没有登录记录/)).toBeInTheDocument()
    expect(screen.queryByText(/创建失败/)).not.toBeInTheDocument()
  })

  it('trims and normalizes each allowed user row to lowercase', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })

    await user.type(screen.getByLabelText(/名称/), 'team-s3')
    const row1 = await screen.findByLabelText('认证用户 1')
    await user.type(row1, ' Alice ')
    await user.tab()
    await user.click(screen.getByRole('button', { name: '添加认证用户' }))
    await user.type(await screen.findByLabelText('认证用户 2'), 'Bob')
    await user.tab()
    await user.click(screen.getByRole('button', { name: '保存远端' }))

    await waitFor(() => expect(api.createRemote).toHaveBeenCalledTimes(1))
    expect(api.createRemote).toHaveBeenCalledWith(expect.objectContaining({
      name: 'team-s3',
      type: 's3',
      allowed_users: ['alice', 'bob'],
    }))
  })

  it('warns about a duplicate username but still saves it deduplicated', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })

    await user.type(screen.getByLabelText(/名称/), 'dup-s3')
    const row1 = await screen.findByLabelText('认证用户 1')
    await user.type(row1, 'alice')
    await user.tab()
    await user.click(screen.getByRole('button', { name: '添加认证用户' }))
    // Same name in a different case and with surrounding spaces still counts.
    await user.type(await screen.findByLabelText('认证用户 2'), ' ALICE ')
    await user.tab()

    // Yellow warning icon on the repeated row; it is a hint, not a blocker.
    expect(await screen.findByRole('img', { name: '用户名重复' })).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: '保存远端' }))
    await waitFor(() => expect(api.createRemote).toHaveBeenCalledTimes(1))
    expect(api.createRemote).toHaveBeenCalledWith(expect.objectContaining({
      name: 'dup-s3',
      allowed_users: ['alice'],
    }))
    expect(await screen.findByText(/认证用户有重复项，已自动去重/)).toBeInTheDocument()
  })

  it('edits allowed users row by row in edit mode', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/rem1/edit')
    expect(await screen.findByRole('heading', { name: '修改远端' })).toBeInTheDocument()
    expect(await screen.findByLabelText('认证用户 1')).toHaveValue('alice')
    expect(screen.getByLabelText('认证用户 2')).toHaveValue('bob')

    await user.click(screen.getByRole('button', { name: '添加认证用户' }))
    const row3 = await screen.findByLabelText('认证用户 3')
    await user.type(row3, 'alan')
    await user.tab()
    // 删除第二个用户 bob
    await user.click(screen.getAllByRole('button', { name: '删除' })[1])
    await user.click(screen.getByRole('button', { name: '保存远端' }))

    await waitFor(() => expect(api.updateRemote).toHaveBeenCalledTimes(1))
    expect(api.updateRemote).toHaveBeenCalledWith('rem1', expect.objectContaining({
      allowed_users: ['alice', 'alan'],
    }))
  })

  it('offers autocomplete while editing an existing whitelist row', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/rem1/edit')
    expect(await screen.findByRole('heading', { name: '修改远端' })).toBeInTheDocument()

    const row1 = await screen.findByLabelText('认证用户 1')
    await user.clear(row1)
    await user.type(row1, 'al')
    // 编辑模式同样动态下拉筛选：alan 但不含 bob。
    expect(await screen.findByRole('option', { name: /alan/ })).toBeInTheDocument()
    expect(screen.queryByRole('option', { name: /bob/ })).not.toBeInTheDocument()
    await user.click(screen.getByRole('option', { name: /alan/ }))
    await user.click(screen.getByRole('button', { name: '保存远端' }))

    await waitFor(() => expect(api.updateRemote).toHaveBeenCalledTimes(1))
    expect(api.updateRemote).toHaveBeenCalledWith('rem1', expect.objectContaining({
      allowed_users: ['alan', 'bob'],
    }))
  })

  it('re-fills the form when switching from edit to clone of the same remote', async () => {    const user = userEvent.setup()
    // edit/clone 路由渲染同一组件类型，实例被复用不卸载：切换模式必须重新填充
    renderPage('/remotes/rem2/edit')
    expect(await screen.findByDisplayValue('local-box')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'nav-clone' }))
    expect(await screen.findByDisplayValue('local-box-copy')).toBeInTheDocument()
  })

  it('does not prefill from a stale cache and fills after the fresh fetch', async () => {
    // RemotesPage 与本页共用 ['remotes','all']：从列表页进入时缓存必然命中，
    // 旧缓存不得抢先填充并标记；挂载后 refetch 返回的最新配置才可填充
    let resolveRemotes!: (value: typeof remotes) => void
    api.listRemotes.mockImplementation(() => new Promise((resolve) => { resolveRemotes = resolve }))
    const stale = { ...remotes, items: [{ ...remotes.items[1], name: 'stale-name' }] }
    renderPage('/remotes/rem2/edit', (qc) => qc.setQueryData(['remotes', 'all'], stale))
    // Refresh must confirm the synchronization lock before editing is enabled.
    expect(await screen.findByText('加载中…')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: '保存远端' })).not.toBeInTheDocument()
    expect(screen.queryByDisplayValue('stale-name')).not.toBeInTheDocument()
    resolveRemotes(remotes)
    expect(await screen.findByDisplayValue('local-box')).toBeInTheDocument()
  })

  it('does not prefill from cache when the fresh fetch fails and surfaces an error toast', async () => {
    // isFetchedAfterMount 在刷新失败后仍为 true（v5 失败也计入），且缓存命中时
    // status 仍是 success：必须靠 error 拦截，不得静默用旧缓存填充
    api.listRemotes.mockRejectedValue(new Error('boom'))
    const stale = { ...remotes, items: [{ ...remotes.items[1], name: 'stale-name' }] }
    renderPage('/remotes/rem2/edit', (qc) => qc.setQueryData(['remotes', 'all'], stale))
    expect(await screen.findByText('远端配置加载失败，请刷新页面重试')).toBeInTheDocument()
    expect(screen.queryByDisplayValue('stale-name')).not.toBeInTheDocument()
  })
})

describe('RemoteFormPage path alias fields', () => {
  it('submits alias pair when both fields are filled', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    await user.type(screen.getByLabelText(/名称/), 'alias-s3')
    await user.type(screen.getByLabelText('dm_path_display'), '/sharedfs/')
    await user.type(screen.getByLabelText('dm_path_actual'), 'cfs-volume-a/')
    await user.click(screen.getByRole('button', { name: '保存远端' }))
    await waitFor(() => expect(api.createRemote).toHaveBeenCalledTimes(1))
    expect(api.createRemote).toHaveBeenCalledWith(expect.objectContaining({
      name: 'alias-s3',
      params: expect.objectContaining({
        dm_path_display: '/sharedfs/',
        dm_path_actual: 'cfs-volume-a/',
      }),
    }))
  })

  it('rejects submitting only one side of the alias pair', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    await user.type(screen.getByLabelText(/名称/), 'half-alias')
    await user.type(screen.getByLabelText('dm_path_display'), '/only-alias/')
    await user.click(screen.getByRole('button', { name: '保存远端' }))
    expect(await screen.findByText(/dm_path_display 与 dm_path_actual 必须同时填写/)).toBeInTheDocument()
    expect(api.createRemote).not.toHaveBeenCalled()
  })

  it('prefills and preserves the alias pair on edit', async () => {
    const aliasRemote = {
      ...remotes.items[0],
      name: 'prod-s3',
      params: { ...remotes.items[0].params, dm_path_display: '/a/', dm_path_actual: 'b/' },
    }
    const updated = { ...remotes, items: [aliasRemote, remotes.items[1]] }
    api.listRemotes.mockResolvedValue(updated)
    renderPage('/remotes/rem1/edit')
    expect(await screen.findByDisplayValue('/a/')).toBeInTheDocument()
    expect(await screen.findByDisplayValue('b/')).toBeInTheDocument()
  })
})

// The detail page is the edit form in read-only form, so these assert the two
// things that make it read-only: the inputs are locked and there is no save.
describe('RemoteFormPage view mode', () => {
  it('shows the remote read-only and offers 修改 instead of 保存远端', async () => {
    renderPage('/remotes/rem1')
    expect(await screen.findByRole('heading', { name: '远端详情' })).toBeInTheDocument()
    expect(await screen.findByDisplayValue('prod-s3')).toBeDisabled()

    // No actions at all: the view is pure display, and the header arrow is the
    // only way out. In particular no save button and no 修改 shortcut.
    expect(screen.queryByRole('button', { name: '保存远端' })).not.toBeInTheDocument()
    expect(screen.queryByRole('link', { name: '修改' })).not.toBeInTheDocument()
    // The header's back arrow (aria-label 返回) is the only way out and stays;
    // what must be gone is the bottom action row.
    expect(screen.getAllByRole('link', { name: '返回' })).toHaveLength(1)

    expect(api.updateRemote).not.toHaveBeenCalled()
    expect(api.createRemote).not.toHaveBeenCalled()
  })

  it('still renders the whitelist rows read-only', async () => {
    renderPage('/remotes/rem1')
    expect(await screen.findByRole('heading', { name: '远端详情' })).toBeInTheDocument()
    expect(await screen.findByLabelText('认证用户 1')).toHaveValue('alice')
    expect(screen.getByLabelText('认证用户 1')).toBeDisabled()
  })
})

// 服务端默认参数区：候选来自 [remote_defaults.*]，开关即「该键是否写入 params」。
describe('RemoteFormPage server defaults', () => {
  it('pre-checks every server default when creating a remote', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    await user.type(screen.getByLabelText(/名称/), 'with-default')

    // 需求：首次创建时默认值全部勾选上。勾选状态来自 params 里真实存在该键，
    // 所以保存出去的参数也必须带上它们。
    const toggle = await screen.findByRole('checkbox', { name: /禁用环境凭证探测/ })
    await waitFor(() => expect(toggle).toBeChecked())
    expect(screen.getByRole('checkbox', { name: /跳过目标桶存在性检查/ })).toBeChecked()

    await user.click(screen.getByRole('button', { name: /保存/ }))
    await waitFor(() => expect(api.createRemote).toHaveBeenCalled())
    const body = api.createRemote.mock.calls[0][0]
    expect(body.params.env_auth).toBe('false')
    expect(body.params.no_check_bucket).toBe('true')
    // 空数组而非省略：前端是本次意图的权威，省略会让后端保留旧记录。
    expect(body.defaults_disabled).toEqual([])
  })

  it('records a default the operator turns off', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    await user.type(screen.getByLabelText(/名称/), 'declined')

    const toggle = await screen.findByRole('checkbox', { name: /禁用环境凭证探测/ })
    await waitFor(() => expect(toggle).toBeChecked())
    await user.click(toggle) // 关掉

    await user.click(screen.getByRole('button', { name: /保存/ }))
    await waitFor(() => expect(api.createRemote).toHaveBeenCalled())
    const body = api.createRemote.mock.calls[0][0]
    // 关闭即从 params 移除：params 才是下发给 rclone 的唯一事实来源，留着键
    // 会让远端继续按默认值工作，而控制台却显示已关闭。
    expect(body.params.env_auth).toBeUndefined()
    expect(body.defaults_disabled).toEqual(['env_auth'])
  })

  // 关闭开关只移除仍是默认值的键。connections 没有独立输入框，值只能来自
  // 默认值本身，所以这里验证的是「关闭后键被移除」；手改值保留由后端
  // TestDecliningKeepsAHandEditedValue 覆盖（前端同规则，见 setDefaultEnabled）。
  it('removes the key from params when a default is switched off', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    await user.type(screen.getByLabelText(/名称/), 'off')
    await user.selectOptions(screen.getByRole('combobox', { name: /类型/ }), 'local')
    await user.click(await screen.findByRole('checkbox', { name: /开启 SFTP 访问/ }))
    await user.type(await screen.findByLabelText(/^host/), 'h.example.com')
    await user.type(await screen.findByLabelText(/^user/), 'root')
    await user.type(await screen.findByLabelText(/挂载点 1/), '/data')

    const toggle = await screen.findByRole('checkbox', { name: /SFTP 并发连接数/ })
    await waitFor(() => expect(toggle).toBeChecked())
    await user.click(toggle)
    expect(toggle).not.toBeChecked()

    await user.click(screen.getByRole('button', { name: /保存/ }))
    await waitFor(() => expect(api.createRemote).toHaveBeenCalled())
    const body = api.createRemote.mock.calls[0][0]
    expect(body.params.connections).toBeUndefined()
    expect(body.defaults_disabled).toContain('connections')
  })

  // 回归：编辑模式下重新打开一个「已关闭」的默认值，保存后不能被静默撤销。
  // 路径是完整的往返：加载时 params 带着旧的 dm_defaults_disabled，若原样回传，
  // 后端会把它当成存储中的决定，于是又把刚写入的键删掉。
  it('does not silently undo a switch turned back on in edit mode', async () => {
    api.listRemotes.mockResolvedValue({
      ...remotes,
      items: [
        {
          ...remotes.items[0],
          params: {
            ...remotes.items[0].params,
            // 已关闭 env_auth：记录里有，params 里没有。
            dm_defaults_disabled: 'env_auth',
          },
        },
        remotes.items[1],
      ],
    })
    const user = userEvent.setup()
    renderPage('/remotes/rem1/edit')
    await screen.findByRole('heading', { name: '修改远端' })

    const toggle = await screen.findByRole('checkbox', { name: /禁用环境凭证探测/ })
    await waitFor(() => expect(toggle).not.toBeChecked())
    await user.click(toggle) // 重新打开
    await waitFor(() => expect(toggle).toBeChecked())

    await user.click(screen.getByRole('button', { name: /保存/ }))
    await waitFor(() => expect(api.updateRemote).toHaveBeenCalled())
    const body = api.updateRemote.mock.calls[0][1]

    // 值必须提交上去，且拒绝清单里不含它（否则后端会把它删掉）。
    expect(body.params.env_auth).toBe('false')
    expect(body.defaults_disabled).toEqual([])
    // 控制面元数据不得随 params 回传：它各有专门字段。
    expect(body.params.dm_defaults_disabled).toBeUndefined()
  })

  // 回归：访问过 edit 页再回到 /remotes/new，播种标记若未重置，seeding effect
  // 会早退，新表单一个默认值都不勾选。
  it('re-seeds defaults after visiting edit and returning to create', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    const first = await screen.findByRole('checkbox', { name: /禁用环境凭证探测/ })
    await waitFor(() => expect(first).toBeChecked())

    await user.click(screen.getByRole('button', { name: 'nav-edit' }))
    await screen.findByRole('heading', { name: '修改远端' })
    await user.click(screen.getByRole('button', { name: 'nav-create' }))
    await screen.findByRole('heading', { name: '添加远端' })

    const again = await screen.findByRole('checkbox', { name: /禁用环境凭证探测/ })
    await waitFor(() => expect(again).toBeChecked())
    expect(await screen.findByRole('checkbox', { name: /跳过目标桶存在性检查/ })).toBeChecked()
  })

  // 「已关闭」只标注操作员明确拒绝过的项；从未写入过的（老远端）不应被说成已关闭。
  it('only labels a refusal as closed, not a never-set default', async () => {
    api.listRemotes.mockResolvedValue({
      ...remotes,
      items: [
        { ...remotes.items[0], params: { ...remotes.items[0].params, dm_defaults_disabled: 'env_auth' } },
        remotes.items[1],
      ],
    })
    renderPage('/remotes/rem1/edit')
    await screen.findByRole('heading', { name: '修改远端' })

    const refused = await screen.findByRole('checkbox', { name: /禁用环境凭证探测/ })
    await waitFor(() => expect(refused).not.toBeChecked())
    const neverSet = screen.getByRole('checkbox', { name: /跳过目标桶存在性检查/ })
    expect(neverSet).not.toBeChecked()

    // 拒绝过的那项显示「已关闭」，另一项不显示。
    expect(screen.getAllByText('（已关闭）')).toHaveLength(1)
  })

  // 从 s3 切到文件系统时，s3 预置的键必须撤掉：env_auth 不是 local 的参数，
  // 留着会被工作节点拒绝，整个远端配置下发失败。
  it('drops s3 defaults when the type switches to a filesystem remote', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    await user.type(screen.getByLabelText(/名称/), 'switched')
    await screen.findByRole('checkbox', { name: /禁用环境凭证探测/ })
    await user.selectOptions(screen.getByRole('combobox', { name: /类型/ }), 'local')
    await user.type(await screen.findByLabelText('挂载点 1'), '/data')

    await user.click(screen.getByRole('button', { name: '保存远端' }))
    await waitFor(() => expect(api.createRemote).toHaveBeenCalled())
    const body = api.createRemote.mock.calls[0][0]
    expect(body.params.env_auth).toBeUndefined()
    expect(body.params.no_check_bucket).toBeUndefined()
  })

  // 详情页（view）必须展示同一套勾选情况：哪些默认值开着属于「这个远端是什么」，
  // 只在编辑页可见就意味着只能靠改一次才知道。
  it('shows the default switches as read-only on the detail page', async () => {
    api.listRemotes.mockResolvedValue({
      ...remotes,
      items: [
        {
          ...remotes.items[0],
          params: { ...remotes.items[0].params, env_auth: 'false' },
        },
        remotes.items[1],
      ],
    })
    renderPage('/remotes/rem1')
    expect(await screen.findByRole('heading', { name: '远端详情' })).toBeInTheDocument()

    // 开关在远端详情数据返回前就以未勾选状态渲染，findByRole 会立即返回；
    // 必须等 params 落地后再断言 checked，否则 CI 慢时偶发失败。
    await waitFor(() =>
      expect(screen.getByRole('checkbox', { name: /禁用环境凭证探测/ })).toBeChecked(),
    )
    const on = screen.getByRole('checkbox', { name: /禁用环境凭证探测/ })
    expect(on).toBeDisabled()
    // 没写入 params 的候选显示为未勾选，而不是「已生效」。
    const off = screen.getByRole('checkbox', { name: /跳过目标桶存在性检查/ })
    expect(off).not.toBeChecked()
    expect(off).toBeDisabled()
  })

  it('shows the sftp candidates for a filesystem remote with SFTP enabled', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    await user.selectOptions(screen.getByLabelText(/类型/), 'local')
    await user.click(screen.getByRole('checkbox', { name: /开启 SFTP 访问/ }))

    expect(await screen.findByRole('checkbox', { name: /关闭 SFTP hash 能力探测/ })).toBeInTheDocument()
    expect(screen.queryByRole('checkbox', { name: /禁用环境凭证探测/ })).not.toBeInTheDocument()
  })

  // chunk_size：默认 64Mi，按 Mi 编辑，关闭即不发送；非法值阻止保存并给出提示。
  it('shows chunk_size as an editable Mi value defaulting to 64', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    await user.type(screen.getByLabelText(/名称/), 'chunk-default')

    const toggle = await screen.findByRole('checkbox', { name: /S3 上传分片大小/ })
    await waitFor(() => expect(toggle).toBeChecked())
    const input = screen.getByLabelText('chunk_size（Mi）')
    await waitFor(() => expect(input).toHaveValue('64'))
    expect(input).toBeEnabled()

    await user.click(screen.getByRole('button', { name: '保存远端' }))
    await waitFor(() => expect(api.createRemote).toHaveBeenCalledTimes(1))
    const body = api.createRemote.mock.calls[0][0]
    expect(body.params.chunk_size).toBe('64Mi')
    expect(body.defaults_disabled).toEqual([])
  })

  it('submits an adjusted chunk_size in Mi', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    await user.type(screen.getByLabelText(/名称/), 'chunk-200')

    const input = await screen.findByLabelText('chunk_size（Mi）')
    await user.clear(input)
    await user.type(input, '200')
    expect(input).toHaveValue('200')
    expect(screen.queryByText(/chunk_size 必须是/)).not.toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: '保存远端' }))
    await waitFor(() => expect(api.createRemote).toHaveBeenCalledTimes(1))
    expect(api.createRemote.mock.calls[0][0].params.chunk_size).toBe('200Mi')
  })

  it('keeps the switch on and blocks saving when the chunk_size field is cleared', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    await user.type(screen.getByLabelText(/名称/), 'chunk-empty')

    const toggle = await screen.findByRole('checkbox', { name: /S3 上传分片大小/ })
    await waitFor(() => expect(toggle).toBeChecked())
    const input = screen.getByLabelText('chunk_size（Mi）')
    await user.clear(input)
    // 清空是非法值，不应被误判成「关闭开关」。
    expect(toggle).toBeChecked()
    expect(input).toHaveValue('')
    expect(screen.getByText(/chunk_size 必须是 5 到 5120 之间的整数 Mi/)).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: '保存远端' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('chunk_size 必须是 5 到 5120 之间的整数 Mi')
    expect(api.createRemote).not.toHaveBeenCalled()
  })

  it('turns chunk_size back on with the default after it was switched off', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    await user.type(screen.getByLabelText(/名称/), 'chunk-back-on')

    const toggle = await screen.findByRole('checkbox', { name: /S3 上传分片大小/ })
    await waitFor(() => expect(toggle).toBeChecked())
    await user.click(toggle)
    expect(screen.getByLabelText('chunk_size（Mi）')).toBeDisabled()
    await user.click(toggle)
    expect(toggle).toBeChecked()
    expect(screen.getByLabelText('chunk_size（Mi）')).toHaveValue('64')
    expect(screen.getByLabelText('chunk_size（Mi）')).toBeEnabled()

    await user.click(screen.getByRole('button', { name: '保存远端' }))
    await waitFor(() => expect(api.createRemote).toHaveBeenCalledTimes(1))
    expect(api.createRemote.mock.calls[0][0].params.chunk_size).toBe('64Mi')
    expect(api.createRemote.mock.calls[0][0].defaults_disabled).toEqual([])
  })

  it('drops a custom chunk_size when the type switches away from s3', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    await user.type(screen.getByLabelText(/名称/), 'chunk-switch')
    const input = await screen.findByLabelText('chunk_size（Mi）')
    await user.clear(input)
    await user.type(input, '200')

    await user.selectOptions(screen.getByLabelText(/类型/), 'local')
    await user.type(await screen.findByLabelText('挂载点 1'), '/data')
    await user.click(screen.getByRole('button', { name: '保存远端' }))
    await waitFor(() => expect(api.createRemote).toHaveBeenCalledTimes(1))
    const body = api.createRemote.mock.calls[0][0]
    expect(body.params.chunk_size).toBeUndefined()
    expect(body.defaults_disabled).not.toContain('chunk_size')
  })

  it.each([
    ['0', '0'],
    ['4', '4'],
    ['5121', '5121'],
    ['12.5', '12.5'],
    ['abc', 'abc'],
    ['', ''],
  ])('blocks saving an invalid chunk_size %j', async (typed, shown) => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    await user.type(screen.getByLabelText(/名称/), 'chunk-bad')

    const input = await screen.findByLabelText('chunk_size（Mi）')
    await user.clear(input)
    if (typed) await user.type(input, typed)
    expect(input).toHaveValue(shown)
    expect(screen.getByText(/chunk_size 必须是 5 到 5120 之间的整数 Mi/)).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: '保存远端' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('chunk_size 必须是 5 到 5120 之间的整数 Mi')
    expect(api.createRemote).not.toHaveBeenCalled()
  })

  it('turns chunk_size off by removing the key and records the refusal', async () => {
    const user = userEvent.setup()
    renderPage('/remotes/new')
    await screen.findByRole('heading', { name: '添加远端' })
    await user.type(screen.getByLabelText(/名称/), 'chunk-off')

    const toggle = await screen.findByRole('checkbox', { name: /S3 上传分片大小/ })
    await waitFor(() => expect(toggle).toBeChecked())
    const input = screen.getByLabelText('chunk_size（Mi）')
    await user.clear(input)
    await user.type(input, '200')

    await user.click(toggle)
    expect(toggle).not.toBeChecked()
    expect(screen.getByText('（已关闭）')).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: '保存远端' }))
    await waitFor(() => expect(api.createRemote).toHaveBeenCalledTimes(1))
    const body = api.createRemote.mock.calls[0][0]
    expect(body.params.chunk_size).toBeUndefined()
    expect(body.defaults_disabled).toContain('chunk_size')
  })

  it('shows the saved chunk_size read-only on the detail page', async () => {
    api.listRemotes.mockResolvedValue({
      ...remotes,
      items: [
        { ...remotes.items[0], params: { ...remotes.items[0].params, chunk_size: '200Mi' } },
        remotes.items[1],
      ],
    })
    renderPage('/remotes/rem1')
    await screen.findByRole('heading', { name: '远端详情' })

    expect(await screen.findByText(/chunk_size = 200Mi/)).toBeInTheDocument()
    const toggle = screen.getByRole('checkbox', { name: /S3 上传分片大小/ })
    await waitFor(() => expect(toggle).toBeChecked())
    expect(toggle).toBeDisabled()
    expect(screen.queryByLabelText('chunk_size（Mi）')).not.toBeInTheDocument()
  })

  it('can tune chunk_size on an existing S3 remote in edit mode', async () => {
    api.listRemotes.mockResolvedValue({
      ...remotes,
      items: [
        { ...remotes.items[0], params: { ...remotes.items[0].params, chunk_size: '64Mi' } },
        remotes.items[1],
      ],
    })
    const user = userEvent.setup()
    renderPage('/remotes/rem1/edit')
    await screen.findByRole('heading', { name: '修改远端' })

    const input = await screen.findByLabelText('chunk_size（Mi）')
    await waitFor(() => expect(input).toHaveValue('64'))
    await user.clear(input)
    await user.type(input, '256')
    await user.click(screen.getByRole('button', { name: '保存远端' }))
    await waitFor(() => expect(api.updateRemote).toHaveBeenCalledTimes(1))
    const body = api.updateRemote.mock.calls[0][1]
    expect(body.params.chunk_size).toBe('256Mi')
    expect(body.params.dm_defaults_disabled).toBeUndefined()
  })
})
