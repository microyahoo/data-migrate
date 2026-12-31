import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, waitFor, fireEvent, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter, Routes, Route, useNavigate } from 'react-router-dom'
import { TaskCreatePage } from './TaskCreatePage'
import { ToastViewport, useToastStore } from '@/components/shared/Toast'
import { useAuthStore } from '@/stores/auth'
import { INLINE_FILTER_PATH_MAX_BYTES, INLINE_FILTER_PATH_MAX_BYTES_PER_LINE, INLINE_FILTER_PATH_MAX_LINES } from '@/lib/task'

const api = vi.hoisted(() => ({
  listRemotes: vi.fn(),
  listRegions: vi.fn(),
  listWorkers: vi.fn(),
  createTask: vi.fn(),
  getTask: vi.fn(),
  listTaskFilterPaths: vi.fn(),
  uploadPathsFile: vi.fn(),
  createInsightManifest: vi.fn(),
  getInsightTask: vi.fn(),
}))

vi.mock('@/api/remotes', () => ({ listRemotes: api.listRemotes }))
vi.mock('@/api/regions', () => ({ listRegions: api.listRegions }))
vi.mock('@/api/workers', () => ({ listWorkers: api.listWorkers }))
vi.mock('@/api/tasks', () => ({
  createTask: api.createTask,
  getTask: api.getTask,
  listTaskFilterPaths: api.listTaskFilterPaths,
  uploadPathsFile: api.uploadPathsFile,
}))
vi.mock('@/api/manifests', () => ({ createInsightManifest: api.createInsightManifest, getInsightTask: api.getInsightTask }))

const regions = { items: [{ id: 'r0', code: 'idc', name: '深圳总部', built_in: true, has_landing_target: true }] }
const remotes = {
  items: [
    { id: 'rem1', name: 's3box', type: 's3', params: { dm_region: 'idc' }, created_at: '2026-09-04T00:00:00Z', updated_at: '2026-09-04T00:00:00Z' },
    { id: 'rem3', name: 'bucketbox', type: 's3', params: { dm_region: 'idc', root: 'cfs-volume-a' }, created_at: '2026-09-04T00:00:00Z', updated_at: '2026-09-04T00:00:00Z' },
    { id: 'rem2', name: 'localbox', type: 'local', params: { dm_region: 'idc' }, mount_points: ['/data'], created_at: '2026-09-04T00:00:00Z', updated_at: '2026-09-04T00:00:00Z' },
  ],
  total: 2,
  page: 1,
  size: 100,
}

function renderCreate(route = '/sync/new', setupCache?: (qc: QueryClient) => void) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  setupCache?.(queryClient)
  // sync/landing 路由渲染同一组件类型，实例被复用：用导航按钮模拟路由切换
  function NavButtons() {
    const nav = useNavigate()
    return (
      <>
        <button onClick={() => nav('/landing/new?copy=t1')}>nav-landing</button>
        <button onClick={() => nav('/landing/new')}>nav-landing-plain</button>
        <button onClick={() => nav('/sync/new')}>nav-plain</button>
      </>
    )
  }
  const utils = render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={[route]}>
        <Routes>
          <Route path="/sync/new" element={<TaskCreatePage taskType="sync" />} />
          <Route path="/warmup/new" element={<TaskCreatePage taskType="warmup" />} />
          <Route path="/warmup" element={<div>预热任务列表页</div>} />
          <Route path="/landing/new" element={<TaskCreatePage taskType="landing" />} />
		  <Route path="/insight/new" element={<TaskCreatePage taskType="insight" />} />
          <Route path="/tasks" element={<div>任务列表页</div>} />
		  <Route path="/insight" element={<div>洞察任务列表页</div>} />
        </Routes>
        <NavButtons />
        <ToastViewport />
      </MemoryRouter>
    </QueryClientProvider>,
  )
  return { ...utils, queryClient }
}

function comboBoxes() {
  return screen.getAllByRole('combobox') as HTMLSelectElement[]
}

function picker(optionText: string) {
  return comboBoxes().filter((s) => Array.from(s.options).some((o) => o.textContent === optionText))
}

function hasOption(sel: HTMLSelectElement, value: string) {
  return Array.from(sel.options).some((o) => o.value === value)
}

function enabledRemoteSelects() {
  return comboBoxes().filter((s) => !s.disabled && (hasOption(s, 's3box') || hasOption(s, 'localbox')))
}

async function fillRemotes(user: ReturnType<typeof userEvent.setup>, source: string, target: string) {
  await user.selectOptions(picker('选择区域…')[0], 'idc')
  await user.selectOptions(enabledRemoteSelects().find((s) => s.value === '' && hasOption(s, source))!, source)
  await user.selectOptions(picker('选择区域…')[1], 'idc')
  await user.selectOptions(enabledRemoteSelects().find((s) => s.value === '' && hasOption(s, target))!, target)
}

async function fillBasicSync(user: ReturnType<typeof userEvent.setup>, name = 'daily-sync') {
  await screen.findByRole('heading', { name: '新建同步任务' })
  await user.type(screen.getByPlaceholderText('为该任务取一个名字'), name)
  await fillRemotesWithSource(user, 's3box', 's3box')
}

// s3box has no params.root, so a bare "s3box:" is the whole object-storage
// service and a bare "s3box:bucket" is a whole bucket — both are refused now.
// The fixtures below are about form behaviour, not the scope rule, so they select
// a real dataset. Tests that exercise the rule set the path themselves.
async function fillRemotesWithSource(
  user: ReturnType<typeof userEvent.setup>,
  source: string,
  target: string,
  sourcePath = 'datasets/2026',
) {
  await fillRemotes(user, source, target)
  // The source picker offers both files and directories, so its placeholder
  // differs from the destination's directory-only one.
  const sourceSub = screen.getAllByPlaceholderText('输入文件或目录路径（留空为根目录），或点右侧“浏览”选择')[0]
  fireEvent.change(sourceSub, { target: { value: sourcePath } })
  fireEvent.blur(sourceSub)
  await waitFor(() => expect(sourceSub).toHaveValue(sourcePath))
}

async function confirmCreate(user: ReturnType<typeof userEvent.setup>, submitLabel: string) {
  await user.click(screen.getByRole('button', { name: submitLabel }))
  const dialog = await screen.findByText('确认任务配置')
  expect(dialog).toBeInTheDocument()
  await user.click(screen.getByRole('button', { name: '确认创建' }))
}

beforeEach(() => {
  vi.clearAllMocks()
  useToastStore.setState({ toasts: [] })
  useAuthStore.setState({
    user: {
      username: 'alice',
      console_max_shards_per_worker: 2,
      capabilities: { 'task.create': true, 'task.update': true, 'landing.create': true, 'landing.update': true, 'warmup.create': true, 'insight.create': true },
    },
    capabilities: { 'task.create': true, 'task.update': true, 'landing.create': true, 'landing.update': true, 'warmup.create': true, 'insight.create': true },
    loading: false,
  })
  api.listRemotes.mockResolvedValue(remotes)
  api.listRegions.mockResolvedValue(regions)
  api.listWorkers.mockResolvedValue([])
  api.listTaskFilterPaths.mockResolvedValue({ items: [], total: 0, page: 1, size: 100 })
  api.createTask.mockResolvedValue({ id: 'created-1' })
	api.createInsightManifest.mockResolvedValue({ id: 'manifest-1', output_path: '/shared/work/insight-tasks/manifest-1/processor/source-files.txt' })
})

describe('TaskCreatePage', () => {
  it('copies an insight selection without mixing the root and candidate TXT', async () => {
    api.getInsightTask.mockResolvedValue({ id: 'diff-1', name: 'export', task_type: 'insight', insight_kind: 'export', source_fs: 'localbox:/data/training', manifest_fs: 'localbox:/data/selection.txt', list_type: 'dir_list', list_concurrency: 32, sort_parallel: 16, sort_memory: '2G' })
    const user = userEvent.setup()
    renderCreate('/insight/new?copy=diff-1')
    await screen.findByDisplayValue('export 副本')
    await confirmCreate(user, '新建导出清单')
    await waitFor(() => expect(api.createInsightManifest).toHaveBeenCalledWith(expect.objectContaining({ mode: 'export', source_fs: 'localbox:/data/training', manifest_fs: 'localbox:/data/selection.txt', list_type: 'dir_list', list_concurrency: 32, sort_parallel: 16, sort_memory: '2G' })))
    expect(api.getTask).not.toHaveBeenCalled()
  })
  it('renders sync create form as stacked per-section cards', async () => {
    renderCreate()
    expect(await screen.findByRole('heading', { name: '新建同步任务' })).toBeInTheDocument()
    expect(screen.getByRole('heading', { name: '基本信息' })).toBeInTheDocument()
    expect(screen.getByRole('heading', { name: '数据路径' })).toBeInTheDocument()
    expect(screen.getByRole('heading', { name: '传输选项' })).toBeInTheDocument()
    expect(screen.getByRole('heading', { name: '文件筛选' })).toBeInTheDocument()
    expect(screen.getByRole('heading', { name: '指定工作节点' })).toBeInTheDocument()
    expect(screen.getByPlaceholderText('为该任务取一个名字')).toBeInTheDocument()
    expect(screen.getByText('源端')).toBeInTheDocument()
    expect(screen.getByText('目标端')).toBeInTheDocument()
    expect(screen.getByText('同名文件冲突策略')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: '全部文件' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: '指定清单' })).toBeInTheDocument()
    expect(screen.getByText(/不指定（自动分配）/)).toBeInTheDocument()
  })

  it('shows list content before provider and explains provider limits', async () => {
    const user = userEvent.setup()
    renderCreate()
    await screen.findByRole('heading', { name: '新建同步任务' })
    await user.click(screen.getByRole('button', { name: '指定清单' }))
    expect(screen.getByText('清单内容')).toBeInTheDocument()
    expect(screen.queryByText('清单提供方式')).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: '文件路径' }))
    const selectedBodyText = document.body.textContent || ''
    expect(selectedBodyText.indexOf('清单内容')).toBeLessThan(selectedBodyText.indexOf('清单提供方式'))
    expect(screen.getByText(`最多 ${INLINE_FILTER_PATH_MAX_LINES.toLocaleString('zh-CN')} 条 / ${INLINE_FILTER_PATH_MAX_BYTES / 1024 / 1024} MiB；单条路径 ≤ ${INLINE_FILTER_PATH_MAX_BYTES_PER_LINE / 1024} KiB`)).toBeInTheDocument()
    expect(screen.getByText('文件不超过 10 GB')).toBeInTheDocument()
    expect(screen.getByText('适合大清单；需工作节点可访问')).toBeInTheDocument()
  })

  it('shows region and IP tags for selectable Workers', async () => {
    api.listWorkers.mockResolvedValue([{
      id: 'worker-a',
      rc_addr: '10.0.0.21:5572',
      status: 'online',
      active_shards: 0,
      last_seen: '2026-09-04T00:00:00Z',
      scheduling_disabled: false,
      max_shards: 8,
      region: 'idc',
      ip_address: '10.0.0.21',
    }])
    const user = userEvent.setup()
    renderCreate()
    await screen.findByRole('heading', { name: '新建同步任务' })
    await user.click(screen.getByText('不指定（自动分配）'))
    expect(screen.getByText('区域 深圳总部')).toBeInTheDocument()
    expect(screen.getByText('IP 10.0.0.21')).toBeInTheDocument()
  })

  it('shows inline validation when creating without required fields', async () => {
    const user = userEvent.setup()
    renderCreate()
    await screen.findByRole('heading', { name: '新建同步任务' })
    await user.click(screen.getByRole('button', { name: '新建同步任务' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('请填写任务名称')
    const input = screen.getByPlaceholderText('为该任务取一个名字')
    expect(input).toHaveAttribute('aria-invalid', 'true')
    await user.type(input, 'gated-name')
    expect(input).toHaveAttribute('aria-invalid', 'false')
    // The inline error clears, but the toast pushed on submit lingers by design
    // (errors keep 8s so the reason can be read), so assert on the field state
    // rather than on the text being gone from the whole document.
    expect(input).not.toHaveAttribute('aria-invalid', 'true')
    expect(screen.getByRole('alert')).toHaveTextContent('请选择源端远端')
  })

  it('rejects an oversized task name and accepts a boundary-length Unicode name', async () => {
    const user = userEvent.setup()
    renderCreate()
    const input = await screen.findByPlaceholderText('为该任务取一个名字')
    const name = '名'.repeat(63) + '🚀'
    fireEvent.change(input, { target: { value: name + 'a' } })
    expect(input).toHaveAttribute('aria-invalid', 'true')
    await user.click(screen.getByRole('button', { name: '新建同步任务' }))
    expect(screen.getByRole('alert')).toHaveTextContent('任务名称最多 64 个字符')
    expect(api.createTask).not.toHaveBeenCalled()
    fireEvent.change(input, { target: { value: name } })
    expect(input).toHaveAttribute('aria-invalid', 'false')
  })

  it('requires list content before showing or submitting a list provider', async () => {
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user, 'list-content-required')
    await user.click(screen.getByRole('button', { name: '指定清单' }))
    expect(screen.queryByRole('button', { name: /直接粘贴清单/ })).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: '新建同步任务' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('请选择清单内容')
    expect(api.createTask).not.toHaveBeenCalled()
  })

  it('blocks create until both remotes are chosen', async () => {
    const user = userEvent.setup()
    renderCreate()
    await screen.findByRole('heading', { name: '新建同步任务' })
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'path-test')
    await user.click(screen.getByRole('button', { name: '新建同步任务' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('请选择源端远端')
    expect(api.createTask).not.toHaveBeenCalled()
  })

  it('no longer offers a sync-direction selector', async () => {
    renderCreate()
    await screen.findByRole('heading', { name: '新建同步任务' })
    expect(screen.queryByText('同步方向')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: '双向同步' })).not.toBeInTheDocument()
  })

  it('shows full config summary and only creates after confirm', async () => {
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user)
    await user.click(screen.getByRole('button', { name: '新建同步任务' }))
    const dialog = await screen.findByText('确认任务配置')
    expect(dialog).toBeInTheDocument()
    expect(screen.getByText('daily-sync')).toBeInTheDocument()
    expect(screen.getAllByText('全部文件').length).toBeGreaterThan(0)
    expect(api.createTask).not.toHaveBeenCalled()
    await user.click(screen.getByRole('button', { name: '返回修改' }))
    expect(screen.queryByText('确认任务配置')).not.toBeInTheDocument()
    expect(api.createTask).not.toHaveBeenCalled()
    await user.click(screen.getByRole('button', { name: '新建同步任务' }))
    await user.click(screen.getByRole('button', { name: '确认创建' }))
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(
        expect.objectContaining({
          name: 'daily-sync',
          task_type: 'sync',
          source_fs: 's3box:datasets/2026',
          destination_fs: 's3box:',
          filter_type: 'all',
          conflict_policy: 'newest',
        }),
      )
    })
    // 未指定优先级时不发送该字段，由服务端按任务类型取默认值。
    expect(api.createTask.mock.calls[0][0]).not.toHaveProperty('priority')
    expect(await screen.findByText('任务创建成功')).toBeInTheDocument()
    expect(await screen.findByText('任务列表页')).toBeInTheDocument()
  })

  it('creates a warmup task with a per-Worker shard limit', async () => {
    const user = userEvent.setup()
    renderCreate('/warmup/new')
    await screen.findByRole('heading', { name: '新建预热任务' })
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'warmup-limit')
    await fillRemotesWithSource(user, 's3box', 'localbox')
    await user.selectOptions(screen.getByLabelText('每工作节点分片上限'), '2')
    await confirmCreate(user, '新建预热任务')
    await waitFor(() => expect(api.createTask).toHaveBeenCalledWith(
      expect.objectContaining({ task_type: 'warmup', max_shards_per_worker: 2 }),
    ))
  })

  it('creates a sync task with a per-Worker shard limit', async () => {
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user, 'fair-sync')
    await user.selectOptions(screen.getByLabelText('每工作节点分片上限'), '2')

    await confirmCreate(user, '新建同步任务')

    await waitFor(() => expect(api.createTask).toHaveBeenCalledWith(
      expect.objectContaining({ max_shards_per_worker: 2 }),
    ))
  })

  it('hides the feishu notify switch when feishu is not enabled for the user', async () => {
    renderCreate()
    await screen.findByRole('heading', { name: '新建同步任务' })
    expect(screen.queryByRole('switch', { name: '飞书通知' })).not.toBeInTheDocument()
  })

  it('sends feishu_notify when the creator turns on the feishu switch', async () => {
    useAuthStore.setState({ user: { ...useAuthStore.getState().user, feishu_enabled: true } })
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user, 'notify-sync')
    const toggle = screen.getByRole('switch', { name: '飞书通知' })
    expect(toggle).toHaveAttribute('aria-checked', 'false')
    await user.click(toggle)
    expect(toggle).toHaveAttribute('aria-checked', 'true')

    await confirmCreate(user, '新建同步任务')

    await waitFor(() => expect(api.createTask).toHaveBeenCalledWith(
      expect.objectContaining({ name: 'notify-sync', feishu_notify: true }),
    ))
  })

	it('creates a list-first sync task without artifact storage input', async () => {
		const user = userEvent.setup()
		renderCreate()
		await fillBasicSync(user, 'list-first-task')
		await user.click(screen.getByText('展开配置'))
		await user.click(screen.getByRole('checkbox', { name: /源端列举并流式同步/ }))

		await confirmCreate(user, '新建同步任务')

    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(
				expect.objectContaining({
					name: 'list-first-task',
					list_first_copy: true,
				}),
			)
			expect(api.createTask.mock.calls[0][0]).not.toHaveProperty('manifest_storage_fs')
		})
	})

	it('creates an export manifest from the insight task form', async () => {
		const user = userEvent.setup()
		const { queryClient } = renderCreate('/insight/new', (cache) => {
      cache.setQueryData(['tasks', 'insight', 'page'], { total: 0 })
    })
		await screen.findByRole('heading', { name: '新建洞察任务' })
		await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'source-export')
		await user.click(screen.getByRole('radio', { name: /导出清单/ }))
		await user.selectOptions(picker('选择区域…')[0], 'idc')
		await user.selectOptions(enabledRemoteSelects().find((s) => s.value === '' && hasOption(s, 's3box'))!, 's3box')

		await confirmCreate(user, '新建导出清单')

		await waitFor(() => {
				expect(api.createInsightManifest).toHaveBeenCalledWith(expect.objectContaining({
					mode: 'export',
					name: 'source-export',
					source_fs: 's3box:',
					list_type: 'all_files',
				}))
				expect(api.createInsightManifest.mock.calls[0][0].manifest_fs).toBeUndefined()
			})
		expect(await screen.findByText('洞察任务列表页')).toBeInTheDocument()
    expect(queryClient.getQueryState(['tasks', 'insight', 'page'])?.isInvalidated).toBe(true)
	})

	it('sends export_attrs and md5 only in export mode', async () => {
		const user = userEvent.setup()
		renderCreate('/insight/new')
		await screen.findByRole('heading', { name: '新建洞察任务' })
		await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'attrs-export')
		await user.click(screen.getByRole('radio', { name: /导出清单/ }))
		expect(screen.queryByLabelText('每工作节点分片上限')).not.toBeInTheDocument()
		await user.selectOptions(picker('选择区域…')[0], 'idc')
		await user.selectOptions(enabledRemoteSelects().find((s) => s.value === '' && hasOption(s, 's3box'))!, 's3box')

		// Path 恒选且不可取消；再勾 Size 与 AccessTime。
		expect(screen.getByRole('button', { name: /^文件路径（Path）$/ })).toBeDisabled()
		await user.click(screen.getByRole('button', { name: /^文件大小（Size）$/ }))
		await user.click(screen.getByRole('button', { name: /^最后访问时间（AccessTime）$/ }))
		await user.click(screen.getByRole('checkbox', { name: /计算 MD5/ }))

		await confirmCreate(user, '新建导出清单')

		await waitFor(() => {
			const body = api.createInsightManifest.mock.calls[0][0]
			// 必须按 canonical 序（与后端 exportAttrCanonical 一致）。
			expect(body.export_attrs).toEqual(['Path', 'Size', 'AccessTime'])
			expect(body.export_hash).toBe('md5sum')
		})
	})

	it('omits Name and CreationTime from the attribute picker', async () => {
		const user = userEvent.setup()
		renderCreate('/insight/new')
		await screen.findByRole('heading', { name: '新建洞察任务' })
		await user.click(screen.getByRole('radio', { name: /导出清单/ }))

		expect(screen.queryByRole('button', { name: /^文件名/ })).not.toBeInTheDocument()
		expect(screen.queryByRole('button', { name: /^创建时间/ })).not.toBeInTheDocument()
	})

	it('restores export attrs when copying an export manifest', async () => {
		api.getInsightTask.mockResolvedValue({
			id: 'diff-attrs', name: 'export', task_type: 'insight', insight_kind: 'export',
			source_fs: 'localbox:/data/training', list_type: 'file_list',
			export_attrs: ['Path', 'Size', 'AccessTime'], export_hash: 'md5sum',
			list_concurrency: 32, sort_parallel: 16, sort_memory: '2G',
		})
		renderCreate('/insight/new?copy=diff-attrs')
		await screen.findByDisplayValue('export 副本')

		// 三个属性按钮都应处于选中态，MD5 开关打开。
		// 选中态与数据同步的按钮组同一套 class。
		for (const label of [/^文件路径（Path）$/, /^文件大小（Size）$/, /^最后访问时间（AccessTime）$/]) {
			expect(screen.getByRole('button', { name: label })).toHaveClass('border-brand')
		}
		expect(screen.getByRole('checkbox', { name: /计算 MD5/ })).toBeChecked()
		// 未回填的项必须保持未选中，避免「复制即全选」。
		expect(screen.getByRole('button', { name: /^文件类型（Type）$/ })).not.toHaveClass('border-brand')
	})

	it('sends a pasted selection inline instead of manifest_fs', async () => {
		const user = userEvent.setup()
		renderCreate('/insight/new')
		await screen.findByRole('heading', { name: '新建洞察任务' })
		await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'paste-export')
		await user.click(screen.getByRole('radio', { name: /导出清单/ }))
		await user.click(screen.getByRole('button', { name: '指定文件' }))
		await user.selectOptions(picker('选择区域…')[0], 'idc')
		await user.selectOptions(enabledRemoteSelects().find((s) => s.value === '' && hasOption(s, 's3box'))!, 's3box')

		// 默认来源就是粘贴。
		await user.type(
			screen.getByPlaceholderText(/每行一个文件路径/),
			'a.txt\nb/c.txt\na.txt',
		)

		await confirmCreate(user, '新建导出清单')

		await waitFor(() => {
			const body = api.createInsightManifest.mock.calls[0][0]
			// 去重后按输入序，且不传 manifest_fs。
			expect(body.selection_paths).toEqual(['a.txt', 'b/c.txt'])
			expect(body.manifest_fs).toBeUndefined()
		})
	})

	it('switches to a remote TXT and drops the inline selection', async () => {
		const user = userEvent.setup()
		renderCreate('/insight/new')
		await screen.findByRole('heading', { name: '新建洞察任务' })
		await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'remote-export')
		await user.click(screen.getByRole('radio', { name: /导出清单/ }))
		await user.click(screen.getByRole('button', { name: '指定文件' }))
		await user.selectOptions(picker('选择区域…')[0], 'idc')
		await user.selectOptions(enabledRemoteSelects().find((s) => s.value === '' && hasOption(s, 's3box'))!, 's3box')

		await user.click(screen.getByRole('button', { name: /从远端读取/ }))

		await waitFor(() => {
			// 切到远端后粘贴框消失，远端选择器出现。
			expect(screen.queryByPlaceholderText(/每行一个文件路径/)).not.toBeInTheDocument()
			expect(screen.getByText('候选清单文件')).toBeInTheDocument()
		})
	})

	it('blocks submit when the pasted selection is empty', async () => {
		const user = userEvent.setup()
		renderCreate('/insight/new')
		await screen.findByRole('heading', { name: '新建洞察任务' })
		await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'empty-paste')
		await user.click(screen.getByRole('radio', { name: /导出清单/ }))
		await user.click(screen.getByRole('button', { name: '指定文件' }))
		await user.selectOptions(picker('选择区域…')[0], 'idc')
		await user.selectOptions(enabledRemoteSelects().find((s) => s.value === '' && hasOption(s, 's3box'))!, 's3box')

		// 校验在确认对话框之前拦截，所以直接点提交按钮。
		await user.click(screen.getByRole('button', { name: '新建导出清单' }))

		// 同时出现在 inline 错误与 toast 里。
		expect((await screen.findAllByText('请粘贴候选清单内容')).length).toBeGreaterThan(0)
		expect(api.createInsightManifest).not.toHaveBeenCalled()
	})

	it('hides the attribute picker in diff mode', async () => {
		const user = userEvent.setup()
		renderCreate('/insight/new')
		await screen.findByRole('heading', { name: '新建洞察任务' })
		await user.click(screen.getByRole('radio', { name: /差异比对/ }))

		// 差异清单的 attrs 是 v2（§4.10 只出计划），表单不该渲染它。
		expect(screen.queryByText('属性列')).not.toBeInTheDocument()
		expect(screen.queryByRole('checkbox', { name: /计算 MD5/ })).not.toBeInTheDocument()
	})

	it('creates a capacity insight task from a pasted directory list', async () => {
		const user = userEvent.setup()
		renderCreate('/insight/new')
		await screen.findByRole('heading', { name: '新建洞察任务' })
		await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'capacity-dirs')
		await user.selectOptions(picker('选择区域…')[0], 'idc')
		await user.selectOptions(enabledRemoteSelects().find((s) => s.value === '' && hasOption(s, 'localbox'))!, 'localbox')
		const srcSub = screen.getAllByPlaceholderText('输入子目录（可留空），或点右侧“浏览”选择')[0]
		fireEvent.change(srcSub, { target: { value: 'datasets' } })
		fireEvent.blur(srcSub)

		expect(screen.getByRole('button', { name: '全部目录' })).toHaveAttribute('aria-pressed', 'true')
		await user.click(screen.getByRole('button', { name: '目录清单' }))
		expect(screen.getByRole('button', { name: '目录清单' })).toHaveAttribute('aria-pressed', 'true')
		// Submitting the empty list is blocked before the confirmation page;
		// otherwise the server would silently fall back to scanning all dirs.
		await user.click(screen.getByRole('button', { name: '新建洞察任务' }))
		expect((await screen.findAllByText('请粘贴至少一个目录路径')).length).toBeGreaterThan(0)
		expect(api.createTask).not.toHaveBeenCalled()

		fireEvent.change(screen.getByLabelText('目录清单'), { target: { value: 'data/users/\nlogs/2024/\ndata/users/' } })
		expect(screen.getByText('已添加 2 条去重路径')).toBeInTheDocument()
		const limit = screen.getByLabelText('每工作节点分片上限')
		expect(limit).toHaveValue('1')
		await user.selectOptions(limit, '2')
		await user.click(screen.getByRole('button', { name: '新建洞察任务' }))
		await screen.findByText('确认任务配置')
		expect(screen.getByText('2 个')).toBeInTheDocument()
		await user.click(screen.getByRole('button', { name: '确认创建' }))
		await waitFor(() => expect(api.createTask).toHaveBeenCalledWith(expect.objectContaining({
			name: 'capacity-dirs',
			max_shards_per_worker: 2,
			task_type: 'insight',
			source_fs: 'localbox:/data/datasets',
			filter_type: 'dir_list',
			filter_paths: ['data/users/', 'logs/2024/'],
		})))
		const body = api.createTask.mock.calls[0][0]
		expect(body).not.toHaveProperty('destination_fs')
		expect(body).not.toHaveProperty('manifest_mode')
	})

	it('copies a capacity insight directory list back into the form', async () => {
		api.getInsightTask.mockResolvedValue({
			id: 'task_cap', name: 'capacity-dirs', task_type: 'insight', insight_kind: 'capacity',
			max_shards_per_worker: 2,
			source_fs: 'localbox:/data/datasets', filter_type: 'dir_list', filter_paths: ['data/users/', 'logs/2024/'],
			status: 'completed', created_at: '2026-09-04T00:00:00Z', updated_at: '2026-09-04T00:00:00Z',
		})
		const user = userEvent.setup()
		renderCreate('/insight/new?copy=task_cap')
		await screen.findByDisplayValue('capacity-dirs 副本')
		expect(screen.getByLabelText('每工作节点分片上限')).toHaveValue('2')
		expect(screen.getByRole('button', { name: '目录清单' })).toHaveAttribute('aria-pressed', 'true')
		await waitFor(() => expect(screen.getByLabelText('目录清单')).toHaveValue('data/users/\nlogs/2024/'))

		await confirmCreate(user, '新建洞察任务')
		await waitFor(() => expect(api.createTask).toHaveBeenCalledWith(expect.objectContaining({
			name: 'capacity-dirs 副本',
			max_shards_per_worker: 2,
			task_type: 'insight',
			filter_type: 'dir_list',
			filter_paths: ['data/users/', 'logs/2024/'],
		})))
	})

  it('swaps source and target via exchange button', async () => {
    const user = userEvent.setup()
    renderCreate()
    await screen.findByRole('heading', { name: '新建同步任务' })
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'swap-test')
    await fillRemotes(user, 's3box', 'localbox')
    // localbox 的挂载点是 /data，留空即挂载点根，会被源范围校验拦下（正确的）。
    // 这里要验的是交换按钮本身，所以先给目标端填一个真实子目录。
    const targetSub = screen.getAllByPlaceholderText('输入子目录（可留空），或点右侧“浏览”选择').at(-1)!
    await user.type(targetSub, 'training')
    await user.click(screen.getByRole('button', { name: /交换源端和目标端/ }))
    await confirmCreate(user, '新建同步任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(
        expect.objectContaining({ source_fs: 'localbox:/data/training', destination_fs: 's3box:' }),
      )
    })
  })

  it('submits configured transfer and checker concurrency', async () => {
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user, 'concurrency-task')
    await user.type(screen.getByLabelText('并发传输数'), '8')
    await user.type(screen.getByLabelText('检查并发数'), '16')
    await confirmCreate(user, '新建同步任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(
        expect.objectContaining({ transfers: 8, checkers: 16 }),
      )
    })
  })

  it('submits configured multi-thread streams', async () => {
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user, 'streams-task')
    await user.type(screen.getByLabelText('单文件多线程流数'), '16')
    await confirmCreate(user, '新建同步任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(
        expect.objectContaining({ multi_thread_streams: 16 }),
      )
    })
  })

  it('requires at least one pasted path when using 指定清单', async () => {
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user, 'list-task')
    await user.click(screen.getByRole('button', { name: '指定清单' }))
    await user.click(screen.getByRole('button', { name: '文件路径' }))
    await user.click(screen.getByRole('button', { name: '新建同步任务' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('请粘贴至少一个文件路径')
    expect(api.createTask).not.toHaveBeenCalled()
  })

  it('rejects an oversized pasted list with a clear upload hint', async () => {
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user, 'large-paste-task')
    await user.click(screen.getByRole('button', { name: '指定清单' }))
    await user.click(screen.getByRole('button', { name: '文件路径' }))
    const paths = Array.from({ length: 50_001 }, (_, i) => `path-${i}`).join('\n')
    fireEvent.change(screen.getByPlaceholderText(/每行一个文件或目录路径/), { target: { value: paths } })
    await user.click(screen.getByRole('button', { name: '新建同步任务' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('粘贴清单不能超过 50,000 条')
    expect(api.createTask).not.toHaveBeenCalled()
  })

  it('offers the schedule section for a sync task and submits the cron', async () => {
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user, 'nightly-sync')

    // The section is now visible for sync, which used to be landing/warmup only.
    expect(screen.getByRole('heading', { name: '执行策略' })).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: '定时执行' }))
    // Scope to the schedule section: the page has other selects (region, etc).
    const scheduleSection = document.getElementById('create-schedule') as HTMLElement
    expect(scheduleSection).not.toBeNull()
    const select = within(scheduleSection).getByRole('combobox')
    await user.selectOptions(select, '0 2 * * *')

    // The time zone the expression is evaluated in must be stated in the form.
    expect(screen.getByText(/Asia\/Shanghai/)).toBeInTheDocument()

    await confirmCreate(user, '新建同步任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(
        expect.objectContaining({ name: 'nightly-sync', schedule: '0 2 * * *' }),
      )
    })
  })

  it('submits a custom cron expression for a sync task', async () => {
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user, 'custom-sync')
    await user.click(screen.getByRole('button', { name: '定时执行' }))
    const scheduleSection = document.getElementById('create-schedule') as HTMLElement
    await user.selectOptions(within(scheduleSection).getByRole('combobox'), 'custom')
    await user.type(within(scheduleSection).getByPlaceholderText('0 2 * * *'), '*/15 * * * *')
    await confirmCreate(user, '新建同步任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(
        expect.objectContaining({ schedule: '*/15 * * * *' }),
      )
    })
  })

  it('hides the schedule section for manifest-driven sync tasks', async () => {
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user, 'manifest-sync')
    // Uploading a manifest makes the task re-run by resetting shards, which the
    // server refuses to drive from cron, so the option must disappear.
    await user.click(screen.getByRole('button', { name: '指定清单' }))
    await user.click(screen.getByRole('button', { name: '文件路径' }))
    await user.click(screen.getByRole('button', { name: /上传文件/ }))
    const file = new File(['a.txt\n'], 'files.lst', { type: 'text/plain' })
    fireEvent.change(screen.getByLabelText(/点击选择/), { target: { files: [file] } })

    expect(screen.queryByRole('heading', { name: '执行策略' })).not.toBeInTheDocument()
  })

  it('explains that uploaded file_list entries are treated as files', async () => {
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user, 'upload-hint')
    await user.click(screen.getByRole('button', { name: '指定清单' }))
    await user.click(screen.getByRole('button', { name: '文件路径' }))
    // 粘贴模式允许目录条目递归，提示不应出现。
    expect(screen.queryByText(/目录条目.*不会被复制/)).not.toBeInTheDocument()
    expect(screen.queryByText(/目录下的文件会递归复制/)).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: /上传文件/ }))
    expect(screen.getByText(/目录条目.*不会被复制/)).toBeInTheDocument()
    // dir_list 的目录会递归复制，提示换成“误填文件路径不会复制”。
    await user.click(screen.getByRole('button', { name: '目录路径' }))
    expect(screen.queryByText(/目录条目.*不会被复制/)).not.toBeInTheDocument()
    expect(screen.getByText(/目录下的文件会递归复制/)).toBeInTheDocument()
    expect(screen.getByText(/填成文件路径则不会复制任何内容/)).toBeInTheDocument()
  })

  it('omits schedule when no execution mode is chosen for a sync task', async () => {
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user, 'plain-sync')
    await confirmCreate(user, '新建同步任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalled()
    })
    const body = api.createTask.mock.calls[0][0] as Record<string, unknown>
    expect(body.schedule).toBeUndefined()
  })

  it('creates a sync task from pasted file list', async () => {
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user, 'files-task')
    await user.click(screen.getByRole('button', { name: '指定清单' }))
    await user.click(screen.getByRole('button', { name: '文件路径' }))
    await user.type(screen.getByPlaceholderText(/每行一个文件或目录路径/), 'report.csv\ndata/users/profile.json')
    await confirmCreate(user, '新建同步任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(
        expect.objectContaining({
          name: 'files-task',
          filter_type: 'file_list',
          filter_paths: ['report.csv', 'data/users/profile.json'],
        }),
      )
    })
  })

  it('opts into capacity sharding for a pasted file list', async () => {
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user, 'capacity-task')
    await user.click(screen.getByRole('button', { name: '指定清单' }))
    await user.click(screen.getByRole('button', { name: '文件路径' }))
    await user.type(screen.getByPlaceholderText(/每行一个文件或目录路径/), 'a.bin\nb.bin')
    await user.click(screen.getByRole('checkbox', { name: '按容量智能分片' }))

    await confirmCreate(user, '新建同步任务')

    await waitFor(() => expect(api.createTask).toHaveBeenCalledWith(
      expect.objectContaining({ filter_type: 'file_list', capacity_sharding: true }),
    ))
  })

  it('creates a sync task from uploaded manifest and streams the file after create', async () => {
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user, 'upload-task')
    await user.click(screen.getByRole('button', { name: '指定清单' }))
    await user.click(screen.getByRole('button', { name: '文件路径' }))
    await user.click(screen.getByRole('button', { name: /上传文件/ }))
    const file = new File(['a.txt\nb.txt\n'], 'files.lst', { type: 'text/plain' })
    fireEvent.change(screen.getByLabelText(/点击选择/), { target: { files: [file] } })
    expect(await screen.findByText('files.lst')).toBeInTheDocument()
    api.uploadPathsFile.mockResolvedValue({ shards: 2, lines: 2 })
    await confirmCreate(user, '新建同步任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(
        expect.objectContaining({ name: 'upload-task', filter_type: 'file_list', manifest_mode: true }),
      )
    })
    await waitFor(() => {
      expect(api.uploadPathsFile).toHaveBeenCalled()
    })
    const [, formData] = api.uploadPathsFile.mock.calls[0]
    expect(formData).toBeInstanceOf(FormData)
    expect(formData.get('list_type')).toBe('file_list')
    expect(formData.get('file')).toBe(file)
    expect(await screen.findByText(/任务创建成功，清单切分 2 个分片/)).toBeInTheDocument()
  })

  it('validates remote manifest path in remote-list mode', async () => {
    const user = userEvent.setup()
    renderCreate()
    await fillBasicSync(user, 'manifest-task')
    await user.click(screen.getByRole('button', { name: '指定清单' }))
    await user.click(screen.getByRole('button', { name: '文件路径' }))
    // 同步任务的清单来源文案未改，仍叫「从远端读取」。
    await user.click(screen.getByRole('button', { name: /从远端读取/ }))
    await user.click(screen.getByRole('button', { name: '新建同步任务' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('请选择清单所在远端和文件')
    expect(api.createTask).not.toHaveBeenCalled()
  })

  it('prefills form from copy query param', async () => {
    api.getTask.mockResolvedValue({
      id: 't1',
      name: 'original-task',
      task_type: 'sync',
      source_fs: 's3box:/a',
      destination_fs: 's3box:/b',
      priority: 1,
      bw_limit: '10M',
      transfers: 8,
      conflict_policy: 'overwrite',
      status: 'completed',
      created_at: '2026-09-04T00:00:00Z',
      updated_at: '2026-09-04T00:00:00Z',
    })
    renderCreate('/sync/new?copy=t1')
    const nameInput = await screen.findByPlaceholderText('为该任务取一个名字')
    await waitFor(() => expect((nameInput as HTMLInputElement).value).toBe('original-task 副本'))
    await waitFor(() => expect(screen.getByLabelText('优先级')).toHaveValue('1'))
    expect(screen.getByText('复制数据同步任务')).toBeInTheDocument()
  })

  it('keeps a copied landing explicit normal priority instead of dropping it', async () => {
    api.getTask.mockResolvedValue({
      id: 't1',
      name: 'normal-priority-landing',
      task_type: 'landing',
      source_fs: 's3box:/a',
      destination_fs: 's3box:/b',
      priority: 0,
      status: 'completed',
      created_at: '2026-09-04T00:00:00Z',
      updated_at: '2026-09-04T00:00:00Z',
    })
    renderCreate('/landing/new?copy=t1')
    // landing 的「未指定」在下拉里是 'default'，只有复制预填了显式 0 才会是 '0'（普通）。
    await waitFor(() => expect(screen.getByLabelText('优先级')).toHaveValue('0'))
  })

  it('keeps a copied default landing destination empty so the copy resolves its own default', async () => {
    api.getTask.mockResolvedValue({
      id: 't1',
      name: 'landing-default',
      task_type: 'landing',
      source_fs: 's3box:datasets/2026',
      destination_fs: 'archive-s3:archive-bucket/idc/task_1',
      destination_from_default: true,
      status: 'completed',
      created_at: '2026-09-04T00:00:00Z',
      updated_at: '2026-09-04T00:00:00Z',
    })
    const user = userEvent.setup()
    renderCreate('/landing/new?copy=t1')
    const nameInput = await screen.findByPlaceholderText('为该任务取一个名字')
    await waitFor(() => expect((nameInput as HTMLInputElement).value).toBe('landing-default 副本'))
    // The resolved default archive path is not copied into the form as an
    // explicit destination (nor leaked into the DOM).
    expect(document.body.innerHTML).not.toContain('archive-bucket')
    await confirmCreate(user, '新建归档任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(expect.objectContaining({
        name: 'landing-default 副本', task_type: 'landing', destination_fs: '',
      }))
    })
  })

  it('numbers the name when copying an already copied task', async () => {
    api.getTask.mockResolvedValue({
      id: 't2',
      name: 'vepfs-sz-kk-1025 副本 副本 副本',
      task_type: 'sync',
      source_fs: 's3box:/a',
      destination_fs: 's3box:/b',
      status: 'completed',
      created_at: '2026-09-04T00:00:00Z',
      updated_at: '2026-09-04T00:00:00Z',
    })
    renderCreate('/sync/new?copy=t2')
    const nameInput = await screen.findByPlaceholderText('为该任务取一个名字')
    await waitFor(() => expect((nameInput as HTMLInputElement).value).toBe('vepfs-sz-kk-1025 副本4'))
  })

  it('numbers the name again when a numbered copy is copied', async () => {
    api.getTask.mockResolvedValue({
      id: 't3',
      name: 'vepfs-sz-kk-1025 副本2',
      task_type: 'sync',
      source_fs: 's3box:/a',
      destination_fs: 's3box:/b',
      status: 'completed',
      created_at: '2026-09-04T00:00:00Z',
      updated_at: '2026-09-04T00:00:00Z',
    })
    renderCreate('/sync/new?copy=t3')
    const nameInput = await screen.findByPlaceholderText('为该任务取一个名字')
    await waitFor(() => expect((nameInput as HTMLInputElement).value).toBe('vepfs-sz-kk-1025 副本3'))
  })

  it('does not load an oversized pasted copy into the textarea', async () => {
    api.getTask.mockResolvedValue({
      id: 'large-copy',
      name: 'large-source',
      task_type: 'sync',
      source_fs: 's3box:/a',
      destination_fs: 's3box:/b',
      filter_type: 'file_list',
      filter_paths: Array.from({ length: 50_001 }, (_, i) => `path-${i}`),
      status: 'completed',
      created_at: '2026-09-04T00:00:00Z',
      updated_at: '2026-09-04T00:00:00Z',
    })
    renderCreate('/sync/new?copy=large-copy')
    expect(await screen.findByText('源任务清单超过 1 万条，无法直接回填编辑，请改用上传清单文件')).toBeInTheDocument()
    expect(screen.queryByPlaceholderText(/每行一个文件或目录路径/)).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: /上传文件/ })).toBeInTheDocument()
  })

  it('loads copy paths through the bounded all-paths endpoint', async () => {
    api.getTask.mockResolvedValue({
      id: 'small-copy',
      name: 'small-source',
      task_type: 'sync',
      source_fs: 's3box:/a',
      destination_fs: 's3box:/b',
      filter_type: 'file_list',
      filter_paths_count: 2,
      status: 'completed',
      created_at: '2026-09-04T00:00:00Z',
      updated_at: '2026-09-04T00:00:00Z',
    })
    api.listTaskFilterPaths.mockResolvedValue({ items: ['a.txt', 'b.txt'], total: 2, page: 1, size: 2 })
    renderCreate('/sync/new?copy=small-copy')
    const textarea = await screen.findByPlaceholderText(/每行一个文件或目录路径/)
    await waitFor(() => expect((textarea as HTMLTextAreaElement).value).toBe('a.txt\nb.txt'))
    expect(api.listTaskFilterPaths).toHaveBeenCalledWith('small-copy', 1, 100, undefined, true)
  })

  it('copies a list-first task with pasted paths back as pasted paths', async () => {
    // The server marks list-first tasks manifest_mode with the placeholder
    // manifest_source "source listing"; it must not become a remote manifest path.
    api.getTask.mockResolvedValue({
      id: 'lf-copy',
      name: 'lf-source',
      task_type: 'sync',
      source_fs: 's3box:/a',
      destination_fs: 's3box:/b',
      filter_type: 'file_list',
      list_first_copy: true,
      list_first_type: 'dir_list',
      manifest_mode: true,
      manifest_source: 'source listing',
      filter_paths: ['dir-a', 'dir-b'],
      filter_paths_count: 2,
      status: 'completed',
      created_at: '2026-09-04T00:00:00Z',
      updated_at: '2026-09-04T00:00:00Z',
    })
    renderCreate('/sync/new?copy=lf-copy')
    await waitFor(() => expect(screen.getByDisplayValue(/dir-a\s+dir-b/)).toBeInTheDocument())
    expect(screen.queryByDisplayValue('source listing')).not.toBeInTheDocument()
  })

  it('does not treat a path preview as a complete copy list', async () => {
    api.getTask.mockResolvedValue({
      id: 'preview-copy',
      name: 'preview-source',
      task_type: 'sync',
      source_fs: 's3box:/a',
      destination_fs: 's3box:/b',
      filter_type: 'file_list',
      filter_paths: ['preview-only.txt'],
      filter_paths_count: 2,
      status: 'completed',
      created_at: '2026-09-04T00:00:00Z',
      updated_at: '2026-09-04T00:00:00Z',
    })
    api.listTaskFilterPaths.mockResolvedValue({ items: ['a.txt', 'b.txt'], total: 2, page: 1, size: 2 })
    renderCreate('/sync/new?copy=preview-copy')
    const textarea = await screen.findByPlaceholderText(/每行一个文件或目录路径/)
    await waitFor(() => expect((textarea as HTMLTextAreaElement).value).toBe('a.txt\nb.txt'))
    expect(api.listTaskFilterPaths).toHaveBeenCalledWith('preview-copy', 1, 100, undefined, true)
  })

  it('keeps user edits when the copy task query refetches', async () => {
    const user = userEvent.setup()
    const sourceTask = {
      id: 't1',
      name: 'original-task',
      task_type: 'sync',
      source_fs: 's3box:/a',
      destination_fs: 's3box:/b',
      status: 'completed',
      created_at: '2026-09-04T00:00:00Z',
      updated_at: '2026-09-04T00:00:00Z',
    }
    api.getTask.mockResolvedValueOnce(sourceTask).mockResolvedValue({ ...sourceTask })
    const { queryClient } = renderCreate('/sync/new?copy=t1')
    const nameInput = await screen.findByPlaceholderText('为该任务取一个名字')
    await waitFor(() => expect((nameInput as HTMLInputElement).value).toBe('original-task 副本'))
    await user.clear(nameInput)
    await user.type(nameInput, 'my-edited-copy')
    // 模拟 SSE 无差别 invalidate / 切窗口 focus 触发的 refetch（返回新对象引用）
    await queryClient.refetchQueries({ queryKey: ['task-copy'] })
    expect((screen.getByPlaceholderText('为该任务取一个名字') as HTMLInputElement).value).toBe('my-edited-copy')
  })

  it('re-fills the form when switching task type with the same copy id', async () => {
    const user = userEvent.setup()
    const sourceTask = {
      id: 't1',
      name: 'original-task',
      task_type: 'sync',
      source_fs: 's3box:/a',
      destination_fs: 's3box:/b',
      status: 'completed',
      created_at: '2026-09-04T00:00:00Z',
      updated_at: '2026-09-04T00:00:00Z',
    }
    api.getTask.mockResolvedValue(sourceTask)
    renderCreate('/sync/new?copy=t1')
    const nameInput = await screen.findByPlaceholderText('为该任务取一个名字')
    await waitFor(() => expect((nameInput as HTMLInputElement).value).toBe('original-task 副本'))
    await user.clear(nameInput)
    await user.type(nameInput, 'my-edited')
    // sync/landing 路由渲染同一组件类型，实例被复用不卸载：同 copy id 切换任务类型必须重新初始化
    await user.click(screen.getByRole('button', { name: 'nav-landing' }))
    await waitFor(() =>
      expect((screen.getByPlaceholderText('为该任务取一个名字') as HTMLInputElement).value).toBe('original-task 副本'),
    )
  })

  it('resets an explicitly chosen priority when switching task type', async () => {
    const user = userEvent.setup()
    renderCreate('/sync/new')
    await user.selectOptions(screen.getByLabelText('优先级'), '1')
    expect(screen.getByLabelText('优先级')).toHaveValue('1')
    // sync/landing 路由复用同一实例：切到 landing 后必须回到「未指定」，
    // 否则上一页显式选的高优先级会被带过去，landing 就不再走低默认值。
    await user.click(screen.getByRole('button', { name: 'nav-landing-plain' }))
    await waitFor(() => expect(screen.getByLabelText('优先级')).toHaveValue('default'))
  })

  it('does not prefill from a stale cache and fills after the fresh fetch', async () => {
    const freshTask = {
      id: 't1',
      name: 'original-task',
      task_type: 'sync',
      source_fs: 's3box:/a',
      destination_fs: 's3box:/b',
      status: 'completed',
      created_at: '2026-09-04T00:00:00Z',
      updated_at: '2026-09-04T00:00:00Z',
    }
    api.getTask.mockImplementation(
      () => new Promise((resolve) => setTimeout(() => resolve(freshTask), 30)),
    )
    const staleTask = { ...freshTask, name: 'stale-task' }
    renderCreate('/sync/new?copy=t1', (qc) => qc.setQueryData(['task-copy', 't1'], staleTask))
    const nameInput = screen.getByPlaceholderText('为该任务取一个名字') as HTMLInputElement
    expect(nameInput.value).toBe('')
    await waitFor(() => expect(nameInput.value).toBe('original-task 副本'))
  })

  it('does not prefill from cache when the fresh fetch fails and surfaces an error toast', async () => {
    // isFetchedAfterMount 在刷新失败后仍为 true（v5 失败也计入），且缓存命中时
    // status 仍是 success：必须靠 error 拦截，不得静默用旧缓存填充
    const staleTask = {
      id: 't1',
      name: 'stale-task',
      task_type: 'sync',
      source_fs: 's3box:/old',
      destination_fs: 's3box:/old2',
      status: 'completed',
      created_at: '2026-09-04T00:00:00Z',
      updated_at: '2026-09-04T00:00:00Z',
    }
    api.getTask.mockRejectedValue(new Error('boom'))
    renderCreate('/sync/new?copy=t1', (qc) => qc.setQueryData(['task-copy', 't1'], staleTask))
    expect(await screen.findByText('源任务配置加载失败，请刷新页面重试')).toBeInTheDocument()
    expect(screen.queryByDisplayValue('stale-task 副本')).not.toBeInTheDocument()
  })

  it('creates a landing task after confirm', async () => {
    const user = userEvent.setup()
    renderCreate('/landing/new')
    expect(await screen.findByRole('heading', { name: '新建归档任务' })).toBeInTheDocument()
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'landing-daily')
    await fillRemotesWithSource(user, 'localbox', 's3box')
    await confirmCreate(user, '新建归档任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(
        expect.objectContaining({
          name: 'landing-daily',
          task_type: 'landing',
          source_fs: 'localbox:/data/datasets/2026',
          destination_fs: 's3box:',
          min_age_days: 0,
        }),
      )
    })
    // 归档任务的默认优先级由服务端按类型取低，前端不发送该字段。
    expect(api.createTask.mock.calls[0][0]).not.toHaveProperty('priority')
  })

  it('sends an explicit normal priority for a landing task when chosen', async () => {
    const user = userEvent.setup()
    renderCreate('/landing/new')
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'landing-normal')
    await fillRemotesWithSource(user, 'localbox', 's3box')
    // 普通（0）与默认（低）是不同选项：显式选择必须原样发送。
    await user.selectOptions(screen.getByLabelText('优先级'), '0')
    await confirmCreate(user, '新建归档任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(
        expect.objectContaining({ name: 'landing-normal', task_type: 'landing', priority: 0 }),
      )
    })
  })

  it('creates a landing manifest task from uploaded file and streams it after create', async () => {
    const user = userEvent.setup()
    renderCreate('/landing/new')
    expect(await screen.findByRole('heading', { name: '新建归档任务' })).toBeInTheDocument()
    expect(screen.getByRole('heading', { name: '归档策略' })).toBeInTheDocument()
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'landing-manifest')
    await fillRemotesWithSource(user, 'localbox', 's3box')
    await user.click(screen.getByRole('button', { name: '指定清单' }))
    await user.click(screen.getByRole('button', { name: '文件路径' }))
    await user.click(screen.getByRole('button', { name: /上传文件/ }))
    // 上传的 file_list 不支持 min_age，控件隐藏后整个“归档策略”分区也不能留空壳。
    expect(screen.queryByRole('heading', { name: '归档策略' })).not.toBeInTheDocument()
    const file = new File(['a.txt\nb.txt\n'], 'landing.lst', { type: 'text/plain' })
    fireEvent.change(screen.getByLabelText(/点击选择/), { target: { files: [file] } })
    expect(await screen.findByText('landing.lst')).toBeInTheDocument()
    api.uploadPathsFile.mockResolvedValue({ shards: 2, lines: 2 })
    await confirmCreate(user, '新建归档任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(
        expect.objectContaining({ name: 'landing-manifest', task_type: 'landing', filter_type: 'file_list', manifest_mode: true }),
      )
    })
    await waitFor(() => expect(api.uploadPathsFile).toHaveBeenCalled())
    const [, formData] = api.uploadPathsFile.mock.calls[0]
    expect(formData.get('list_type')).toBe('file_list')
    expect(formData.get('file')).toBe(file)
  })

  it('allows an ordinary landing creator to omit destination without seeing the region default', async () => {
    const user = userEvent.setup()
    // Non-admins do not receive landing_target from /api/regions (it names a
    // possibly restricted archive bucket). The server still resolves it.
    renderCreate('/landing/new')
    await screen.findByRole('heading', { name: '新建归档任务' })
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'landing-no-default')
    await user.selectOptions(picker('选择区域…')[0], 'idc')
    await user.selectOptions(enabledRemoteSelects().find((s) => s.value === '' && hasOption(s, 'localbox'))!, 'localbox')
    const srcSub = screen.getAllByPlaceholderText('输入文件或目录路径（留空为根目录），或点右侧“浏览”选择')[0]
    fireEvent.change(srcSub, { target: { value: 'datasets/2026' } })
    fireEvent.blur(srcSub)
    expect(await screen.findByText(/由系统在创建时解析/)).toBeInTheDocument()
    await confirmCreate(user, '新建归档任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(expect.objectContaining({
        name: 'landing-no-default',
        task_type: 'landing',
        destination_fs: '',
      }))
    })
  })

  it('keeps the admin-visible default target hidden until the user asks to view it', async () => {
    const user = userEvent.setup()
    api.listRegions.mockResolvedValue({
      items: [{
        id: 'r0', code: 'idc', name: '深圳总部', built_in: true, has_landing_target: true,
        landing_target: { remote_id: 'archive', remote_name: 'archive-s3', bucket: 'archive-bucket' },
      }],
    })
    renderCreate('/landing/new')
    await screen.findByRole('heading', { name: '新建归档任务' })
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'landing-reveal-target')
    await user.selectOptions(picker('选择区域…')[0], 'idc')
    await user.selectOptions(enabledRemoteSelects().find((s) => s.value === '' && hasOption(s, 'localbox'))!, 'localbox')
    const srcSub = screen.getAllByPlaceholderText('输入文件或目录路径（留空为根目录），或点右侧“浏览”选择')[0]
    fireEvent.change(srcSub, { target: { value: 'datasets/2026' } })
    fireEvent.blur(srcSub)
    expect(await screen.findByText(/目标端可留空/)).toBeInTheDocument()
    // Default resolved target is masked in the form and on the confirmation page.
    expect(document.body.innerHTML).not.toContain('archive-bucket')
    await user.click(screen.getByRole('button', { name: '查看目标端' }))
    expect(screen.getByText(/archive-s3:archive-bucket/)).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: '隐藏目标端' }))
    expect(document.body.innerHTML).not.toContain('archive-bucket')
    // Revealing on the create form does not leak the target into the confirmation
    // page: it starts hidden again until explicitly revealed there.
    await user.click(screen.getByRole('button', { name: '查看目标端' }))
    await user.click(screen.getByRole('button', { name: '新建归档任务' }))
    expect(await screen.findByText('确认任务配置')).toBeInTheDocument()
    expect(screen.queryByText(/archive-s3:archive-bucket/)).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: '查看目标端' }))
    expect(screen.getAllByText(/archive-s3:archive-bucket/).length).toBeGreaterThan(0)
  })

  it('lets an ordinary landing creator create from a pasted list without a destination', async () => {
    const user = userEvent.setup()
    renderCreate('/landing/new')
    await screen.findByRole('heading', { name: '新建归档任务' })
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'landing-paste-list')
    await user.selectOptions(picker('选择区域…')[0], 'idc')
    await user.selectOptions(enabledRemoteSelects().find((s) => s.value === '' && hasOption(s, 'localbox'))!, 'localbox')
    const srcSub = screen.getAllByPlaceholderText('输入文件或目录路径（留空为根目录），或点右侧“浏览”选择')[0]
    fireEvent.change(srcSub, { target: { value: 'datasets/2026' } })
    fireEvent.blur(srcSub)
    await user.click(screen.getByRole('button', { name: '指定清单' }))
    await user.click(screen.getByRole('button', { name: '文件路径' }))
    fireEvent.change(screen.getByPlaceholderText(/每行一个文件或目录路径/), { target: { value: 'data/a.bin' } })
    await confirmCreate(user, '新建归档任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(expect.objectContaining({
        name: 'landing-paste-list',
        task_type: 'landing',
        destination_fs: '',
        filter_type: 'file_list',
      }))
    })
  })

  it('requires an explicit destination when the source region has no default landing target', async () => {
    const user = userEvent.setup()
    api.listRegions.mockResolvedValue({ items: [{ id: 'r0', code: 'idc', name: '深圳总部', built_in: true, has_landing_target: false }] })
    renderCreate('/landing/new')
    await screen.findByRole('heading', { name: '新建归档任务' })
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'landing-no-region-target')
    await user.selectOptions(picker('选择区域…')[0], 'idc')
    await user.selectOptions(enabledRemoteSelects().find((s) => s.value === '' && hasOption(s, 'localbox'))!, 'localbox')
    const srcSub = screen.getAllByPlaceholderText('输入文件或目录路径（留空为根目录），或点右侧“浏览”选择')[0]
    fireEvent.change(srcSub, { target: { value: 'datasets/2026' } })
    fireEvent.blur(srcSub)
    // No default target: the destination is required and the form must not
    // promise that the server will resolve one.
    expect(await screen.findByText(/未配置默认归档目标端/)).toBeInTheDocument()
    expect(api.createTask).not.toHaveBeenCalled()
  })

  it('blocks landing source remote roots and bare S3 buckets with filter all, like sync', async () => {
    const user = userEvent.setup()
    api.listRegions.mockResolvedValue({ items: [{ id: 'r0', code: 'idc', name: '深圳总部', built_in: true, has_landing_target: true }] })
    renderCreate('/landing/new')
    await screen.findByRole('heading', { name: '新建归档任务' })
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'landing-root-guard')
    await fillRemotes(user, 'localbox', 's3box')
    await user.click(screen.getByRole('button', { name: '新建归档任务' }))
    const shown = await screen.findAllByText(/请在其下选择子目录，或改用清单（file_list \/ dir_list）$/)
    expect(shown.length).toBeGreaterThanOrEqual(1)
    expect(api.createTask).not.toHaveBeenCalled()
    // Now an S3 source with a bare bucket (whole bucket) is also refused.
    const srcSub = screen.getAllByPlaceholderText('输入文件或目录路径（留空为根目录），或点右侧“浏览”选择')[0]
    // Switch source remote to s3box in the same region picker.
    const sourceSelect = enabledRemoteSelects().find((s) => hasOption(s, 's3box'))!
    await user.selectOptions(sourceSelect, 's3box')
    fireEvent.change(srcSub, { target: { value: 'cfs-bucket' } })
    fireEvent.blur(srcSub)
    await waitFor(() => expect(srcSub).toHaveValue('cfs-bucket'))
    await user.click(screen.getByRole('button', { name: '新建归档任务' }))
    const bucketMsg = await screen.findAllByText(/整个存储桶 "cfs-bucket"/)
    expect(bucketMsg.length).toBeGreaterThan(0)
    expect(api.createTask).not.toHaveBeenCalled()
  })

  it('does not let a landing.create-only role submit an uploaded manifest that the server would reject', async () => {
    useAuthStore.setState({
      user: {
        username: 'alice',
        console_max_shards_per_worker: 2,
        capabilities: { 'landing.create': true, 'landing.update': false },
      },
      capabilities: { 'landing.create': true, 'landing.update': false },
      loading: false,
    })
    const user = userEvent.setup()
    renderCreate('/landing/new')
    await screen.findByRole('heading', { name: '新建归档任务' })
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'landing-no-update')
    await fillRemotesWithSource(user, 'localbox', 's3box')
    await user.click(screen.getByRole('button', { name: '指定清单' }))
    await user.click(screen.getByRole('button', { name: '文件路径' }))
    await user.click(screen.getByRole('button', { name: /上传文件/ }))
    const file = new File(['a.txt\n'], 'landing.lst', { type: 'text/plain' })
    fireEvent.change(screen.getByLabelText(/点击选择/), { target: { files: [file] } })
    await user.click(screen.getByRole('button', { name: '新建归档任务' }))
    expect((await screen.findAllByText(/没有上传清单文件的权限/)).length).toBeGreaterThan(0)
    expect(api.createTask).not.toHaveBeenCalled()
    // Pasting a manifest list needs only landing.create and still succeeds.
    await user.click(screen.getByRole('button', { name: /直接粘贴清单/ }))
    fireEvent.change(screen.getByPlaceholderText(/每行一个文件或目录路径/), { target: { value: 'data/a.bin' } })
    await confirmCreate(user, '新建归档任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(expect.objectContaining({
        name: 'landing-no-update', task_type: 'landing', filter_type: 'file_list', filter_paths: ['data/a.bin'],
      }))
    })
    expect(api.uploadPathsFile).not.toHaveBeenCalled()
  })

  it('submits the per-Worker shard limit for landing tasks and lets it be adjusted later', async () => {
    const user = userEvent.setup()
    renderCreate('/landing/new')
    await screen.findByRole('heading', { name: '新建归档任务' })
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'landing-shard-limit')
    await fillRemotesWithSource(user, 'localbox', 's3box', 'datasets/2026')
    const shardSelect = screen.getByRole('combobox', { name: /每工作节点分片上限/ })
    await user.selectOptions(shardSelect, '2')
    await confirmCreate(user, '新建归档任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(expect.objectContaining({
        name: 'landing-shard-limit', task_type: 'landing', max_shards_per_worker: 2,
      }))
    })
  })

  it('uses an explicit landing destination instead of the region default', async () => {
    const user = userEvent.setup()
    api.listRegions.mockResolvedValue({
      items: [{
        id: 'r0',
        code: 'idc',
        name: '深圳总部',
        built_in: true,
        has_landing_target: true,
        landing_target: { remote_id: 'archive', remote_name: 'archive-s3', bucket: 'archive-bucket' },
      }],
    })
    renderCreate('/landing/new')
    await screen.findByRole('heading', { name: '新建归档任务' })
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'landing-explicit')
    await fillRemotesWithSource(user, 'localbox', 's3box')
    expect(screen.queryByText(/目标端可留空/)).not.toBeInTheDocument()
    await confirmCreate(user, '新建归档任务')
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(expect.objectContaining({
        name: 'landing-explicit',
        task_type: 'landing',
        source_fs: 'localbox:/data/datasets/2026',
        destination_fs: 's3box:',
      }))
    })
  })

  it('allows landing source to be S3 and omits destination when the source region has a default target', async () => {
    const user = userEvent.setup()
    api.listRegions.mockResolvedValue({
      items: [{
        id: 'r0',
        code: 'idc',
        name: '深圳总部',
        built_in: true,
        has_landing_target: true,
        landing_target: { remote_id: 'archive', remote_name: 'archive-s3', bucket: 'archive-bucket' },
      }],
    })
    api.listRemotes.mockResolvedValue({
      items: [
        ...remotes.items,
        {
          id: 'archive',
          name: 'archive-s3',
          type: 's3',
          params: { dm_region: 'idc' },
          created_at: '2026-09-04T00:00:00Z',
          updated_at: '2026-09-04T00:00:00Z',
        },
      ],
      total: 4,
      page: 1,
      size: 100,
    })
    renderCreate('/landing/new')
    await screen.findByRole('heading', { name: '新建归档任务' })
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'landing-default')
    await user.selectOptions(picker('选择区域…')[0], 'idc')
    // The landing source picker accepts an S3 remote.
    const sourceSelect = enabledRemoteSelects().find((s) => s.value === '' && hasOption(s, 's3box'))!
    await user.selectOptions(sourceSelect, 's3box')
    const s3SourceSub = screen.getAllByPlaceholderText('输入文件或目录路径（留空为根目录），或点右侧“浏览”选择')[0]
    fireEvent.change(s3SourceSub, { target: { value: 'datasets/2026' } })
    fireEvent.blur(s3SourceSub)
    expect(await screen.findByText(/目标端可留空/)).toBeInTheDocument()
    // The default archive remote/bucket is not shown up front, even when the
    // server included the admin-only details for this user.
    expect(screen.queryByText(/archive-s3:archive-bucket/)).not.toBeInTheDocument()
    await confirmCreate(user, '新建归档任务')
    expect(screen.queryByText(/archive-s3:archive-bucket/)).not.toBeInTheDocument()
    await waitFor(() => {
      expect(api.createTask).toHaveBeenCalledWith(expect.objectContaining({
        name: 'landing-default',
        task_type: 'landing',
        source_fs: 's3box:datasets/2026',
        destination_fs: '',
      }))
    })
  })
  // 源端选「远端根目录 + 筛选 all」等于把整个集群拷走，必须在提交前拦住。
  // localbox 的挂载点是 /data，因此 /data 与空路径都算根，/data/sub 不算。
  it('blocks creating a sync task from the remote root with filter all', async () => {
    const user = userEvent.setup()
    renderCreate()
    await screen.findByRole('heading', { name: '新建同步任务' })
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'root-guard')
    await fillRemotes(user, 'localbox', 's3box')

    // 默认路径即远端根（localbox:/data），筛选保持 all。
    await user.click(screen.getByRole('button', { name: '新建同步任务' }))
    // 前缀可能带挂载点或桶名，只断言稳定后缀。
    // The message appears twice on purpose: inline next to the field, and in the
    // bottom-right toast. The toast exists because the create page is long enough
    // that the offending section is often off-screen.
    const shown = await screen.findAllByText(/请在其下选择子目录，或改用清单（file_list \/ dir_list）$/)
    expect(shown.length).toBeGreaterThanOrEqual(2)
    // It must also say why, not just what to do.
    expect(shown[0]).toHaveTextContent('这会把整个集群复制到目标端')
    expect(api.createTask).not.toHaveBeenCalled()
  })

  // 手填 S3 桶名（等于 params.root）也要在前端拦住，否则用户提交后才收到 400。
  // 输入框在 blur 时才把值提交给父级，所以每次都先失焦再点提交。
  it('blocks a sync task whose source is the s3 bucket root', async () => {
    const user = userEvent.setup()
    renderCreate()
    await screen.findByRole('heading', { name: '新建同步任务' })
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'bucket-root')
    await fillRemotes(user, 'bucketbox', 'localbox')
    const sourceSub = screen.getAllByPlaceholderText('输入子目录（可留空），或点右侧“浏览”选择')[0]

    for (const spelling of ['cfs-volume-a', 'cfs-volume-a/', 'cfs-volume-a/.']) {
      fireEvent.change(sourceSub, { target: { value: spelling } })
      fireEvent.blur(sourceSub)
      await waitFor(() => expect(sourceSub).toHaveValue(spelling))
      await user.click(screen.getByRole('button', { name: '新建同步任务' }))
      expect((await screen.findAllByText(/请在其下选择子目录/)).length).toBeGreaterThan(0)
      expect(api.createTask).not.toHaveBeenCalled()
    }
  })

  // s3box has no params.root, yet "s3box:bucket" still copies a whole bucket: on
  // object storage the bucket is the first path segment, not a config value.
  // This slipped past the guard once and copied an entire bucket, so it is pinned
  // here with the exact wording the backend produces.
  it('blocks a sync task whose source is a bare bucket without a configured root', async () => {
    const user = userEvent.setup()
    renderCreate()
    await screen.findByRole('heading', { name: '新建同步任务' })
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'bare-bucket')
    await fillRemotes(user, 's3box', 'localbox')
    const sourceSub = screen.getAllByPlaceholderText('输入文件或目录路径（留空为根目录），或点右侧“浏览”选择')[0]

    for (const spelling of ['pkg-bucket', 'pkg-bucket/', 'pkg-bucket/.']) {
      fireEvent.change(sourceSub, { target: { value: spelling } })
      fireEvent.blur(sourceSub)
      await waitFor(() => expect(sourceSub).toHaveValue(spelling))
      await user.click(screen.getByRole('button', { name: '新建同步任务' }))
      const shown = await screen.findAllByText(/整个存储桶 "pkg-bucket"/)
      expect(shown.length).toBeGreaterThan(0)
      expect(api.createTask).not.toHaveBeenCalled()
    }

    // A prefix inside the bucket is a real dataset and must go through.
    fireEvent.change(sourceSub, { target: { value: 'pkg-bucket/dataset' } })
    fireEvent.blur(sourceSub)
    await waitFor(() => expect(sourceSub).toHaveValue('pkg-bucket/dataset'))
    await user.click(screen.getByRole('button', { name: '新建同步任务' }))
    expect(await screen.findByText('确认任务配置')).toBeInTheDocument()
  })

  // With no root and no path at all, an object-storage remote addresses its whole
  // service: the listing covers every bucket it can see, which is larger than any
  // single bucket and exactly the "copied the whole cluster" mistake.
  it('blocks a sync task from an s3 remote with no bucket selected', async () => {
    const user = userEvent.setup()
    renderCreate()
    await screen.findByRole('heading', { name: '新建同步任务' })
    await user.type(screen.getByPlaceholderText('为该任务取一个名字'), 'all-buckets')
    await fillRemotes(user, 's3box', 'localbox')

    await user.click(screen.getByRole('button', { name: '新建同步任务' }))
    const shown = await screen.findAllByText(/能看到的全部存储桶/)
    expect(shown.length).toBeGreaterThan(0)
    expect(api.createTask).not.toHaveBeenCalled()
  })

  it('lets a non-admin copy a task whose shard limit is above their ceiling', async () => {
    api.getTask.mockResolvedValue({
      id: 't1', name: 'over-ceiling', task_type: 'sync',
      source_fs: 's3box:datasets/2026', destination_fs: 's3box:datasets/2027',
      max_shards_per_worker: 3, transfers: 4,
      status: 'completed', created_at: '2026-09-04T00:00:00Z', updated_at: '2026-09-04T00:00:00Z',
    })
    const user = userEvent.setup()
    renderCreate('/sync/new?copy=t1')
    await screen.findByDisplayValue('over-ceiling 副本')

    const select = screen.getByRole('combobox', { name: /每工作节点分片上限/ }) as HTMLSelectElement
    // The copied value is visible instead of the browser falling back to show
    // the first option ("1") while the state still holds 3.
    expect(select.value).toBe('3')
    expect(within(select).getByRole('option', { name: '3（当前）' })).toBeDisabled()
    expect(within(select).getByRole('option', { name: '1' })).toBeEnabled()
    expect(within(select).getByRole('option', { name: '2' })).toBeEnabled()

    // Submitting the over-ceiling value is blocked client-side with an
    // actionable message rather than waiting for the server's 400.
    await user.click(screen.getByRole('button', { name: '新建同步任务' }))
    expect((await screen.findAllByText(/超过当前账号上限 2/)).length).toBeGreaterThan(0)
    expect(api.createTask).not.toHaveBeenCalled()

    // Both values the account may use are selectable now; the second change
    // also proves the first pick actually updated the state.
    await user.selectOptions(select, '2')
    expect(select.value).toBe('2')
    await user.selectOptions(select, '1')
    expect(select.value).toBe('1')
    await confirmCreate(user, '新建同步任务')
    await waitFor(() => expect(api.createTask).toHaveBeenCalledWith(expect.objectContaining({
      name: 'over-ceiling 副本', task_type: 'sync', max_shards_per_worker: 1,
    })))
  })

  it('copies an uncapped source task as the default shard limit instead of a blank select', async () => {
    api.getTask.mockResolvedValue({
      id: 't1', name: 'uncapped', task_type: 'sync',
      source_fs: 's3box:datasets/2026', destination_fs: 's3box:datasets/2027',
      max_shards_per_worker: 0, transfers: 4,
      status: 'completed', created_at: '2026-09-04T00:00:00Z', updated_at: '2026-09-04T00:00:00Z',
    })
    const user = userEvent.setup()
    renderCreate('/sync/new?copy=t1')
    await screen.findByDisplayValue('uncapped 副本')

    const select = screen.getByRole('combobox', { name: /每工作节点分片上限/ }) as HTMLSelectElement
    expect(select.value).toBe('1')
    await confirmCreate(user, '新建同步任务')
    await waitFor(() => expect(api.createTask).toHaveBeenCalledWith(expect.objectContaining({
      name: 'uncapped 副本', task_type: 'sync', max_shards_per_worker: 1,
    })))
  })
})
