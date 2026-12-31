import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'
import { act, fireEvent, render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { RemotePathPicker } from './RemotePathPicker'
import { ApiError } from '@/api/client'
import type { PathCheckResult } from '@/api/fs'

const api = vi.hoisted(() => ({ listFiles: vi.fn(), checkPath: vi.fn() }))
vi.mock('@/api/fs', () => ({ listFiles: api.listFiles, checkPath: api.checkPath }))

const region = { id: 'r0', code: 'idc', name: '深圳总部', built_in: true }
const remote = { id: 'rem1', name: 's3box', type: 's3', params: { dm_region: 'idc' }, created_at: '2026-09-04T00:00:00Z', updated_at: '2026-09-04T00:00:00Z' }

function renderPicker(onChange = vi.fn()) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(
    <QueryClientProvider client={queryClient}>
      <RemotePathPicker label="源端" value="" onChange={onChange} remotes={[remote]} regions={[region]} required />
    </QueryClientProvider>,
  )
  return onChange
}

beforeEach(() => {
  vi.clearAllMocks()
  api.listFiles.mockResolvedValue({ dirs: ['d1', 'd2'], files: ['f1.txt'], truncated: false })
  api.checkPath.mockResolvedValue({ exists: true, type: 'file' })
})

describe('RemotePathPicker', () => {
  it.each(['sftp', 'local'])('preserves absolute %s manifest paths', async (type) => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    render(<QueryClientProvider client={queryClient}>
      <RemotePathPicker label="清单" value="" onChange={onChange} remotes={[{ ...remote, type, name: 'files' }]} regions={[region]} browserKind="file" />
    </QueryClientProvider>)
    const combos = screen.getAllByRole('combobox')
    await user.selectOptions(combos[0], region.code)
    await user.selectOptions(combos[1], 'files')
    await user.type(screen.getByRole('textbox'), '/mnt/storage/list.txt')
    expect(onChange).toHaveBeenLastCalledWith('files:/mnt/storage/list.txt')
  })
  it('renders a separate browse button next to the path input', () => {
    renderPicker()
    expect(screen.queryByRole('button', { name: /浏览并选择/ })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: '浏览' })).toBeInTheDocument()
  })

  it('opens the directory browser when 浏览 is clicked', async () => {
    const user = userEvent.setup()
    renderPicker()
    const combos = screen.getAllByRole('combobox')
    await user.selectOptions(combos[0], 'idc')
    await user.selectOptions(combos[1], 's3box')
    await user.click(screen.getByRole('button', { name: '浏览' }))
    expect(await screen.findByText('浏览源端')).toBeInTheDocument()
    expect(api.listFiles).toHaveBeenCalledWith('s3box:', '', 'idc', '')
  })

  it('opens directly at the selected mount without first listing the remote root', async () => {
    const user = userEvent.setup()
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const mountedRemote = { ...remote, mount_points: ['/sharedfs'] }
    render(
      <QueryClientProvider client={queryClient}>
        <RemotePathPicker label="源端" value="" onChange={vi.fn()} remotes={[mountedRemote]} regions={[region]} required />
      </QueryClientProvider>,
    )
    const combos = screen.getAllByRole('combobox')
    await user.selectOptions(combos[0], 'idc')
    await user.selectOptions(combos[1], 's3box')
    await user.click(screen.getByRole('button', { name: '浏览' }))

    await screen.findByText('浏览源端')
    await waitFor(() => expect(api.listFiles).toHaveBeenCalledWith(
      's3box:', '/sharedfs', 'idc', '',
    ))
    expect(api.listFiles).toHaveBeenCalledTimes(1)
    expect(api.listFiles).not.toHaveBeenCalledWith('s3box:', '', 'idc', '')
  })

  it('starts the browser at the parent when the current path is a file', async () => {
    const user = userEvent.setup()
    api.checkPath.mockResolvedValue({ exists: true, type: 'file' })
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    render(
      <QueryClientProvider client={queryClient}>
        <RemotePathPicker label="源端" value="s3box:data/users/a.pkl" onChange={vi.fn()} remotes={[remote]} regions={[region]} required />
      </QueryClientProvider>,
    )
    // 探测在失焦时触发；先确认它把当前值判定为文件，再点浏览。
    await user.click(screen.getByDisplayValue('data/users/a.pkl'))
    await user.tab()
    expect(await screen.findByText('📄 文件')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: '浏览' }))
    expect(await screen.findByText('浏览源端')).toBeInTheDocument()
    // A file path must not be opened as a directory: start at its parent.
    await waitFor(() => expect(api.listFiles).toHaveBeenCalledWith('s3box:', 'data/users', 'idc', ''))
  })

  it('types a path directly without opening the browser', async () => {
    const user = userEvent.setup()
    const onChange = renderPicker()
    const combos = screen.getAllByRole('combobox')
    await user.selectOptions(combos[0], 'idc')
    await user.selectOptions(combos[1], 's3box')
    const input = screen.getByPlaceholderText('输入子目录（可留空），或点右侧“浏览”选择')
    await user.type(input, 'data/users')
    expect(onChange).toHaveBeenLastCalledWith('s3box:data/users')
    expect(screen.queryByText('浏览源端')).not.toBeInTheDocument()
  })


  it.each(['sftp', 'local'])('checks an absolute %s path as one combined fs string, not split into remote-name + path', async (type) => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    render(
      <QueryClientProvider client={queryClient}>
        <RemotePathPicker label="源端" value="" onChange={onChange} remotes={[{ ...remote, type, name: 'test-vepfs' }]} regions={[region]} required />
      </QueryClientProvider>,
    )
    const combos = screen.getAllByRole('combobox')
    await user.selectOptions(combos[0], region.code)
    await user.selectOptions(combos[1], 'test-vepfs')
    const input = screen.getByPlaceholderText('输入子目录（可留空），或点右侧“浏览”选择')
    await user.type(input, '/tmp/1.txt')
    await user.tab()
    // A mount-point-less remote with no configured root has no base path for
    // the server to join an absolute sub-path under. Splitting into
    // fs="test-vepfs:" + remote="/tmp/1.txt" collapses fs to just "/" and
    // rclone double-roots the join, reporting "directory not found" for a
    // path that actually exists. The whole path must travel as one fs string
    // with an empty remote param instead.
    await waitFor(() => expect(api.checkPath).toHaveBeenCalledWith('test-vepfs:/tmp/1.txt', '', region.code, expect.any(AbortSignal)))
  })

  it('reports a failed probe as unknown instead of "path does not exist"', async () => {
    const user = userEvent.setup()
    api.checkPath.mockRejectedValueOnce(new Error('path probe timed out'))
    renderPicker()
    const combos = screen.getAllByRole('combobox')
    await user.selectOptions(combos[0], 'idc')
    await user.selectOptions(combos[1], 's3box')
    await user.type(screen.getByPlaceholderText('输入子目录（可留空），或点右侧“浏览”选择'), 'data/users')
    await user.tab()
    expect(await screen.findByText('⚠ 无法确认')).toBeInTheDocument()
    expect(screen.queryByText('⚠ 路径不存在')).not.toBeInTheDocument()
  })

  it('shows a 4xx probe rejection verbatim instead of 无法确认', async () => {
    const user = userEvent.setup()
    api.checkPath.mockRejectedValueOnce(new ApiError('路径不在远端挂载点内', 400))
    renderPicker()
    const combos = screen.getAllByRole('combobox')
    await user.selectOptions(combos[0], 'idc')
    await user.selectOptions(combos[1], 's3box')
    await user.type(screen.getByPlaceholderText('输入子目录（可留空），或点右侧“浏览”选择'), '../etc')
    await user.tab()
    expect(await screen.findByText(/路径不在远端挂载点内/)).toBeInTheDocument()
    expect(screen.queryByText('⚠ 无法确认')).not.toBeInTheDocument()
  })

  it('shows a 503 probe rejection verbatim so an outdated Agent is actionable', async () => {
    const user = userEvent.setup()
    api.checkPath.mockRejectedValueOnce(new ApiError(
      'Agent does not support fs/stat path probes; upgrade the Agent on this Worker',
      503,
    ))
    renderPicker()
    const combos = screen.getAllByRole('combobox')
    await user.selectOptions(combos[0], 'idc')
    await user.selectOptions(combos[1], 's3box')
    await user.type(screen.getByPlaceholderText('输入子目录（可留空），或点右侧“浏览”选择'), 'data/users')
    await user.tab()
    expect(await screen.findByText(/upgrade the Agent on this Worker/)).toBeInTheDocument()
    expect(screen.queryByText('⚠ 无法确认')).not.toBeInTheDocument()
  })

  it('auto-selects the only mount point after selecting its remote', async () => {
    const user = userEvent.setup()
    const mountRemote = {
      ...remote,
      type: 'local',
      name: 'locbox',
      mount_points: ['/data/storage'],
    }
    const onChange = vi.fn()
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    render(
      <QueryClientProvider client={queryClient}>
        <RemotePathPicker label="源端" value="" onChange={onChange} remotes={[mountRemote]} regions={[region]} required />
      </QueryClientProvider>,
    )
    const combos = screen.getAllByRole('combobox')
    await user.selectOptions(combos[0], 'idc')
    await user.selectOptions(combos[1], 'locbox')
    const browse = screen.getByRole('button', { name: '浏览' })
    expect((browse as HTMLButtonElement).disabled).toBe(false)
    expect(onChange).toHaveBeenLastCalledWith('locbox:/data/storage')
  })

  it('enables browse after a mount point is selected', async () => {
    const user = userEvent.setup()
    const mountRemote = {
      ...remote,
      type: 'local',
      name: 'locbox',
      mount_points: ['/data/storage', '/data/other'],
    }
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    render(
      <QueryClientProvider client={queryClient}>
        <RemotePathPicker label="源端" value="" onChange={() => {}} remotes={[mountRemote]} regions={[region]} required />
      </QueryClientProvider>,
    )
    const combos = screen.getAllByRole('combobox')
    await user.selectOptions(combos[0], 'idc')
    await user.selectOptions(combos[1], 'locbox')
    await user.selectOptions(screen.getAllByRole('combobox')[2], '/data/storage')
    const browse = screen.getByRole('button', { name: '浏览' })
    expect((browse as HTMLButtonElement).disabled).toBe(false)
  })

  it('applies the browsed directory into the fs value', async () => {
    const user = userEvent.setup()
    const onChange = renderPicker()
    const combos = screen.getAllByRole('combobox')
    await user.selectOptions(combos[0], 'idc')
    await user.selectOptions(combos[1], 's3box')
    await user.click(screen.getByRole('button', { name: '浏览' }))
    const choose = (await screen.findAllByRole('button', { name: '选择' }))[0]
    await user.click(choose)
    // On bucket-backed remotes an object and a directory prefix can share a
    // name; the trailing slash is what keeps the directory choice a directory
    // when rclone (stat, task root) resolves it later.
    await waitFor(() => expect(onChange).toHaveBeenCalledWith('s3box:d1/'))
    expect(screen.queryByText('浏览源端')).not.toBeInTheDocument()
  })

  it('keeps the S3 directory trailing slash under a mount point', async () => {
    const user = userEvent.setup()
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const onChange = vi.fn()
    const mountedS3 = { ...remote, mount_points: ['/mnt/datasets'] }
    render(
      <QueryClientProvider client={queryClient}>
        <RemotePathPicker label="源端" value="" onChange={onChange} remotes={[mountedS3]} regions={[region]} required />
      </QueryClientProvider>,
    )
    const combos = screen.getAllByRole('combobox')
    await user.selectOptions(combos[0], 'idc')
    await user.selectOptions(combos[1], 's3box')
    await user.click(screen.getByRole('button', { name: '浏览' }))
    const choose = (await screen.findAllByRole('button', { name: '选择' }))[0]
    await user.click(choose)
    await waitFor(() => expect(onChange).toHaveBeenCalledWith('s3box:/mnt/datasets/d1/'))
  })

  it('does not add a trailing slash to a browsed file', async () => {
    const user = userEvent.setup()
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const onChange = vi.fn()
    render(
      <QueryClientProvider client={queryClient}>
        <RemotePathPicker label="源端" value="" onChange={onChange} remotes={[remote]} regions={[region]} required browserKind="both" />
      </QueryClientProvider>,
    )
    const combos = screen.getAllByRole('combobox')
    await user.selectOptions(combos[0], 'idc')
    await user.selectOptions(combos[1], 's3box')
    await user.click(screen.getByRole('button', { name: '浏览' }))
    const choose = (await screen.findAllByRole('button', { name: '选择' }))[2]
    await user.click(choose)
    await waitFor(() => expect(onChange).toHaveBeenCalledWith('s3box:f1.txt'))
  })

  it.each(['local', 'sftp'])('does not add a trailing slash to a %s directory choice', async (type) => {
    const user = userEvent.setup()
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const onChange = vi.fn()
    render(
      <QueryClientProvider client={queryClient}>
        <RemotePathPicker label="源端" value="" onChange={onChange} remotes={[{ ...remote, type, name: 'locbox' }]} regions={[region]} required />
      </QueryClientProvider>,
    )
    const combos = screen.getAllByRole('combobox')
    await user.selectOptions(combos[0], 'idc')
    await user.selectOptions(combos[1], 'locbox')
    await user.click(screen.getByRole('button', { name: '浏览' }))
    const choose = (await screen.findAllByRole('button', { name: '选择' }))[0]
    await user.click(choose)
    await waitFor(() => expect(onChange).toHaveBeenCalledWith('locbox:d1'))
  })
})

describe('RemotePathPicker probe scheduling', () => {
  beforeEach(() => {
    vi.useFakeTimers()
  })
  afterEach(() => {
    vi.useRealTimers()
  })

  function setupProbePicker() {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    render(
      <QueryClientProvider client={queryClient}>
        <RemotePathPicker label="源端" value="" onChange={vi.fn()} remotes={[remote]} regions={[region]} required />
      </QueryClientProvider>,
    )
    const combos = screen.getAllByRole('combobox')
    fireEvent.change(combos[0], { target: { value: region.code } })
    fireEvent.change(combos[1], { target: { value: remote.name } })
    return screen.getByPlaceholderText('输入子目录（可留空），或点右侧“浏览”选择')
  }

  async function flushProbeDebounce() {
    await act(async () => {
      await vi.advanceTimersByTimeAsync(250)
    })
  }

  it('debounces rapid blurs to the last path', async () => {
    api.checkPath.mockResolvedValue({ exists: true, type: 'file' } satisfies PathCheckResult)
    const input = setupProbePicker()
    fireEvent.change(input, { target: { value: 'data/a' } })
    fireEvent.blur(input)
    fireEvent.change(input, { target: { value: 'data/b' } })
    fireEvent.blur(input)
    await flushProbeDebounce()
    expect(api.checkPath).toHaveBeenCalledTimes(1)
    expect(api.checkPath).toHaveBeenCalledWith('s3box:data/b', '', region.code, expect.any(AbortSignal))
  })

  it('reuses an in-flight probe for the same path instead of issuing a second', async () => {
    let resolveProbe: ((result: PathCheckResult) => void) | undefined
    api.checkPath.mockImplementation(() => new Promise<PathCheckResult>((resolve) => {
      resolveProbe = resolve
    }))
    const input = setupProbePicker()
    fireEvent.change(input, { target: { value: 'data/a' } })
    fireEvent.blur(input)
    await flushProbeDebounce()
    expect(api.checkPath).toHaveBeenCalledTimes(1)
    // The first probe is still pending; a repeated blur must join it.
    fireEvent.blur(input)
    await flushProbeDebounce()
    expect(api.checkPath).toHaveBeenCalledTimes(1)
    resolveProbe?.({ exists: true, type: 'file' })
    await act(async () => {
      await Promise.resolve()
    })
  })

  it('aborts the previous probe when the path changes', async () => {
    const signals: AbortSignal[] = []
    api.checkPath.mockImplementation((_fs, _remote, _region, signal?: AbortSignal) =>
      new Promise<PathCheckResult>((resolve, reject) => {
        signals.push(signal as AbortSignal)
        signal?.addEventListener('abort', () => reject(new DOMException('Aborted', 'AbortError')))
        if (signals.length === 2) resolve({ exists: true, type: 'file' })
      }))
    const input = setupProbePicker()
    fireEvent.change(input, { target: { value: 'data/a' } })
    fireEvent.blur(input)
    await flushProbeDebounce()
    expect(api.checkPath).toHaveBeenCalledTimes(1)
    fireEvent.change(input, { target: { value: 'data/b' } })
    fireEvent.blur(input)
    await flushProbeDebounce()
    expect(api.checkPath).toHaveBeenCalledTimes(2)
    expect(signals[0].aborted).toBe(true)
    expect(signals[1].aborted).toBe(false)
    await act(async () => {
      await Promise.resolve()
    })
    // A canceled probe must not render as "无法确认".
    expect(screen.queryByText('⚠ 无法确认')).not.toBeInTheDocument()
  })

  it('aborts the in-flight probe on unmount', async () => {
    const signals: AbortSignal[] = []
    api.checkPath.mockImplementation((_fs, _remote, _region, signal?: AbortSignal) =>
      new Promise<PathCheckResult>(() => {
        signals.push(signal as AbortSignal)
      }))
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const view = render(
      <QueryClientProvider client={queryClient}>
        <RemotePathPicker label="源端" value="" onChange={vi.fn()} remotes={[remote]} regions={[region]} required />
      </QueryClientProvider>,
    )
    const combos = screen.getAllByRole('combobox')
    fireEvent.change(combos[0], { target: { value: region.code } })
    fireEvent.change(combos[1], { target: { value: remote.name } })
    const input = screen.getByPlaceholderText('输入子目录（可留空），或点右侧“浏览”选择')
    fireEvent.change(input, { target: { value: 'data/a' } })
    fireEvent.blur(input)
    await flushProbeDebounce()
    expect(signals).toHaveLength(1)
    view.unmount()
    expect(signals[0].aborted).toBe(true)
  })
})

describe('RemotePathPicker path alias', () => {
  const aliasRemote = {
    ...remote,
    name: 'cos',
    type: 's3',
    params: { ...remote.params, dm_path_display: '/sharedfs/', dm_path_actual: 'cfs-volume-a/' },
  }

  function renderAliasPicker(onChange = vi.fn(), remotesBase = [aliasRemote]) {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    render(
      <QueryClientProvider client={queryClient}>
        <RemotePathPicker label="源端" value="" onChange={onChange} remotes={remotesBase} regions={[region]} required />
      </QueryClientProvider>,
    )
  }

  it('preserves the alias-form absolute path for an aliased remote', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    renderAliasPicker(onChange)
    const combos = screen.getAllByRole('combobox')
    await user.selectOptions(combos[0], 'idc')
    await user.selectOptions(combos[1], 'cos')
    const input = screen.getByPlaceholderText('输入子目录（可留空），或点右侧“浏览”选择')
    await user.type(input, '/sharedfs/a/b')
    expect(onChange).toHaveBeenLastCalledWith('cos:/sharedfs/a/b')
  })

  it('opens the browser at the alias root for an aliased remote without mounts', async () => {
    const user = userEvent.setup()
    renderAliasPicker()
    const combos = screen.getAllByRole('combobox')
    await user.selectOptions(combos[0], 'idc')
    await user.selectOptions(combos[1], 'cos')
    await user.click(screen.getByRole('button', { name: '浏览' }))
    expect(await screen.findByText('浏览源端')).toBeInTheDocument()
    // 浏览器对 alias 远端以 alias 根为初始路径（真实前缀经过出口还原/替换变换）。
    expect(api.listFiles).toHaveBeenCalledWith('cos:', '/sharedfs/', 'idc', '')
  })

  it('opens the parent alias root when a file under an aliased bucket is known to be a file', async () => {
    const user = userEvent.setup()
    api.checkPath.mockResolvedValue({ exists: true, type: 'file' })
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    render(
      <QueryClientProvider client={queryClient}>
        <RemotePathPicker label="源端" value="cos:/sharedfs/usertmp" onChange={vi.fn()} remotes={[aliasRemote]} regions={[region]} required />
      </QueryClientProvider>,
    )
    const input = screen.getByDisplayValue('/sharedfs/usertmp')
    await user.click(input)
    await user.tab()
    expect(await screen.findByText('📄 文件')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: '浏览' }))
    expect(await screen.findByText('浏览源端')).toBeInTheDocument()
    await waitFor(() => expect(api.listFiles).toHaveBeenCalledWith('cos:', '/sharedfs', 'idc', ''))
  })
})
