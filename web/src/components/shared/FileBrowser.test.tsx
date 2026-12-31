import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { FileBrowser } from './FileBrowser'

const api = vi.hoisted(() => ({ listFiles: vi.fn() }))
vi.mock('@/api/fs', () => ({ listFiles: api.listFiles }))

const fs = 's3box:'
const region = 'idc'

function renderBrowser(initialPath = '') {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(
    <QueryClientProvider client={queryClient}>
      <FileBrowser open onClose={vi.fn()} title="浏览源端" fs={fs} region={region} initialPath={initialPath} onSelect={vi.fn()} />
    </QueryClientProvider>,
  )
}

function renderPicker(kind: 'directory' | 'file' | 'both') {
  const onSelect = vi.fn()
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(
    <QueryClientProvider client={queryClient}>
      <FileBrowser open onClose={vi.fn()} title="浏览源端" fs={fs} region={region} kind={kind} onSelect={onSelect} />
    </QueryClientProvider>,
  )
  return onSelect
}

beforeEach(() => {
  vi.clearAllMocks()
  api.listFiles.mockImplementation(async (_fs: string, remote: string) => {
    if (remote === 'd1') return { dirs: ['inner'], files: [], truncated: false }
    return { dirs: ['d1', 'd2'], files: ['f1.txt'], truncated: false }
  })
})

describe('FileBrowser search state', () => {
  it('clears the search text when navigating into a directory', async () => {
    const user = userEvent.setup()
    renderBrowser()
    const input = screen.getByPlaceholderText('搜索当前目录…')
    await user.type(input, 'd')
    expect(input).toHaveValue('d')

    await user.click(await screen.findByRole('button', { name: 'd1' }))
    expect(input).toHaveValue('')
    await waitFor(() => expect(api.listFiles).toHaveBeenLastCalledWith(fs, 'd1', region, ''))
    expect(await screen.findByText('inner')).toBeInTheDocument()
  })

  it('clears the search text when going up one level', async () => {
    const user = userEvent.setup()
    renderBrowser('d1')
    const input = screen.getByPlaceholderText('搜索当前目录…')
    expect(await screen.findByText('inner')).toBeInTheDocument()
    await user.type(input, 'in')

    await user.click(screen.getByRole('button', { name: '上一级' }))
    expect(input).toHaveValue('')
    await waitFor(() => expect(api.listFiles).toHaveBeenLastCalledWith(fs, '', region, ''))
  })

  it('clears the search text when jumping via a breadcrumb', async () => {
    const user = userEvent.setup()
    renderBrowser('d1')
    const input = screen.getByPlaceholderText('搜索当前目录…')
    expect(await screen.findByText('inner')).toBeInTheDocument()
    await user.type(input, 'in')

    await user.click(screen.getByRole('button', { name: 'd1' }))
    expect(input).toHaveValue('')
    await waitFor(() => expect(api.listFiles).toHaveBeenLastCalledWith(fs, 'd1', region, ''))
  })

  it('clears the search text when jumping to the root directory', async () => {
    const user = userEvent.setup()
    renderBrowser('d1')
    const input = screen.getByPlaceholderText('搜索当前目录…')
    expect(await screen.findByText('inner')).toBeInTheDocument()
    await user.type(input, 'in')

    await user.click(screen.getByRole('button', { name: '根目录' }))
    expect(input).toHaveValue('')
    await waitFor(() => expect(api.listFiles).toHaveBeenLastCalledWith(fs, '', region, ''))
  })
})

describe('FileBrowser breadcrumb layout', () => {
  it('keeps separators flush with the segments they join', () => {
    renderBrowser('d1')
    // The breadcrumb container must not space segments apart: a row-level gap
    // left blank space before each "/" and read like a stray space in the path.
    const root = screen.getByRole('button', { name: '根目录' })
    const container = root.parentElement!
    expect(container.className).not.toMatch(/(^|\s)gap-/)

    const segments = Array.from(container.children) as HTMLElement[]
    expect(segments).toHaveLength(2)
    for (const segment of segments.slice(1)) {
      const [separator, label] = Array.from(segment.children) as HTMLElement[]
      expect(separator.textContent).toBe('/')
      // Separator carries the breathing room itself, 1px on each side, so the
      // path reads as one continuous string instead of spaced-out tokens.
      expect(separator.className).toContain('px-px')
      expect(label.textContent).toBe('d1')
    }
  })
})

describe('FileBrowser selection kind', () => {
  it('offers only the current directory when kind is directory', async () => {
    renderPicker('directory')
    // Directories and files both render, but only directories carry 选择.
    await screen.findByText('f1.txt')
    expect(screen.getAllByRole('button', { name: '选择' })).toHaveLength(2)
    expect(screen.getByRole('button', { name: '选择当前目录' })).toBeInTheDocument()
  })

  it('offers only files when kind is file', async () => {
    renderPicker('file')
    await screen.findByText('f1.txt')
    const choose = screen.getAllByRole('button', { name: '选择' })
    expect(choose).toHaveLength(1)
    // A file-kind picker has nothing to select at directory level.
    expect(screen.queryByRole('button', { name: '选择当前目录' })).not.toBeInTheDocument()
  })

  it('offers both files and directories when kind is both', async () => {
    const onSelect = renderPicker('both')
    await screen.findByText('f1.txt')
    // 2 directories + 1 file are all selectable.
    const choose = screen.getAllByRole('button', { name: '选择' })
    expect(choose).toHaveLength(3)
    expect(screen.getByRole('button', { name: '选择当前目录' })).toBeInTheDocument()

    const user = userEvent.setup()
    await user.click(choose[2])
    expect(onSelect).toHaveBeenCalledWith('f1.txt', false)
  })

  it('picks a directory in both mode with isDirectory=true', async () => {
    const onSelect = renderPicker('both')
    await screen.findByText('d1')
    const user = userEvent.setup()
    await user.click(screen.getAllByRole('button', { name: '选择' })[0])
    expect(onSelect).toHaveBeenCalledWith('d1', true)
  })
})
