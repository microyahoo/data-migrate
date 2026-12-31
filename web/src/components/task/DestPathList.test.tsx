import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, fireEvent, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { DestPathList } from './DestPathList'
import { ToastViewport } from '@/components/shared/Toast'
import type { FilterPathsResponse } from '@/api/types'

const listTaskFilterPaths = vi.hoisted(() => vi.fn())

vi.mock('@/api/tasks', () => ({
  listTaskFilterPaths: (...args: unknown[]) => listTaskFilterPaths(...args),
}))

function renderList(ui: React.ReactElement) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(
    <QueryClientProvider client={queryClient}>
      {ui}
      <ToastViewport />
    </QueryClientProvider>,
  )
}

describe('DestPathList', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    Object.defineProperty(navigator, 'clipboard', {
      value: { writeText: vi.fn().mockResolvedValue(undefined) },
      configurable: true,
    })
  })

  it('renders a single row for a single-file source and copies it on click', async () => {
    renderList(<DestPathList taskId="t1" destinationFs="store:test/usertmp/test/" singleSourceFs="tesrtadadada-copy:/tmp/1.sh" />)
    const row = screen.getByText('test/usertmp/test/1.sh')
    expect(row).toBeInTheDocument()
    expect(screen.getByText('源端为单个文件 · 点击下方路径复制')).toBeInTheDocument()
    expect(listTaskFilterPaths).not.toHaveBeenCalled()

    fireEvent.click(row)
    await waitFor(() => expect(navigator.clipboard.writeText).toHaveBeenCalledWith('test/usertmp/test/1.sh'))
    expect(await screen.findByText('已复制：test/usertmp/test/1.sh')).toBeInTheDocument()
  })

  it('copies the single path via the copy-all button', async () => {
    renderList(<DestPathList taskId="t1" destinationFs="store:test/usertmp/test/" singleSourceFs="tesrtadadada-copy:/tmp/1.sh" />)
    fireEvent.click(screen.getByRole('button', { name: '复制全部' }))
    await waitFor(() => expect(navigator.clipboard.writeText).toHaveBeenCalledWith('test/usertmp/test/1.sh'))
    expect(await screen.findByText('已复制全部 1 个目标端路径')).toBeInTheDocument()
  })

  it('lists one destination path per filter-path file with page fetch and row copy', async () => {
    const response: FilterPathsResponse = { items: ['1', 'sub/2.sh'], total: 2, page: 1, size: 100 }
    listTaskFilterPaths.mockResolvedValue(response)
    renderList(<DestPathList taskId="t2" destinationFs="test-vepfs:/tmp/11/" total={2} />)

    expect(await screen.findByText('/tmp/11/1')).toBeInTheDocument()
    expect(screen.getByText('/tmp/11/sub/2.sh')).toBeInTheDocument()
    expect(screen.getByText('共 2 个文件 · 点击路径或复制图标复制单条')).toBeInTheDocument()
    expect(listTaskFilterPaths).toHaveBeenCalledWith('t2', 1, 100, undefined)

    fireEvent.click(screen.getByText('/tmp/11/1'))
    await waitFor(() => expect(navigator.clipboard.writeText).toHaveBeenCalledWith('/tmp/11/1'))
  })

  it('fetches every filter path for copy-all and copies them newline-separated', async () => {
    listTaskFilterPaths
      .mockResolvedValueOnce({ items: ['1'], total: 3, page: 1, size: 100 } satisfies FilterPathsResponse)
      .mockResolvedValueOnce({ items: ['1', '2', '3'], total: 3, page: 1, size: 3 } satisfies FilterPathsResponse)
    renderList(<DestPathList taskId="t2" destinationFs="test-vepfs:/tmp/11/" total={3} />)
    await screen.findByText('/tmp/11/1')

    fireEvent.click(screen.getByRole('button', { name: '复制全部' }))
    await waitFor(() => expect(listTaskFilterPaths).toHaveBeenLastCalledWith('t2', 1, 100, undefined, true))
    await waitFor(() => expect(navigator.clipboard.writeText).toHaveBeenCalledWith('/tmp/11/1\n/tmp/11/2\n/tmp/11/3'))
  })

  it('shows an empty state when there are no filter paths', async () => {
    listTaskFilterPaths.mockResolvedValue({ items: [], total: 0, page: 1, size: 100 } satisfies FilterPathsResponse)
    renderList(<DestPathList taskId="t2" destinationFs="test-vepfs:/tmp/11/" total={0} />)
    expect(await screen.findByText('暂无可展示的目标路径')).toBeInTheDocument()
  })
})
