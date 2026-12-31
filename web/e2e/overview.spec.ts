import { expect, test, type Page } from '@playwright/test'

test.use({ viewport: { width: 1440, height: 960 } })

async function expectAlignedCards(page: Page) {
  const bounds = (name: string) => page.getByRole('heading', { name }).evaluate(heading => {
    const { top, bottom } = heading.closest('section')!.getBoundingClientRect()
    return { top, bottom }
  })
  expect(await bounds('运行中的同步任务')).toEqual(await bounds('节点健康'))
}

test('没有同步任务时卡片等高，空状态居中', async ({ page }) => {
  await page.route(url => url.pathname.startsWith('/api/'), route => {
    const path = new URL(route.request().url()).pathname
    const facets = { all: 0, status: {} }
    const json = path === '/api/auth/me' ? { username: 'admin', is_admin: true }
      : path === '/api/workers' ? [{ id: 'worker-1', status: 'offline' }]
      : path.endsWith('/facets') ? facets
      : { items: [], total: 0, facets }
    return route.fulfill({ json })
  })
  await page.goto('/#/')
  await expect(page.getByText('需关注的节点')).toBeVisible()
  const empty = page.getByText('暂无运行中的同步任务')
  await expect(empty).toBeVisible()
  await expectAlignedCards(page)
  const offset = await empty.evaluate(el => {
    const card = el.closest('section')!
    const center = (card.querySelector('header')!.getBoundingClientRect().bottom + card.getBoundingClientRect().bottom) / 2
    const content = el.parentElement!.getBoundingClientRect()
    return Math.abs(content.top + content.height / 2 - center)
  })
  expect(offset).toBeLessThan(2)
})

test('管理员从总览检查实时速率并定位失败分片', async ({ page }) => {
  const tasks = ['生产数据增量同步', '日志跨区备份', '图片资源迁移'].map((name, index) => ({
    id: 'sync-' + index, name, task_type: 'sync', owner: 'admin', priority: 0,
    source_fs: 's3box:/data', destination_fs: 'archive:/prod', status: 'running',
    shards_total: 20, shards_done: 12, shards_running: 3, shards_failed: 1,
    progress_pct: [60, 43, 72][index], avg_speed: 10485760, shard_bytes_done: 12884901888,
    total_bytes: 21474836480, shard_files_done: 12000, total_files: 20000,
    created_at: '2026-09-04T00:00:00Z', updated_at: '2026-09-04T00:30:00Z',
  }))
  await page.addInitScript(() => {
    class Events {
      onmessage?: (e: MessageEvent) => void
      constructor() {
        window.addEventListener('sample', event => {
          const payload = { task_id: 'sync-0', pct: 60, total: 150 * 1048576, transferred: 50 * 1048576, speed: (event as CustomEvent).detail * 1048576, shards_running: 3 }
          this.onmessage?.(new MessageEvent('message', { data: JSON.stringify({ type: 'task_progress', payload }) }))
        })
      }
      close() {}
    }
    Object.assign(window, { EventSource: Events })
  })
  await page.route(url => url.pathname.startsWith('/api/'), async route => {
    const url = new URL(route.request().url())
    const path = url.pathname
    const empty = { items: [], total: 0, page: 1, size: 10 }
    let json: unknown = empty
    if (path === '/api/auth/me') json = { username: 'admin', display_name: '演示用户', is_admin: true }
    if (path === '/api/workers') json = Array.from({ length: 12 }, (_, i) => ({
      id: 'worker-' + i, connection_state: i ? 'connected' : 'disconnected',
      health_state: i === 1 ? 'unknown' : 'healthy', status: i ? 'online' : 'offline',
    }))
    if (path === '/api/tasks/list/facets') {
      const completed = url.searchParams.get('task_type') === 'sync' ? 72 : 24
      json = { all: completed + 6, status: { running: 3, failed: 1, waiting: 2, completed } }
    }
    if (path === '/api/insight/tasks') json = { ...empty, facets: { all: 18, status: { scanning: 2, completed: 16 } } }
    if (path === '/api/tasks/list/page') json = { ...empty, items: tasks, total: tasks.length }
    if (path === '/api/tasks/sync-0') json = tasks[0]
    if (path === '/api/tasks/sync-0/shards') json = {
      ...empty, items: [{ id: 'shard-1', status: 'failed', path_prefix: '/prod', worker_id: 'w1' }], total: 1, workers: [],
    }
    await route.fulfill({ json })
  })
  await page.clock.install()
  await page.goto('/#/')
  await expect(page.getByRole('heading', { name: '运行总览' })).toBeVisible()
  await expect(page.getByText('156', { exact: true })).toBeVisible()
  await expect(page.getByText('11 / 12')).toBeVisible()
  await expect(page.getByRole('link', { name: /worker-0/ })).toHaveAttribute('href', '#/workers/worker-0')
  await expect(page.getByText('等待上报')).toBeVisible()
  for (const speed of [10, 15]) {
    await page.evaluate(value => window.dispatchEvent(new CustomEvent('sample', { detail: value })), speed)
  }
  await page.clock.fastForward(5000)
  await expect(page.getByText('15.0 MiB/s')).toBeVisible()
  await expectAlignedCards(page)
  await page.clock.fastForward(5000)
  await expect(page.getByText('等待上报')).toBeVisible()
  await page.getByText(tasks[0].name).click()
  await expect(page.getByRole('heading', { name: tasks[0].name })).toBeVisible()
  await expect(page.getByText('传输进度')).toBeInViewport()
  const chart = page.getByRole('region', { name: '传输速率趋势' })
  await expect(chart).toContainText('等待上报')
  for (const speed of [10, 20]) {
    await page.evaluate(value => window.dispatchEvent(new CustomEvent('sample', { detail: value })), speed)
    await page.clock.fastForward(5000)
  }
  await expect(chart).toContainText('平均 15.0 MiB/s')
  await expect(chart).toContainText('峰值 20.0 MiB/s')
  await expect(chart).toContainText('预计剩余 5 秒')
  await page.clock.fastForward(5000)
  await expect(chart).toContainText('预计剩余 —')
  const filtered = page.waitForRequest(req => req.url().includes('/shards?') && req.url().includes('status=failed'))
  await page.getByRole('button', { name: /查看失败分片/ }).click()
  expect(new URL((await filtered).url()).searchParams.getAll('status')).toEqual(['failed', 'interrupted'])
  await expect(page.getByRole('heading', { name: 'Shard 列表' })).toBeInViewport()
})

test('总览筛选定位失败任务和在线异常节点', async ({ page }) => {
  await page.route(url => url.pathname.startsWith('/api/'), route => {
    const url = new URL(route.request().url())
    const path = url.pathname
    const facets = { all: 1, status: { failed: 1 }, priority: {}, owners: [], scope: {}, source_region: {}, dest_region: {} }
    const empty = { items: [], total: 0, facets: { all: 0, status: {} } }
    const json = path === '/api/auth/me' ? { username: 'admin', is_admin: true }
      : path === '/api/workers' ? [
        { id: 'worker-down', status: 'offline', health_state: 'unknown' },
        { id: 'worker-check', status: 'online', connection_state: 'connected', health_state: 'unknown' },
        { id: 'worker-ok', status: 'online', connection_state: 'connected', health_state: 'healthy' },
      ]
      : path.endsWith('/facets') ? url.searchParams.get('task_type') === 'sync' ? facets : empty.facets
      : path.endsWith('/list/page') && url.searchParams.get('status') === 'failed'
        ? { items: [{ id: 'broken', name: '失败案例', status: 'failed', task_type: 'sync', created_at: '2026-01-01T00:00:00Z' }], total: 1 }
      : empty
    return route.fulfill({ json })
  })
  await page.goto('/#/')
  await page.getByRole('button', { name: /失败或取消/ }).click()
  await expect(page.getByRole('link', { name: /失败案例/ })).toBeVisible()
  await page.getByRole('link', { name: /数据同步 1/ }).click()
  await expect(page.locator('tbody')).toContainText('失败案例')
  await page.goto('/#/')
  await page.getByRole('link', { name: /异常或健康状态未知/ }).click()
  await expect(page.locator('tbody')).toContainText('worker-check')
  await expect(page.locator('tbody tr')).toHaveCount(1)
})
