import { test, expect } from '@playwright/test'

const TABLE_PAGES: Array<[string, string]> = [
  ['/tasks', '数据同步任务'],
  ['/workers', '工作节点管理'],
  ['/remotes', '远端管理'],
  ['/regions', '区域管理'],
  ['/conflicts', '冲突处理'],
]

async function mockLayoutApis(page: import('@playwright/test').Page) {
  await page.route('**/*', async (route) => {
    const url = new URL(route.request().url())
    if (!url.pathname.startsWith('/api/')) {
      await route.continue()
      return
    }
    let body: unknown = []
    if (url.pathname === '/api/auth/me') {
      body = {
        username: 'layout-test',
        display_name: 'Layout Test',
        is_admin: true,
        capabilities: {},
      }
    } else if (url.pathname === '/api/tasks/list/page') {
      body = {
        items: [{ id: 'task-layout', name: '布局测试任务', status: 'completed', task_type: 'sync', priority: 0, source_fs: 'sftp:/prod-a', destination_fs: 's3:/prod-b' }],
        total: 1, page: 1, size: 10,
      }
    } else if (url.pathname === '/api/tasks/list/facets') {
      body = { all: 1, status: { completed: 1 }, priority: {}, owners: [], scope: {}, source_region: {}, dest_region: {} }
    } else if (url.pathname === '/api/workers') {
      body = [{ id: 'worker-layout', node_uid: 'node-layout', status: 'online', connection_state: 'connected', health_state: 'healthy', scheduling_state: 'enabled' }]
    } else if (url.pathname === '/api/remotes') {
      body = { items: [
        { id: 'remote-sftp', name: 'sftp', type: 'sftp', params: { dm_region: 'test' }, created_at: '2026-01-01T00:00:00Z' },
        { id: 'remote-s3', name: 's3', type: 's3', params: { dm_region: 'test' }, created_at: '2026-01-01T00:00:00Z' },
      ], total: 2, page: 1, size: 10 }
    } else if (url.pathname === '/api/regions') {
      body = { items: [{ id: 'region-layout', code: 'test', name: '测试区域', built_in: false, created_at: '2026-01-01T00:00:00Z' }] }
    } else if (url.pathname === '/api/conflicts') {
      body = [{ id: 'conflict-layout', task_id: 'task-layout', path: '/layout/test' }]
    }
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify(body),
    })
  })
}

test.describe('窄屏表格横向滚动', () => {
  test.use({ viewport: { width: 390, height: 844 } })

  for (const [path, heading] of TABLE_PAGES) {
    test(`${path} 保持表格宽度并固定前两列`, async ({ page }) => {
      await mockLayoutApis(page)
      await page.goto(`/#${path}`)
      await expect(page.getByRole('heading', { name: heading })).toBeVisible()

      const table = page.locator('.dm-data-table').first()
      const scroll = page.locator('.dm-table-scroll').first()
      await expect(table).toBeVisible()

      const metrics = await scroll.evaluate((element) => ({
        clientWidth: element.clientWidth,
        scrollWidth: element.scrollWidth,
      }))
      expect(metrics.scrollWidth).toBeGreaterThan(metrics.clientWidth)

      await expect(table.locator('thead .dm-pin-1')).toHaveCSS('position', 'sticky')
      await expect(table.locator('thead .dm-pin-2')).toHaveCSS('position', 'sticky')
      await expect(table.locator('tbody td').first()).toHaveCSS('white-space', 'nowrap')
      if (path === '/tasks') {
        await expect(table.getByRole('columnheader', { name: '源端' })).toHaveCSS('white-space', 'nowrap')
        await expect(table.getByRole('columnheader', { name: '传输范围' })).toHaveCSS('white-space', 'nowrap')
        await expect(table.locator('tbody td').nth(3)).toHaveCSS('white-space', 'nowrap')
        await expect(table.locator('tbody td').nth(4)).toHaveCSS('white-space', 'nowrap')
        await expect(table.getByText('SFTP', { exact: true })).toHaveCSS('font-size', '12px')
        await expect(table.getByText('S3', { exact: true })).toHaveCSS('font-size', '12px')
        const sftpColor = await table.getByText('SFTP', { exact: true }).evaluate((element) => getComputedStyle(element).color)
        const regionColor = await table.getByText('测试区域', { exact: true }).first().evaluate((element) => getComputedStyle(element).color)
        expect(sftpColor).not.toBe(regionColor)
      }

      const before = await table.locator('thead .dm-pin-1').boundingBox()
      await scroll.evaluate((element) => { element.scrollLeft = element.scrollWidth })
      const after = await table.locator('thead .dm-pin-1').boundingBox()
      expect(before).not.toBeNull()
      expect(after).not.toBeNull()
      expect(Math.abs((after?.x ?? 0) - (before?.x ?? 0))).toBeLessThanOrEqual(1)
    })
  }
})

test.describe('大屏表格填充可用宽度', () => {
  test.use({ viewport: { width: 1920, height: 1080 } })

  test('表格在超过最小宽度后填满内容容器', async ({ page }) => {
    await mockLayoutApis(page)
    await page.goto('/#/tasks')
    await expect(page.getByRole('heading', { name: '数据同步任务' })).toBeVisible()

    const table = page.locator('.dm-data-table').first()
    const scroll = page.locator('.dm-table-scroll').first()
    await expect(table).toBeVisible()

    const metrics = await scroll.evaluate((element) => ({
      clientWidth: element.clientWidth,
      scrollWidth: element.scrollWidth,
      tableWidth: element.querySelector('table')?.getBoundingClientRect().width || 0,
    }))
    expect(metrics.scrollWidth).toBeLessThanOrEqual(metrics.clientWidth + 1)
    expect(metrics.tableWidth).toBeGreaterThan(1280)
  })
})

for (const width of [320, 390, 1920]) {
  test(`分片日志独立横向滚动 (${width}px)`, async ({ page }) => {
    await page.setViewportSize({ width, height: 900 })
    await mockLayoutApis(page)
    const task = { id: 'log-layout', name: '长日志', task_type: 'sync', status: 'completed', shards_total: 1 }
    const shard = { id: 'shard-layout', task_id: task.id, path_prefix: '/sample', status: 'succeeded', attempt_id: 'attempt-layout' }
    const message = 'segment/'.repeat(1000) + ' END'
    await page.route('**/api/tasks/log-layout', route => route.fulfill({ json: task }))
    await page.route('**/api/tasks/log-layout/shards?**', route => route.fulfill({ json: {
      items: [shard], total: 1, page: 1, size: 10, workers: [], has_live: false,
    } }))
    await page.route('**/api/shards/shard-layout/logs?**', route => route.fulfill({ json: {
      attempt_id: shard.attempt_id, attempts: [{ attempt_id: shard.attempt_id, status: 'succeeded' }],
      items: Array.from({ length: 30 }, (_, i) => ({
        occurred_at: '2026-12-02T10:00:00Z', message: i === 29 ? message : `line ${i}`,
      })), next_cursor: '30', has_more: false, truncated: true,
    } }))
    await page.goto('/static/#/task/log-layout')
    const table = page.locator('.dm-table-shards')
    const outer = page.locator('.dm-table-scroll').filter({ has: table })
    const button = table.getByRole('button', { name: '日志', exact: true })
    await button.scrollIntoViewIfNeeded()
    const position = () => outer.evaluate(el => ({
      width: el.scrollWidth, offset: el.scrollLeft,
      columns: Array.from(el.querySelectorAll('th'), th => th.getBoundingClientRect().width),
    }))
    const before = await position()
    await button.click()
    await expect(table.getByText(message)).toBeVisible()
    expect(await position()).toEqual(before)

    const body = table.getByRole('region', { name: '分片日志正文' })
    if (width === 320) {
      const notice = table.getByText('日志达到保留上限，后续内容未记录。')
      await expect(notice).toHaveCSS('white-space', 'normal')
      expect(await notice.evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true)
    }
    const bounds = await body.boundingBox()
    const viewport = await outer.boundingBox()
    expect(bounds!.x).toBeGreaterThanOrEqual(viewport!.x - 1)
    expect(bounds!.x + bounds!.width).toBeLessThanOrEqual(viewport!.x + viewport!.width + 1)
    const follow = table.getByRole('checkbox', { name: '自动跟随' })
    await follow.uncheck()
    const scrolled = await body.evaluate(async el => {
      const scrollEvent = new Promise(resolve => el.addEventListener('scroll', resolve, { once: true }))
      el.scrollLeft = el.scrollWidth
      await scrollEvent
      return el.scrollLeft
    })
    expect(scrolled).toBeGreaterThan(0)
    await expect(follow).not.toBeChecked()
    expect(await position()).toEqual(before)
    await follow.check()
    await body.evaluate(el => { el.scrollTop = 0 })
    await expect(follow).not.toBeChecked()
    await body.evaluate(el => { el.scrollTop = el.scrollHeight })
    await expect(follow).toBeChecked()
    await button.click()
    await expect(body).toHaveCount(0)
  })
}

test('窄屏顶栏无需横向滚动即可退出', async ({ page }) => {
  await mockLayoutApis(page)
  await page.setViewportSize({ width: 320, height: 700 })
  await page.goto('/#/tasks')
  const header = page.locator('header').filter({ hasText: '退出' })
  await expect(header.getByRole('button', { name: '退出' })).toBeInViewport({ ratio: 1 })
  await expect(header.locator('[data-sidebar-toggle]')).toBeHidden()
  expect(await header.evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true)
})

for (const width of [320, 1440]) {
  test(`任务状态布局和列顺序 (${width}px)`, async ({ page }) => {
    await page.setViewportSize({ width, height: 900 })
    await mockLayoutApis(page)
    await page.goto('/#/tasks')
    const stats = page.getByRole('group', { name: '任务状态' })
    await expect(stats.getByRole('button')).toHaveCount(6)
    expect(await stats.evaluate(el => getComputedStyle(el).gridTemplateColumns.split(' ').length)).toBe(width === 320 ? 3 : 6)
    const headers = page.locator('.dm-table-tasks th')
    await expect(headers.nth(2)).toContainText('状态')
    await expect(headers.nth(3)).toContainText('进度')
    await expect(headers.nth(4)).toContainText('速度')
    expect(await page.locator('main').evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true)
  })
}

test('精简视图保留进度和操作，切回后恢复路径列', async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 })
  await mockLayoutApis(page)
  await page.goto('/#/tasks')
  await expect(page.getByText('布局测试任务')).toBeVisible()
  const toggle = page.getByRole('button', { name: '精简视图' })
  const table = page.locator('.dm-table-tasks')
  await toggle.click()
  await expect(toggle).toHaveAttribute('aria-pressed', 'true')
  await expect(table.getByRole('columnheader', { name: '源端' })).toHaveCount(0)
  await expect(table.getByRole('columnheader', { name: '进度' })).toBeVisible()
  await expect(table.getByRole('columnheader', { name: '操作' })).toBeVisible()
  await toggle.click()
  await expect(table.getByRole('columnheader', { name: '源端' })).toBeVisible()
})

test('桌面任务表单可以跳转分区并定位必填项', async ({ page }) => {
  await mockLayoutApis(page)
  await page.setViewportSize({ width: 1366, height: 850 })
  await page.goto('/#/tasks/new')
  const nav = page.getByRole('navigation', { name: '任务配置导航' })
  await nav.getByRole('button', { name: '指定工作节点' }).click()
  await expect(page.locator('#create-worker')).toBeFocused()
  await expect(page.locator('#create-worker')).toBeInViewport()
  await page.getByRole('button', { name: '新建同步任务' }).click()
  await expect(page.locator('#create-basic')).toBeFocused()
  await expect(page.getByRole('alert')).toBeInViewport()
})

test('桌面区域卡片的统计和操作对齐', async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 960 })
  await mockLayoutApis(page)
  await page.route('**/api/regions', route => route.fulfill({ json: { items: [
    { id: 'a', code: 'east', name: '东区', warnings: ['清单目录不可用'] },
    { id: 'b', code: 'west', name: '西区' },
  ] } }))
  await page.goto('/#/regions')
  await expect(page.getByText(/清单目录不可用/)).toBeVisible()
  for (const label of ['工作节点', '修改']) {
    const items = page.locator('article').getByText(label, { exact: true })
    await expect(items).toHaveCount(2)
    const heights = await items.evaluateAll(elements => elements.map(el => el.getBoundingClientRect().top))
    expect(heights[0]).toBe(heights[1])
  }
})

test('桌面新建任务导航跟随滚动位置', async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 800 })
  await mockLayoutApis(page)
  await page.goto('/#/sync/new')
  const nav = page.getByRole('navigation', { name: '任务配置导航' })
  const active = nav.locator('[aria-current="location"]')
  await expect(active).toHaveText(/基本信息/)
  await nav.getByRole('button', { name: '数据路径' }).click()
  await expect(active).toHaveText(/数据路径/)
  await page.locator('main').evaluate(el => { el.scrollTop = el.scrollHeight })
  await expect(active).toHaveText(/指定工作节点/)
})

for (const [path, name] of [['tasks', '完成时间'], ['workers', '最近通信']]) {
  test('桌面列设置刷新后保留并可恢复 ' + path, async ({ page }) => {
    await page.setViewportSize({ width: 1440, height: 960 })
    await mockLayoutApis(page)
    await page.goto('/#/' + path)
    const column = page.getByRole('columnheader', { name })
    const picker = page.getByRole('button', { name: '列设置' })
    await expect(column).toBeVisible()
    await picker.click()
    await page.getByRole('group', { name: '显示列' }).getByText(name).click()
    await expect(column).toHaveCount(0)
    await page.reload()
    await expect(picker).toBeVisible()
    await expect(column).toHaveCount(0)
    await picker.click()
    await page.getByText('恢复默认列').click()
    await expect(column).toBeVisible()
  })
}
