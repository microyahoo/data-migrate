import { test, expect } from '@playwright/test'

const hasBackend = !!process.env.PLAYWRIGHT_BASE_URL || process.env.DATAFLUX_E2E_BACKEND === '1'

test.describe('grouped task create form', () => {
  test('shows inline validation inside the card, not a corner toast', async ({ page }) => {
    await page.goto('/#/sync/new')
    await expect(page.getByRole('heading', { name: '新建同步任务' })).toBeVisible()
    await expect(page.getByRole('heading', { name: '基本信息' })).toBeVisible()
    await expect(page.getByRole('heading', { name: '数据路径' })).toBeVisible()
    await expect(page.getByRole('heading', { name: '传输选项' })).toBeVisible()
    await expect(page.getByRole('heading', { name: '文件筛选' })).toBeVisible()
    await expect(page.getByRole('heading', { name: '指定工作节点' })).toBeVisible()
    await page.getByRole('button', { name: '新建同步任务' }).click()
    await expect(page.getByRole('alert')).toContainText('请填写任务名称')
    const name = page.getByPlaceholder('为该任务取一个名字')
    await expect(name).toHaveAttribute('aria-invalid', 'true')
    await name.fill('ux-grouped')
    await expect(name).toHaveAttribute('aria-invalid', 'false')
    await expect(page.getByRole('alert')).toContainText('请选择源端远端')
  })

  test('only one-way and bidirectional directions are offered', async ({ page }) => {
    await page.goto('/#/sync/new')
    await expect(page.getByRole('button', { name: '单向（源端 → 目标端）' })).toBeVisible()
    await expect(page.getByRole('button', { name: '双向同步' })).toBeVisible()
    await expect(page.getByRole('button', { name: '目标端 → 源端' })).toHaveCount(0)
  })
})

test.describe('task detail speeds and per-shard detail', () => {
  test.skip(!hasBackend, 'requires backend at PLAYWRIGHT_BASE_URL or local :8080')

  test('shows real task/shards speed and expandable rows for every shard', async ({ page, request }) => {
    const TASK_ID = 'task_1788411260225763369' // e2e-real-manifest, completed with real transfer stats
    await page.goto(`/#/task/${TASK_ID}`)
    await expect(page.getByText('e2e-real-manifest').first()).toBeVisible()
    await expect(page.getByText('平均速度')).toBeVisible()
    await expect(page.getByText('65.8 KiB/s').first()).toBeVisible()
    const shardRes = await request.get(`/api/tasks/${TASK_ID}/shards?page=1&size=10`)
    expect(shardRes.ok()).toBeTruthy()
    const shards: { items: { id: string }[] } = await shardRes.json()
    const shardId = shards.items[0].id
    const row = page.locator('tr', { hasText: shardId }).first()
    await row.getByText(shardId).click()
    await expect(page.getByText('分片详情')).toBeVisible()
    await expect(page.getByText('37.5 KiB/s').first()).toBeVisible()
  })
})
