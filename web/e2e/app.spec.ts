import { test, expect } from '@playwright/test'

// Full journey requires a running backend (dev server proxies /api to :8080).
const hasBackend = !!process.env.PLAYWRIGHT_BASE_URL || process.env.DATAFLUX_E2E_BACKEND === '1'

test.describe('app shell smoke', () => {
  test('renders the home page with navigation', async ({ page }) => {
    await page.goto('/')
    await expect(page.getByRole('heading', { name: /^(运行总览|数据同步任务)$/ })).toBeVisible()
    await expect(page.getByText('数据管理')).toBeVisible()
    await expect(page.getByRole('link', { name: '工作节点' })).toBeVisible()
  })

  test('hash-routes to workers page', async ({ page }) => {
    await page.goto('/')
    await page.evaluate(() => { window.location.hash = '#/workers' })
    await expect(page.getByRole('heading', { name: '工作节点管理' })).toBeVisible()
  })
})

test.describe('task journey', () => {
  test.skip(!hasBackend, 'requires backend at PLAYWRIGHT_BASE_URL or local :8080')

  test('grouped form blocks then creates and opens a task', async ({ page }) => {
    await page.goto('/#/sync/new')
    await expect(page.getByRole('heading', { name: '新建同步任务' })).toBeVisible()
    // blocking validation is inline
    await page.getByRole('button', { name: '新建同步任务' }).click()
    await expect(page.getByRole('alert')).toContainText('请填写任务名称')
    const name = `e2e-${Date.now()}`
    await page.getByPlaceholder('为该任务取一个名字').fill(name)
    // pick first region/remote for both sides
    const regionSelects = page.locator('select').filter({ hasText: '选择区域…' })
    await regionSelects.nth(0).selectOption({ index: 1 })
    const remoteSelects = page.locator('select').filter({ hasText: '选择存储路径…' })
    await remoteSelects.nth(0).selectOption({ index: 1 })
    await regionSelects.nth(1).selectOption({ index: 1 })
    const remoteSelects2 = page.locator('select').filter({ hasText: '选择存储路径…' })
    await remoteSelects2.nth(1).selectOption({ index: 1 })
    await page.getByRole('button', { name: '新建同步任务' }).click()
    await expect(page.getByText('确认任务配置')).toBeVisible()
    await page.getByRole('button', { name: '确认创建' }).click()
    await page.goto('/#/tasks')
    await expect(page.getByRole('link', { name })).toBeVisible()
  })
})
