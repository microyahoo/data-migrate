import { test, expect } from '@playwright/test'

const hasBackend = !!process.env.PLAYWRIGHT_BASE_URL || process.env.DATAFLUX_E2E_BACKEND === '1'

test.describe('worker scheduling ops', () => {
  test.skip(!hasBackend, 'requires backend at PLAYWRIGHT_BASE_URL or local :8080')

  test('resume scheduling via UI updates the worker', async ({ page, request }) => {
    const WID = 'local-worker'

    // 先通过 API 确保 worker 处于禁调度状态
    let res = await request.post(`/api/workers/${WID}/scheduling`, {
      data: { disabled: true },
    })
    expect(res.ok()).toBeTruthy()

    await page.goto('/#/workers')
    await expect(page.getByRole('heading', { name: '工作节点管理' })).toBeVisible()
    await page.getByPlaceholder(/搜索工作节点 ID/).fill(WID)

    const row = page.locator('tr', { hasText: WID }).first()
    await expect(row.getByRole('button', { name: '恢复调度' })).toBeVisible()
    await row.getByRole('button', { name: '恢复调度' }).click()

    // UI 更新：按钮变为“禁止调度”
    await expect(row.getByRole('button', { name: '禁止调度' })).toBeVisible()

    // 后端确认
    res = await request.get('/api/workers')
    expect(res.ok()).toBeTruthy()
    const workers: { id: string; scheduling_disabled: boolean; scheduling_state: string }[] = await res.json()
    const w = workers.find((x) => x.id === WID)
    expect(w).toBeTruthy()
    expect(w!.scheduling_disabled).toBe(false)
    expect(w!.scheduling_state).toBe('enabled')
  })

  test('edit config via UI updates max_shards', async ({ page, request }) => {
    const WID = 'local-worker'

    await page.goto('/#/workers')
    await expect(page.getByRole('heading', { name: '工作节点管理' })).toBeVisible()
    await page.getByPlaceholder(/搜索工作节点 ID/).fill(WID)

    const row = page.locator('tr', { hasText: WID }).first()
    await expect(row.getByRole('button', { name: '修改配置' })).toBeVisible()
    await row.getByRole('button', { name: '修改配置' }).click()

    await expect(page.getByText('修改工作节点配置')).toBeVisible()
    const spin = page.getByRole('spinbutton')
    await spin.fill('7')
    await page.getByRole('button', { name: '保存' }).click()
    await expect(page.getByText('修改工作节点配置')).not.toBeVisible()

    const res = await request.get('/api/workers')
    expect(res.ok()).toBeTruthy()
    const workers: { id: string; max_shards: number }[] = await res.json()
    const w = workers.find((x) => x.id === WID)
    expect(w).toBeTruthy()
    expect(w!.max_shards).toBe(7)
  })
})
