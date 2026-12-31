import { test, expect } from '@playwright/test'

for (const width of [1440, 390]) {
  test(`remote sync progress and mutation lock at ${width}px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 900 })
    let finished = false
    const errors: string[] = []
    page.on('pageerror', (error) => errors.push(error.message))
    await page.route('**/api/**', async (route) => {
      const path = new URL(route.request().url()).pathname
      if (!path.startsWith('/api/')) { await route.continue(); return }
      let body: unknown = []
      if (path === '/api/auth/me') body = { username: 'admin', is_admin: true, capabilities: {} }
      if (path === '/api/regions') body = { items: [{ id: 'aliyun', code: 'aliyun', name: '阿里云' }] }
      if (path === '/api/remotes') body = {
        items: [{ id: 'demo', name: 'aliyun-training-s3', type: 's3', params: { dm_region: 'aliyun', endpoint: 'https://storage.example.test' }, created_at: '2026-09-17T08:00:00Z',
          sync: { id: 'sync-1', status: finished ? 'timed_out' : 'running', workers: [
            { worker_id: 'worker-a', status: 'succeeded' },
            { worker_id: 'worker-b', status: finished ? 'timed_out' : 'running', error: finished ? 'context deadline exceeded' : '' },
            { worker_id: 'worker-offline', status: 'skipped' },
          ] },
        }], total: 1, page: 1, size: 10,
      }
      await route.fulfill({ contentType: 'application/json', body: JSON.stringify(body) })
    })

    await page.goto('/static/#/remotes')
    await expect(page.getByRole('heading', { name: '远端管理' })).toBeVisible()
    const row = page.getByRole('row').filter({ hasText: 'aliyun-training-s3' })
    await expect(row.getByRole('status')).toHaveText('同步中 2/3')
    await expect(row.getByRole('button', { name: '修改', exact: true })).toBeDisabled()
    await expect(row.getByRole('button', { name: '删除', exact: true })).toBeDisabled()
    await row.getByText('工作节点详情').click()
    await page.screenshot({ path: `/tmp/dataflux-remote-sync-${width}.png`, fullPage: true })

    await page.goto('/static/#/remotes/demo/edit')
    await expect(page.getByRole('button', { name: '保存远端' })).toBeDisabled()
    await expect(page.getByRole('status')).toHaveText('远端配置同步中，完成后可修改')
    finished = true
    await expect(page.getByRole('button', { name: '保存远端' })).toBeEnabled({ timeout: 6000 })
    await page.goto('/static/#/remotes')
    await expect(row.getByRole('status')).toHaveText('同步超时')
    await expect(row.getByRole('link', { name: '修改', exact: true })).toBeVisible()
    await expect(row.getByRole('button', { name: '删除', exact: true })).toBeEnabled()
    await row.getByText('工作节点详情').click()
    await expect(row.getByText(/context deadline exceeded/)).toBeVisible()
    expect(errors).toEqual([])
  })
}
