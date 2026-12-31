import { test, expect } from '@playwright/test'

// 全量功能清单的路由级冒烟：每个页面应能渲染出标题，且不抛未捕获异常、
// 不产生 console.error。该用例不校验动态数据内容，只保证页面可加载、不崩溃。

const LIST_PAGES: Array<[string, string]> = [
  ['/', '运行总览'],
  ['/tasks', '数据同步任务'],
  ['/landing', '数据归档任务'],
  ['/warmup', '数据预热任务'],
  ['/insight', '数据洞察任务'],
  ['/workers', '工作节点管理'],
  ['/remotes', '远端管理'],
  ['/regions', '区域管理'],
  ['/conflicts', '冲突处理'],
]

const CREATE_PAGES: Array<[string, string]> = [
  ['/sync/new', '新建同步任务'],
  ['/tasks/new', '新建同步任务'],
  ['/landing/new', '新建归档任务'],
  ['/warmup/new', '新建预热任务'],
  ['/insight/new', '新建洞察任务'],
  ['/remotes/new', '添加远端'],
]

function watchErrors(page: import('@playwright/test').Page) {
  const errors: string[] = []
  page.on('pageerror', (err) => errors.push(`pageerror: ${err}`))
  page.on('console', (msg) => {
    if (msg.type() === 'error') errors.push(`console.error: ${msg.text()}`)
  })
  return errors
}

for (const [path, heading] of LIST_PAGES) {
  test(`列表页 ${path} 渲染 ${heading}`, async ({ page }) => {
    const errors = watchErrors(page)
    await page.goto(`/#${path}`)
    await expect(page.getByRole('heading', { name: heading })).toBeVisible()
    expect(errors).toEqual([])
  })
}

for (const [path, heading] of CREATE_PAGES) {
  test(`创建页 ${path} 渲染 ${heading}`, async ({ page }) => {
    const errors = watchErrors(page)
    await page.goto(`/#${path}`)
    await expect(page.getByRole('heading', { name: heading })).toBeVisible()
    expect(errors).toEqual([])
  })
}

test('任务详情页能渲染已有任务', async ({ page, request }) => {
  const res = await request.get('/api/tasks')
  const body = await res.json()
  const items: Array<{ id: string; name?: string }> = Array.isArray(body) ? body : (body.items ?? body.tasks ?? [])
  test.skip(items.length === 0, '没有可渲染的任务')
  const task = items[0]
  const errors = watchErrors(page)
  await page.goto(`/#/task/${task.id}`)
  await expect(page.getByText(task.name || task.id).first()).toBeVisible()
  expect(errors).toEqual([])
})
