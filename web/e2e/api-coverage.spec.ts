import { test, expect, type APIRequestContext, type Page } from '@playwright/test'

// 按后端接口维度、从前端 UI 模拟用户操作覆盖全部功能。
// 每个 describe 对应一组后端接口，测试内部通过 request fixture 二次断言后端状态。

const ts = () => Date.now().toString()

async function confirm(page: Page) {
  page.once('dialog', (d) => d.accept())
}

test.describe('区域 CRUD（GET/POST/PUT/DELETE /api/regions）', () => {
  test('创建、编辑、删除区域', async ({ page, request }) => {
    const code = `zz${ts().slice(-8)}`
    await page.goto('/#/regions')
    await page.getByRole('button', { name: '+ 添加区域' }).click()
    await page.getByPlaceholder('如 华为云').fill(`区域${code}`)
    await page.getByPlaceholder('如 huawei').fill(code)
    await page.getByRole('button', { name: '保存区域' }).click()
    await expect(page.getByRole('cell', { name: `区域${code}` })).toBeVisible()

    // 后端断言创建成功
    let res = await request.get('/api/regions')
    let list = await res.json()
    let item = list.items.find((r: any) => r.code === code)
    expect(item).toBeTruthy()

    // 编辑
    const row = page.locator('tr', { hasText: `区域${code}` })
    await row.getByRole('button', { name: '修改' }).click()
    await page.getByPlaceholder('如 华为云').fill(`区域${code}改`)
    await page.getByRole('button', { name: '保存区域' }).click()
    await expect(page.getByRole('cell', { name: `区域${code}改` })).toBeVisible()

    // 删除
    confirm(page)
    await page.locator('tr', { hasText: `区域${code}改` }).getByRole('button', { name: '删除' }).click()
    await expect(page.getByRole('cell', { name: `区域${code}改` })).toHaveCount(0)
    res = await request.get('/api/regions')
    list = await res.json()
    expect(list.items.find((r: any) => r.code === code)).toBeFalsy()
  })
})

test.describe('远端 CRUD（GET/POST/PUT/DELETE /api/remotes）', () => {
  test('创建、编辑、复制、删除 local 远端', async ({ page, request }) => {
    const name = `e2e-rm-${ts().slice(-8)}`
    await page.goto('/#/remotes/new')
    await page.getByPlaceholder('如 my-s3').fill(name)
    // 选择 local 类型
    await page.locator('select').first().selectOption('local')
    await page.getByLabel('挂载点 1').fill('/tmp/dataflux-e2e/source')
    await page.getByRole('button', { name: '保存远端' }).click()
    await expect(page.getByRole('heading', { name: '远端管理' })).toBeVisible()
    await expect(page.getByText(name)).toBeVisible()

    let res = await request.get('/api/remotes')
    let list = await res.json()
    const created = list.items.find((r: any) => r.name === name)
    expect(created).toBeTruthy()
    const id = created.id

    // 编辑（修改挂载点）
    await page.goto(`/#/remotes/${encodeURIComponent(id)}/edit`)
    await expect(page.getByRole('heading', { name: '修改远端' })).toBeVisible()
    await page.getByRole('button', { name: '保存远端' }).click()
    await expect(page.getByRole('heading', { name: '远端管理' })).toBeVisible()

    // 复制
    await page.goto(`/#/remotes/${encodeURIComponent(id)}/clone`)
    await expect(page.getByRole('heading', { name: '复制远端' })).toBeVisible()
    await expect(page.getByPlaceholder('如 my-s3')).toHaveValue(`${name}-copy`)
    await page.getByRole('button', { name: '保存远端' }).click()
    await expect(page.getByRole('heading', { name: '远端管理' })).toBeVisible()
    await expect(page.getByText(`${name}-copy`)).toBeVisible()

    // 删除两个
    for (const n of [name, `${name}-copy`]) {
      confirm(page)
      await page.getByRole('row', { name: new RegExp(`^${n}\\s`) }).getByRole('button', { name: '删除' }).click()
      await expect(page.getByRole('row', { name: new RegExp(`^${n}\\s`) })).toHaveCount(0)
    }
    res = await request.get('/api/remotes')
    list = await res.json()
    expect(list.items.find((r: any) => r.name === name)).toBeFalsy()
  })
})

test.describe('S3 远端参数调整（chunk_size）', () => {
  // 等远端配置同步结束：编辑页在 sync.status === 'running' 时禁用保存，
  // 上一个用例刚保存的远端可能还在向工作节点推送配置。
  async function waitRemoteIdle(request: APIRequestContext, id: string) {
    await expect
      .poll(async () => {
        const res = await request.get('/api/remotes')
        const list = await res.json()
        const remote = list.items.find((r: any) => r.id === id)
        return remote?.sync?.status ?? 'idle'
      }, { timeout: 20_000 })
      .not.toBe('running')
  }

  async function remoteById(request: APIRequestContext, id: string) {
    const res = await request.get('/api/remotes')
    const list = await res.json()
    return list.items.find((r: any) => r.id === id)
  }

  test('默认 64Mi，可按 Mi 调整、关闭并校验非法值', async ({ page, request }) => {
    const name = `e2e-s3-chunk-${ts().slice(-8)}`
    let id = ''
    try {
      // 1. 新建：chunk_size 默认开启为 64Mi。
      await page.goto('/#/remotes/new')
      await expect(page.getByRole('heading', { name: '添加远端' })).toBeVisible()
      await page.getByPlaceholder('如 my-s3').fill(name)
      await page.getByPlaceholder('Access Key').fill('ak-e2e')
      await page.getByPlaceholder('Secret Key').fill('sk-e2e')
      const toggle = page.getByRole('checkbox', { name: /S3 上传分片大小/ })
      await expect(toggle).toBeChecked()
      const chunkInput = page.getByLabel('chunk_size（Mi）')
      await expect(chunkInput).toHaveValue('64')
      await page.getByRole('button', { name: '保存远端' }).click()
      await expect(page.getByRole('heading', { name: '远端管理' })).toBeVisible()
      await expect(page.getByText(name)).toBeVisible()

      const created = (await request.get('/api/remotes').then((r) => r.json())).items.find(
        (r: any) => r.name === name,
      )
      expect(created).toBeTruthy()
      id = created.id
      expect(created.params.chunk_size).toBe('64Mi')
      await waitRemoteIdle(request, id)

      // 2. 调整：改为 200 Mi，后端保存为规范写法 200Mi。
      await page.goto(`/#/remotes/${encodeURIComponent(id)}/edit`)
      await expect(page.getByRole('heading', { name: '修改远端' })).toBeVisible()
      const editInput = page.getByLabel('chunk_size（Mi）')
      await expect(editInput).toHaveValue('64')
      await editInput.fill('200')
      await page.getByRole('button', { name: '保存远端' }).click()
      await expect(page.getByRole('heading', { name: '远端管理' })).toBeVisible()
      await expect.poll(async () => (await remoteById(request, id))?.params?.chunk_size).toBe('200Mi')
      await waitRemoteIdle(request, id)

      // 3. 非法值：前端阻止提交并给出中文提示，后端值不变。
      await page.goto(`/#/remotes/${encodeURIComponent(id)}/edit`)
      await expect(page.getByRole('heading', { name: '修改远端' })).toBeVisible()
      const invalidInput = page.getByLabel('chunk_size（Mi）')
      await invalidInput.fill('4')
      await expect(page.getByText(/chunk_size 必须是 5 到 5120 之间的整数 Mi/)).toBeVisible()
      await page.getByRole('button', { name: '保存远端' }).click()
      await expect(page.getByRole('alert')).toContainText('chunk_size 必须是 5 到 5120 之间的整数 Mi')
      // 仍在编辑页（没有跳回列表），存储值保持 200Mi。
      await expect(page.getByRole('heading', { name: '修改远端' })).toBeVisible()
      expect((await remoteById(request, id)).params.chunk_size).toBe('200Mi')

      // 4. 关闭：从 params 移除该键并记录拒绝，工作节点下发不再带该参数。
      await page.goto(`/#/remotes/${encodeURIComponent(id)}/edit`)
      await expect(page.getByRole('heading', { name: '修改远端' })).toBeVisible()
      const offToggle = page.getByRole('checkbox', { name: /S3 上传分片大小/ })
      await expect(offToggle).toBeChecked()
      await offToggle.click()
      await expect(offToggle).not.toBeChecked()
      await expect(page.getByText('（已关闭）')).toBeVisible()
      await page.getByRole('button', { name: '保存远端' }).click()
      await expect(page.getByRole('heading', { name: '远端管理' })).toBeVisible()
      await expect.poll(async () => (await remoteById(request, id))?.params?.chunk_size).toBeUndefined()
      const off = await remoteById(request, id)
      expect(off.params.dm_defaults_disabled).toContain('chunk_size')
    } finally {
      // 清理：同步中删除会被 409 拒绝，重试直至结束。
      if (id) {
        await expect
          .poll(async () => {
            const res = await request.delete(`/api/remotes/${encodeURIComponent(id)}`)
            return res.status()
          }, { timeout: 20_000 })
          .toBe(204)
      }
    }
  })
})

test.describe('任务创建/列表/详情（POST/GET/PATCH/DELETE /api/tasks）', () => {
  test('创建 sync 任务并扫描完成，列表可搜索，详情含分片', async ({ page, request }) => {
    const name = `e2e-full-${ts().slice(-8)}`
    await page.goto('/#/sync/new')
    await page.getByPlaceholder('为该任务取一个名字').fill(name)

    // 源端：区域 idc + 远端 e2e-src
    const regionSelects = page.locator('select').filter({ hasText: '选择区域…' })
    await regionSelects.nth(0).selectOption('idc')
    const remoteSelects = page.locator('select').filter({ hasText: '选择存储路径…' })
    await remoteSelects.nth(0).selectOption('e2e-src')
    // 目标端
    await regionSelects.nth(1).selectOption('idc')
    const remoteSelects2 = page.locator('select').filter({ hasText: '选择存储路径…' })
    await remoteSelects2.nth(1).selectOption('e2e-dst')

    await page.getByRole('button', { name: '新建同步任务' }).click()
    await expect(page.getByText('确认任务配置')).toBeVisible()
    await page.getByRole('button', { name: '确认创建' }).click()

    await page.goto('/#/tasks')
    await expect(page.getByRole('link', { name })).toBeVisible()

    // 后端断言任务存在；normal 任务创建后进入 dispatcher，等待其到达终态
    let res = await request.get('/api/tasks')
    let tasks = await res.json()
    let task = tasks.find((t: any) => t.name === name)
    expect(task).toBeTruthy()
    for (let i = 0; i < 30; i++) {
      res = await request.get(`/api/tasks/${task.id}`)
      const cur = await res.json()
      if (['completed', 'failed', 'canceled'].includes(cur.status)) break
      await page.waitForTimeout(500)
    }
    // 终态任务重新扫描应返回 200（scan 接口覆盖）
    res = await request.post(`/api/tasks/${task.id}/scan`)
    expect(res.ok()).toBeTruthy()

    // 列表搜索
    await page.getByPlaceholder(/搜索/).fill(name)
    await expect(page.getByRole('link', { name })).toBeVisible()

    // 详情：分片列表 + 优先级修改
    await page.goto(`/#/task/${task.id}`)
    await expect(page.getByText(name).first()).toBeVisible()
    await expect(page.getByRole('heading', { name: 'Shard 列表' })).toBeVisible()

    // 优先级修改（PATCH）
    const prioSelect = page.locator('select').filter({ hasText: '默认' })
    await prioSelect.selectOption('1')
    await expect(prioSelect).toHaveValue('1')

    // 清理：删除任务
    confirm(page)
    await page.getByRole('button', { name: '删除' }).click()
    await expect(page.getByRole('heading', { name: '数据同步任务' })).toBeVisible()
  })
})

test.describe('清单上传（POST /api/tasks/{id}/paths-file）', () => {
  test('创建 manifest 任务并上传清单文件', async ({ page, request }) => {
    const name = `e2e-manifest-${ts().slice(-8)}`
    await page.goto('/#/sync/new')
    await page.getByPlaceholder('为该任务取一个名字').fill(name)

    const regionSelects = page.locator('select').filter({ hasText: '选择区域…' })
    await regionSelects.nth(0).selectOption('idc')
    const remoteSelects = page.locator('select').filter({ hasText: '选择存储路径…' })
    await remoteSelects.nth(0).selectOption('e2e-src')
    await regionSelects.nth(1).selectOption('idc')
    const remoteSelects2 = page.locator('select').filter({ hasText: '选择存储路径…' })
    await remoteSelects2.nth(1).selectOption('e2e-dst')

    // 文件筛选 → 指定清单 → 上传文件
    await page.getByRole('button', { name: '指定清单' }).click()
    await page.getByRole('button', { name: '上传文件' }).click()
    await page.locator('input[type=file]').setInputFiles({
      name: 'paths.txt',
      mimeType: 'text/plain',
      buffer: Buffer.from('file-1.txt\nfile-2.txt\n'),
    })

    await page.getByRole('button', { name: '新建同步任务' }).click()
    await expect(page.getByText('确认任务配置')).toBeVisible()
    await page.getByRole('button', { name: '确认创建' }).click()

    // 后端断言 manifest_mode 任务存在
    const res = await request.get('/api/tasks')
    const tasks = await res.json()
    const task = tasks.find((t: any) => t.name === name)
    expect(task).toBeTruthy()
    expect(task.status).toBe('importing')

    // 清理
    await request.delete(`/api/tasks/${task.id}`)
  })
})

test.describe('文件浏览器（GET /api/fs/list-files, /api/fs/list-dirs）', () => {
  test('创建任务时浏览远端文件', async ({ page }) => {
    await page.goto('/#/sync/new')
    const regionSelects = page.locator('select').filter({ hasText: '选择区域…' })
    await regionSelects.nth(0).selectOption('idc')
    const remoteSelects = page.locator('select').filter({ hasText: '选择存储路径…' })
    await remoteSelects.nth(0).selectOption('e2e-src')
    await page.getByRole('button', { name: '浏览' }).first().click()
    await expect(page.getByText('浏览源端')).toBeVisible()
    await expect(page.getByText('file-1.txt')).toBeVisible()
    await page.getByRole('button', { name: '关闭' }).click()
  })
})

test.describe('工作节点管理（GET/POST /api/workers/{id}/scheduling）', () => {
  test('工作节点列表展示并可恢复调度', async ({ page, request }) => {
    await page.goto('/#/workers')
    await expect(page.getByRole('heading', { name: '工作节点管理' })).toBeVisible()
    await expect(page.getByText('local-worker', { exact: true })).toBeVisible()

    // 确保可调度
    await request.post('/api/workers/local-worker/scheduling', { data: { disabled: false } })
    await page.reload()
    await expect(page.getByText('local-worker', { exact: true })).toBeVisible()
  })
})

test.describe('冲突页（GET /api/conflicts）', () => {
  test('冲突列表渲染（空态）', async ({ page, request }) => {
    await page.goto('/#/conflicts')
    await expect(page.getByRole('heading', { name: '冲突处理' })).toBeVisible()
    const res = await request.get('/api/conflicts')
    expect(res.ok()).toBeTruthy()
  })
})
