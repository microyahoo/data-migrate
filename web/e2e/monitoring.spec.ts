import { test, expect, type Locator, type Page } from '@playwright/test'

async function mockMonitoring(page: Page, environment: 'east' | 'west', admin = true, enabled = true) {
  const uid = environment === 'east' ? 'dataflux-east-ds' : 'dataflux-west-ds'
  const dashboards = [
    { id: 'business', title: '业务监控', uid: 'dataflux-overview' },
    { id: 'server', title: 'Server 监控', uid: 'dataflux-server-health' },
    { id: 'workers', title: '工作节点监控', uid: 'dataflux-worker-resources' },
  ].map((dashboard) => ({
    id: dashboard.id, title: dashboard.title,
    embed_url: `https://grafana.example/d/${dashboard.uid}-embed?var-datasource=${uid}&kiosk=1&hideLogo=1&theme=light&refresh=`,
    external_url: `https://grafana.example/d/${dashboard.uid}?var-datasource=${uid}`,
  }))
  const serverMinute = Math.floor(Date.now()/60000)*60
  let configRequests = 0
  await page.route('**/api/**', async (route) => {
    const path = new URL(route.request().url()).pathname
    if (!path.startsWith('/api/')) {
      await route.continue()
    } else if (path === '/api/auth/me') {
      await route.fulfill({ json: { username: admin ? 'admin' : 'ordinary', is_admin: admin, capabilities: { 'task.list': true } } })
    } else if (path === '/api/admin/monitoring') {
      configRequests += 1
      await route.fulfill({ json: { enabled, environment, dashboards: enabled ? dashboards : [] } })
    } else if (path === '/api/admin/monitoring/window') {
      const range = new URL(route.request().url()).searchParams.get('range') || ''
      const spans: Record<string, number> = { '1h': 3600, '6h': 21600, '24h': 86400, '7d': 604800 }
      await route.fulfill({ json: { from: serverMinute - spans[range], to: serverMinute } })
    } else if (path === '/api/events') {
      await route.fulfill({ contentType: 'text/event-stream', body: 'event: connected\ndata: {}\n\n' })
    } else {
      await route.fulfill({ json: path === '/api/workers' ? [] : {} })
    }
  })
  await page.route('https://grafana.example/**', (route) => route.fulfill({
    contentType: 'text/html', body: `<html><body>Grafana fixture ${environment}</body></html>`,
  }))
  return { uid, serverMinute, configRequests: () => configRequests }
}

async function checkRefreshPosition(controls: Locator) {
  const range=controls.getByRole('combobox',{name:'时间范围'})
  const refresh=controls.getByRole('button',{name:/刷新/})
  await expect(refresh).toBeVisible()
  const box=(await controls.boundingBox())!
  const timeBox=(await range.boundingBox())!
  const refreshBox=(await refresh.boundingBox())!
  expect(refreshBox.x).toBeGreaterThan(timeBox.x+timeBox.width)
  expect(Math.abs(refreshBox.y+refreshBox.height/2-timeBox.y-timeBox.height/2)).toBeLessThan(3)
  expect(refreshBox.x+refreshBox.width).toBeCloseTo(box.x+box.width,0)
}

async function checkPinnedRange(page: Page) {
  const viewport=page.viewportSize()!
  await page.setViewportSize({width:760,height:460})
  const main=page.getByRole('main')
  const controls=main.locator('.dm-history > .dm-history-controls')
  const range=controls.getByRole('combobox',{name:'时间范围'})
  const refresh=controls.getByRole('button',{name:/刷新/})
  await expect(main.getByRole('button',{name:/刷新/})).toHaveCount(1)
  await main.evaluate(el=>{el.scrollTop=320})
  const top=(await main.boundingBox())!.y
  const checkPosition=async()=>{
    expect(await main.evaluate(el=>el.scrollTop)).toBeGreaterThan(150)
    expect((await controls.boundingBox())!.y).toBeCloseTo(top,0)
    await expect(range).toBeInViewport({ratio:1})
    await expect(refresh).toBeInViewport({ratio:1})
    await checkRefreshPosition(controls)
  }
  await checkPosition()
  await range.selectOption('6h')
  await expect(range).toHaveValue('6h')
  await checkPosition()
  await main.evaluate(el=>{el.scrollTop=0})
  await page.setViewportSize(viewport)
}

for (const environment of ['east', 'west'] as const) {
  test(`monitoring uses only the configured ${environment} dashboard`, async ({ page }) => {
    const setup = await mockMonitoring(page, environment)
    await page.goto('/static/#/monitoring?var-datasource=other')
    const frame = page.locator('iframe')
    await expect(page.getByRole('link', { name: '监控', exact: true })).toBeVisible()
    await expect(frame).toHaveCount(1)
    await expect(frame).toHaveAttribute('src', new RegExp(`dataflux-overview-embed\\?var-datasource=${setup.uid}`))
    await expect(frame).toHaveAttribute('src', /[?&]hideLogo=1(?:&|$)/)
    await expect(page.frameLocator('iframe').getByText(`Grafana fixture ${environment}`)).toBeVisible()
    await expect(page.getByRole('status')).toHaveCount(0)
    for (const [title, dashboard] of [['Server 监控', 'dataflux-server-health'], ['工作节点监控', 'dataflux-worker-resources']]) {
      await page.getByRole('link', { name: title, exact: true }).click()
      await expect(page.getByRole('link', { name: '监控', exact: true })).toHaveAttribute('aria-current', 'page')
      await expect(frame).toHaveCount(1)
      await expect(frame).toHaveAttribute('src', new RegExp(`${dashboard}-embed\\?var-datasource=${setup.uid}`))
      await expect(frame).toHaveAttribute('src', /[?&]hideLogo=1(?:&|$)/)
      await expect(page.getByRole('link', { name: '在 Grafana 中打开' })).toHaveAttribute('href', `https://grafana.example/d/${dashboard}?var-datasource=${setup.uid}`)
    }
    const previous = await frame.elementHandle()
    await page.getByRole('button', { name: '重新加载' }).click()
    await expect.poll(async () => previous!.evaluate((element) => element.isConnected)).toBe(false)
    await expect(frame).toHaveCount(1)
    expect(setup.configRequests()).toBe(1)
  })
}

test('ordinary users cannot mount monitoring or request its configuration', async ({ page }) => {
  const setup = await mockMonitoring(page, 'east', false)
  await page.goto('/static/#/monitoring/business')
  await expect(page.getByRole('alert')).toHaveText('仅管理员可查看监控。')
  await expect(page.getByRole('link', { name: '监控', exact: true })).toHaveCount(0)
  await expect(page.locator('iframe')).toHaveCount(0)
  expect(setup.configRequests()).toBe(0)
})

test('disabled monitoring has no navigation or iframe', async ({ page }) => {
  await mockMonitoring(page, 'east', true, false)
  await page.goto('/static/#/monitoring/server')
  await expect(page.getByText('当前环境尚未启用监控页面，请联系管理员配置。')).toBeVisible()
  await expect(page.getByRole('link', { name: '监控', exact: true })).toHaveCount(0)
  await expect(page.locator('iframe')).toHaveCount(0)
})

test('Worker detail keeps interface selection local to each history chart', async ({ page }) => {
  const { serverMinute } = await mockMonitoring(page, 'east')
  await page.clock.setFixedTime(new Date((serverMinute + 120) * 1000))
  await page.route('**/api/auth/me', route => route.fulfill({json:{username:'admin',is_admin:true,capabilities:{'worker.read':true,'task.list':true}}}))
  await page.route('**/api/workers/node-a', route=>route.fulfill({json:{id:'node-a',status:'online',region:'east',connection_state:'connected'}}))
  const panels = [
    {id:'network-bytes',title:'网卡收发流量',unit:'MiB/s'},
    {id:'network-packets',title:'网卡收发包速率',unit:'包/s'},
  ].map(panel => ({...panel,group:'网络接口',group_id:'net',network:true}))
  await page.route('**/api/admin/monitoring', route=>route.fulfill({json:{enabled:false,dashboards:[],worker_panels:panels}}))
  let manyInterfaces = false
  let eth0Attempts = 0
  let finishRangeLoad: () => void
  const rangeLoad = new Promise<void>(resolve => { finishRangeLoad = resolve })
  const requests: string[] = []
  await page.route('**/interfaces?**', route => {
    expect(new URL(route.request().url()).searchParams.get('to')).toBe(String(serverMinute))
    return route.fulfill({ json: { interfaces: ['eth0', 'eth1'], truncated: false } })
  })
  await page.route('**/history?**', async route => {
    const params = new URL(route.request().url()).searchParams
    expect(params.get('to')).toBe(String(serverMinute))
    const nic = params.get('nic')
    requests.push(params.get('panel') + '/' + (nic || 'all'))
    if (nic === 'eth0' && ++eth0Attempts === 1) {
      return route.fulfill({ status: 429, json: { error: '查询限流' } })
    }
    if (manyInterfaces && !nic && params.get('panel') === 'network-bytes') {
      return route.fulfill({ status: 422, json: { code: 'choose_worker_interface', error: '网卡数据量超限' } })
    }
    if (params.get('from') === String(serverMinute-86400)) await rangeLoad
    const series = [
      { name: 'eth0 · 接收', interface: 'eth0', values: [null, 0, 3, 8] },
      { name: 'eth1 · 接收', interface: 'eth1', values: [4, 5, null, 0] },
    ].filter(line => !nic || line.interface === nic)
    return route.fulfill({ json: { start: 1730000000, end: 1730000180, step: 60, points: 4, last_sample: 1730000170, series } })
  })
  await page.goto('/static/#/workers/node-a')
  await page.getByRole('link',{name:'监控',exact:true}).click()
  const first=page.getByRole('article').filter({has:page.getByRole('heading',{name:'网卡收发流量'})})
  const second=page.getByRole('article').filter({has:page.getByRole('heading',{name:'网卡收发包速率'})})
  await first.getByRole('combobox',{name:'网卡',exact:true}).selectOption('eth0')
  await expect.poll(() => eth0Attempts).toBe(2)
  await expect(first.getByRole('button',{name:'eth0 · 接收'})).toBeVisible()
  await expect(first.getByRole('button',{name:'eth1 · 接收'})).toHaveCount(0)
  await expect(second.getByRole('button',{name:'eth1 · 接收'})).toBeVisible()
  await page.getByRole('searchbox', { name: '查找指标' }).fill('网卡收发流量')
  const cardHeight = (await first.boundingBox())!.height
  await expect(first.getByRole('columnheader', { name: '采样点均值' })).toBeVisible()
  await expect(first.getByRole('columnheader', { name: '采样点峰值' })).toBeVisible()
  await first.getByRole('button',{name:'放大网卡收发流量'}).click()
  const dialog=page.getByRole('dialog')
  await expect(dialog).toBeVisible()
  const close=dialog.getByRole('button',{name:'关闭'})
  await expect(close).toHaveText('')
  await expect(close.locator('svg')).toBeVisible()
  expect((await first.boundingBox())!.height).toBeGreaterThanOrEqual(cardHeight - 1)
  await expect(dialog.getByRole('combobox',{name:'网卡',exact:true})).toHaveValue('eth0')
  await expect(first.getByRole('combobox',{name:'网卡',exact:true})).toHaveCount(1)
  await expect(dialog.getByText(/本次查询所有序列的最近有效采样时间/)).toBeVisible()
  const plot = dialog.getByRole('img', {name:'网卡收发流量'})
  await expect(plot.locator('rect')).toHaveCount(0)
  await plot.press('ArrowLeft') // First sample is missing.
  await expect(dialog.locator('output')).toHaveCount(0)
  await plot.press('ArrowRight')
  await expect(dialog.locator('output')).toContainText('eth0 · 接收 0 MiB/s')
  await expect(dialog.locator('output')).toContainText(/\d{2}:\d{2}:\d{2}/)
  expect(requests).toContain('network-bytes/eth0')
  const workerURL = page.url()
  const beforeRange = requests.length
  await checkRefreshPosition(dialog.locator('.dm-chart-time'))
  const dialogBox = await dialog.boundingBox()
  const plotBox = await plot.boundingBox()
  await dialog.getByRole('combobox',{name:'时间范围'}).selectOption('24h')
  await expect.poll(()=>requests.slice(beforeRange)).toEqual(['network-bytes/eth0'])
  try {
    await expect(dialog.getByRole('button',{name:'刷新中…'})).toBeVisible()
    expect(await dialog.boundingBox()).toEqual(dialogBox)
    expect(await plot.boundingBox()).toEqual(plotBox)
  } finally {
    finishRangeLoad!()
  }
  await expect(dialog.getByRole('button',{name:'↻ 刷新'})).toBeEnabled()
  expect(await plot.boundingBox()).toEqual(plotBox)
  await dialog.getByRole('button',{name:/刷新/}).click()
  await expect.poll(()=>requests.slice(beforeRange)).toEqual(['network-bytes/eth0','network-bytes/eth0'])
  await expect(page).toHaveURL(workerURL)
  await dialog.getByRole('combobox',{name:'网卡',exact:true}).selectOption('eth1')
  await close.click()
  await page.getByRole('combobox', { name: '时间范围' }).selectOption('6h')
  await page.getByRole('combobox', { name: '监控类型' }).selectOption('net')
  const detailTabs = page.getByRole('navigation', { name: '工作节点详情分页' })
  const activeTab = detailTabs.locator('a[aria-current="page"]')
  await expect(activeTab).toHaveText('监控')
  await expect(activeTab).toHaveCSS('border-bottom-width', '2px')
  const searchBefore = new URLSearchParams(page.url().split('?')[1])
  await detailTabs.getByRole('link', { name: '概览' }).click()
  await expect(activeTab).toHaveText('概览')
  await expect(activeTab).toHaveCSS('border-bottom-width', '2px')
  await detailTabs.getByRole('link', { name: '监控' }).click()
  expect(Object.fromEntries(new URLSearchParams(page.url().split('?')[1]))).toEqual(Object.fromEntries(searchBefore))
  await expect(page.getByRole('searchbox', { name: '查找指标' })).toHaveValue('网卡收发流量')
  await page.getByRole('searchbox', { name: '查找指标' }).fill('')
  requests.length = 0
  await page.reload()
  await expect(first.getByRole('combobox',{name:'网卡',exact:true})).toHaveValue('eth1')
  await expect(second.getByRole('combobox',{name:'网卡',exact:true})).toHaveValue('')
  await expect(first.getByRole('button', { name: 'eth1 · 接收' })).toBeVisible()
  await expect(first.locator('select option')).toHaveText(['全部', 'eth0', 'eth1'])
  expect(requests).toContain('network-bytes/eth1')
  expect(requests).not.toContain('network-bytes/all')
  manyInterfaces = true
  await page.goto('/static/#/workers/node-a?tab=monitoring&panel=net&range=6h')
  await expect(activeTab).toHaveText('监控')
  await expect(activeTab).toHaveCSS('color', 'rgb(184, 67, 42)')
  const type = page.getByRole('combobox', { name: '监控类型' })
  await expect(type).toHaveValue('net')
  await expect(first.getByText('网卡数据量超限，请选择一张网卡查看。')).toBeVisible()
  await expect(first.getByRole('button', { name: '重试' })).toHaveCount(0)
  await first.getByRole('combobox', { name: '网卡', exact: true }).selectOption('eth1')
  await expect(first.getByRole('button', { name: 'eth1 · 接收' })).toBeVisible()
  await page.goto('/static/#/workers/node-a?tab=monitoring&panel=unknown')
  await expect(type).toHaveValue('')
  await expect(second).toBeVisible()
  await type.selectOption('net')
  await expect(page).toHaveURL(/panel=net/)
  await page.clock.setFixedTime(new Date((serverMinute - 120) * 1000))
  await page.getByRole('combobox', { name: '时间范围' }).selectOption('custom')
  await expect(page).toHaveURL(new RegExp('to=' + serverMinute * 1000))
  await expect(second.getByRole('button', { name: 'eth1 · 接收' })).toBeVisible()


})

test('visible charts wait for a free query slot on load and refresh', async ({ page }) => {
  await mockMonitoring(page, 'east')
  await page.setViewportSize({ width: 1500, height: 2400 })
  await page.route('**/api/auth/me', route => route.fulfill({ json: { username: 'admin', is_admin: true, capabilities: { 'worker.read': true } } }))
  await page.route('**/api/workers/node-a', route => route.fulfill({ json: { id: 'node-a', status: 'online' } }))
  const panels = Array.from({ length: 6 }, (_, i) => ({ id: 'chart-' + i, title: '指标 ' + i, unit: '%', group: 'CPU', group_id: 'cpu' }))
  await page.route('**/api/admin/monitoring', route => route.fulfill({ json: { worker_panels: panels, dashboards: [] } }))
  let active = 0, peak = 0, total = 0
  let release = () => {}
  const held = new Promise<void>(resolve => { release = resolve })
  await page.route('**/history?**', async route => {
    active++
    total++
    peak = Math.max(peak, active)
    await held
    active--
    await route.fulfill({ json: { start: 1730000000, end: 1730000060, step: 60, points: 2, last_sample: 1730000060,
      series: [{ name: 'node-a', values: [0, 1] }] } })
  })
  await page.goto('/static/#/workers/node-a?tab=monitoring')
  try {
    await expect.poll(() => total).toBe(3)
    await expect(page.getByRole('article')).toHaveCount(6)
  } finally { release() }
  await expect(page.getByRole('table', { name: /指标 .*图例/ })).toHaveCount(6)
  await page.getByRole('button', { name: /刷新/ }).click()
  await expect.poll(() => total).toBe(12)
  expect(peak).toBe(3)
  await checkPinnedRange(page)
})

test('Worker history recovers from a backend failure and retains an expanded chart on window refresh failure', async ({ page }) => {
  await mockMonitoring(page, 'east')
  await page.clock.install()
  await page.route('**/api/auth/me', route => route.fulfill({ json: { username: 'admin', is_admin: true, capabilities: { 'worker.read': true } } }))
  await page.route('**/api/workers/node-a', route => route.fulfill({ json: { id: 'node-a', status: 'online' } }))
  const panels = ['cpu', 'load'].map(id => ({ id, title: id, group: '资源', group_id: 'resources', unit: '%' }))
  await page.route('**/api/admin/monitoring', route => route.fulfill({ json: { worker_panels: panels, dashboards: [] } }))
  let backendAvailable = false
  await page.route('**/history?**', route => backendAvailable
    ? route.fulfill({ json: { start: 60, end: 120, points: 2, step: 60, series: [{ name: 'node-a', values: [1, 2] }] } })
    : route.fulfill({ status: 502, json: { code: 'monitoring_probe_failed', error: '时序查询失败' } }))
  await page.goto('/static/#/workers/node-a?tab=monitoring')
  await expect(page.getByText('指标暂不可用', { exact: false })).toHaveCount(2)
  const hint = page.getByRole('alert').filter({ hasText: 'VictoriaMetrics' })
  await expect(hint).toHaveCount(1)
  backendAvailable = true
  await page.getByRole('button', { name: /刷新/ }).click()
  await expect(hint).toHaveCount(0)
  await page.getByRole('button', { name: '放大cpu' }).click()
  const dialog = page.getByRole('dialog')
  await expect(dialog.getByRole('table')).toBeVisible()

  await page.route('**/monitoring/window?**', route => route.fulfill({ status: 503, json: { error: '暂不可用' } }))
  await page.clock.fastForward(60000)
  await expect(dialog.getByRole('alert')).toContainText('仍显示上次加载的时间范围')
  await expect(dialog.getByRole('table')).toBeVisible()
  await page.unroute('**/monitoring/window?**')
  await page.clock.fastForward(60000)
  await expect(dialog.getByRole('alert')).toHaveCount(0)
  await expect(dialog.getByRole('table')).toBeVisible()
})

test('native service monitor keeps filters local, sorts routes, and preserves the selected series in fullscreen', async ({ page }) => {
  const {serverMinute} = await mockMonitoring(page, 'west')
  await page.clock.install()
  let availabilityFails = false
  let missingStats = false
  let memoryOnly = false
  let peakFails = true
  let partialZero = false
  const panels = [
    {id:'cpu', group:'运行时', group_id:'runtime', title:'CPU 使用率', unit:'%'},
    {id:'qps', group:'HTTP 请求', group_id:'http', title:'HTTP 请求吞吐', unit:'请求/s', filters:['route','request_kind']},
    {id:'api-peak', group:'HTTP 请求', group_id:'http', title:'API 并发请求数', unit:'个'},
  ]
  await page.route('**/api/admin/monitoring', route => route.fulfill({json:{enabled:false,dashboards:[],server_panels:panels}}))
  const requests: URL[] = []
  await page.route('**/api/admin/monitoring/server/**', route => {
    const url=new URL(route.request().url())
    requests.push(url)
    const q=url.searchParams
    switch(url.pathname.split('/').pop()){
      case 'availability':return availabilityFails ? route.fulfill({status:502,json:{error:'刷新失败'}}) :
        missingStats ? route.fulfill({json:{evaluated_at:serverMinute,values:{}}}) :
        route.fulfill({json:{primary:'test-a',evaluated_at:serverMinute,primary_expires_at:serverMinute+60,
          values:memoryOnly ? {memory:0,memory_time:serverMinute,sse:0} : {sse:8,cpu:0,cpu_time:serverMinute-160,memory:15,memory_time:serverMinute-90,redis:0,redis_time:serverMinute-50}}})
      case 'http':return route.fulfill({json:missingStats ? {covered_seconds:0} : partialZero ? {count:0,errors:0,qps:0,covered_seconds:60} : {count:100,errors:2,error_percent:2,p95:41,qps:0.2}})
      case 'options':return route.fulfill({json:q.get('dimension')==='route'?['/api/a','/api/b']:['api','stream']})
      case 'routes': {
        const routes=q.has('route')?[q.get('route')!]:Array.from({length:11},(_,i)=>'/api/route-'+i)
        const start=(Number(q.get('page'))-1)*10
        return route.fulfill({json:{total:routes.length,items:routes.slice(start,start+10).map(route=>({route,qps:1,p95:42,errors:0}))}})
      }
      case 'history':
        if(q.get('panel')==='api-peak') {
          if (missingStats) return route.fulfill({json:{series:[]}})
          return peakFails ? route.fulfill({status:502,json:{error:'峰值查询失败'}}) :
            route.fulfill({json:{peak:3,peak_time:serverMinute,start:serverMinute-60,end:serverMinute,step:60,points:2,series:[{name:'API 并发',values:[2,3]}]}})
        }
        return route.fulfill({json:{start:serverMinute-60,end:serverMinute,step:60,points:2,last_sample:null,
        series:[{name:'第一条',values:[1,2]},{name:'第二条',values:[2,1]}]}})
      default:throw new Error('unexpected service endpoint')
    }
  })
  await page.goto('/static/#/monitoring')
  await expect(page).toHaveURL(/monitoring\/server/)
  await expect(page.getByRole('link',{name:'服务监控'})).toBeVisible()
  const summary=page.getByRole('region',{name:'服务运行摘要'})
  await expect(summary).toContainText('2 次 / 100 次请求')
  const sseValue = summary.getByText('SSE 事件订阅连接数',{exact:true}).locator('+ dd')
  await expect(sseValue).toHaveText('8 个')
  await expect(summary.getByRole('button',{name:/放大/})).toHaveCount(0)
  await expect(summary).not.toContainText('普通 API 并发峰值')
  const httpGroup = page.getByRole('region',{name:'HTTP 请求',exact:true})
  const peakCard = httpGroup.getByRole('article').filter({has:page.getByRole('heading',{name:'API 并发请求数'})})
  await peakCard.scrollIntoViewIfNeeded()
  await expect(peakCard.getByRole('alert')).toBeVisible()
  await expect(summary).toContainText('41 ms')
  const countHTTP = () => requests.filter(u=>u.pathname.endsWith('/http')).length
  const countPeaks = () => requests.filter(u=>u.searchParams.get('panel')==='api-peak').length
  const initialHTTP = countHTTP()
  peakFails = false
  await peakCard.getByRole('button',{name:'重试'}).click()
  await expect(peakCard.getByRole('img',{name:'API 并发请求数'})).toBeVisible()
  const peakCalls = countPeaks()
  await peakCard.getByRole('button',{name:'放大API 并发请求数'}).click()
  await expect(page.getByRole('dialog').getByRole('img',{name:'API 并发请求数'})).toBeVisible()
  expect(countPeaks()).toBe(peakCalls)
  expect(countHTTP()).toBe(initialHTTP)
  const peakDialog = page.getByRole('dialog')
  await peakDialog.getByRole('combobox',{name:'时间范围'}).selectOption('6h')
  await expect.poll(()=>requests.some(u=>u.searchParams.get('panel')==='api-peak' && u.searchParams.get('from')===String(serverMinute-21600))).toBe(true)
  await peakDialog.getByRole('button',{name:/刷新/}).click()
  await expect.poll(countPeaks).toBe(peakCalls+2)
  expect(countHTTP()).toBe(initialHTTP)
  await page.getByRole('dialog').getByRole('button',{name:'关闭'}).click()
  await expect(summary).toContainText('test-a')
  await expect(summary).not.toContainText('数据库与缓存连通性')
  const widths = await summary.locator('dl > div:visible').evaluateAll(cells => cells.map(c => c.getBoundingClientRect().width))
  expect(widths).toHaveLength(7)
  expect(Math.max(...widths)-Math.min(...widths)).toBeLessThan(1)
  await expect(page.locator('iframe')).toHaveCount(0)
  await page.getByRole('combobox',{name:'时间范围'}).selectOption('custom')
  await expect(page.getByLabel('开始时间')).toBeVisible()
  await page.getByRole('combobox',{name:'监控类型'}).selectOption('http')
  const chart=page.getByRole('article').filter({has:page.getByRole('heading',{name:'HTTP 请求吞吐'})})
  await chart.scrollIntoViewIfNeeded()
  const plot=chart.getByRole('img')
  await plot.hover({position:{x:50,y:50}})
  const readings=chart.locator('output')
  await expect(readings.locator('strong')).toHaveText(['1','2'])
  const box=(await plot.boundingBox())!
  expect((await readings.boundingBox())!.x).toBeGreaterThan(box.x+box.width/2)
  await plot.hover({position:{x:box.width-15,y:50}})
  await expect(readings.locator('strong')).toHaveText(['2','1'])
  expect((await readings.boundingBox())!.x).toBeLessThan(box.x+box.width/2)
  await chart.getByRole('combobox',{name:'HTTP 路由',exact:true}).selectOption('/api/b')
  await expect.poll(()=>requests.some(u=>u.searchParams.get('panel')==='qps' && u.searchParams.get('route')==='/api/b')).toBe(true)
  await chart.getByRole('button',{name:'第一条'}).click()
  await chart.getByRole('button',{name:'放大HTTP 请求吞吐'}).click()
  const dialog=page.getByRole('dialog')
  await expect(dialog.getByRole('button',{name:'第一条'})).toHaveAttribute('aria-pressed','true')
  const originalURL=page.url(), startRequests=requests.length
  await checkRefreshPosition(dialog.locator('.dm-chart-time'))
  await dialog.getByLabel('开始时间').fill(new Date((serverMinute+8*3600-900)*1000).toISOString().slice(0,16))
  await dialog.getByRole('button',{name:'应用（北京时间）'}).click()
  await expect.poll(()=>requests.slice(startRequests).some(u=>u.searchParams.get('panel')==='qps' && u.searchParams.get('from')===String(serverMinute-900))).toBe(true)
  await dialog.getByRole('button',{name:/刷新/}).click()
  await expect.poll(()=>requests.slice(startRequests).filter(u=>u.searchParams.get('panel')==='qps').length).toBe(2)
  expect(requests.slice(startRequests).every(u=>u.pathname.endsWith('/options') || u.searchParams.get('panel')==='qps')).toBe(true)
  await expect(page).toHaveURL(originalURL)
  await dialog.getByRole('button',{name:'关闭'}).click()
  const table=page.getByRole('article').filter({has:page.getByRole('heading',{name:'HTTP 路由统计'})})
  await table.scrollIntoViewIfNeeded()
  await table.getByRole('button',{name:'下一页'}).click()
  await expect(table.getByRole('rowheader',{name:'/api/route-10',exact:true})).toBeVisible()
  await expect(table.getByRole('button',{name:'下一页'})).toBeDisabled()
  await table.getByRole('button',{name:'按 QPS 降序排列'}).click()
  await expect.poll(()=>requests.some(u=>u.pathname.endsWith('/routes') && u.searchParams.get('sort')==='qps' && u.searchParams.get('order')==='desc')).toBe(true)
  await expect(table.getByRole('rowheader',{name:'/api/route-0',exact:true})).toBeVisible()
  await table.getByRole('combobox',{name:'HTTP 路由',exact:true}).selectOption('/api/a')
  await expect.poll(()=>requests.some(u=>u.pathname.endsWith('/routes') && u.searchParams.get('route')==='/api/a')).toBe(true)
  const refresh = page.locator('.dm-history > .dm-history-controls').getByRole('button',{name:/刷新/})
  const summaryValue=(label:string)=>summary.getByText(label,{exact:true}).locator('+ dd')
  await expect(summary).not.toContainText(/\d{2}:\d{2}:\d{2}/)
  missingStats=true
  await refresh.click()
  await expect(summary).toContainText('尚未确认')
  await expect(summaryValue('CPU 使用率')).toHaveText('0%')
  await expect(summaryValue('内存使用率')).toHaveText('15%')
  await expect(summaryValue('平均 QPS')).toHaveText('0.2')
  await expect(summaryValue('HTTP 5xx')).toHaveText('2%')
  await expect(summaryValue('请求延迟 P95')).toHaveText('41 ms')
  await expect(sseValue).toHaveText('8 个')
  missingStats=false
  memoryOnly=true
  await refresh.click()
  await expect(summaryValue('内存使用率')).toHaveText('0%')
  await expect(sseValue).toHaveText('0 个')
  memoryOnly=false
  partialZero=true
  await refresh.click()
  await expect(summary.getByText('无请求',{exact:true})).toHaveCount(2)
  await expect(summary).not.toContainText(/所选时段|部分时段有采样/)
  expect(requests.filter(u=>u.pathname.endsWith('/http')).every(u=>!u.searchParams.has('route'))).toBe(true)
  await expect(chart.getByRole('combobox',{name:'HTTP 路由',exact:true})).toHaveValue('/api/b')
  await expect(summaryValue('CPU 使用率')).toHaveText('0%')
  const positions = () => summary.locator('dl').evaluate(grid => {
    const origin = grid.getBoundingClientRect()
    return Array.from(grid.querySelectorAll('dt'), label => {
      const rect = label.getBoundingClientRect()
      return [rect.left - origin.left, rect.top - origin.top]
    })
  })
  const originalPositions = await positions()
  availabilityFails=true
  await page.clock.fastForward(21000)
  await expect(summaryValue('CPU 使用率')).toHaveText('0%')
  await expect(summaryValue('内存使用率')).toHaveText('15%')
  expect(await positions()).toEqual(originalPositions)
  await page.clock.fastForward(71000)
  await expect(summaryValue('内存使用率')).toHaveText('15%')
  await expect(summary).toContainText('尚未确认')
  expect(await positions()).toEqual(originalPositions)
  availabilityFails=false
  await refresh.click()
  await expect(summaryValue('CPU 使用率')).toHaveText('0%')
  await expect(summaryValue('内存使用率')).toHaveText('15%')
  expect(await positions()).toEqual(originalPositions)
})

test('HTTP error tooltips show the routes at the hovered point without querying again', async ({page}) => {
  const {serverMinute} = await mockMonitoring(page,'east')
  const panels = ['5xx','4xx'].map(id=>({id,group:'HTTP 请求',group_id:'http',title:id+' 错误率',unit:'%',filters:['route','request_kind']}))
  await page.route('**/api/admin/monitoring',route=>route.fulfill({json:{enabled:false,dashboards:[],server_panels:panels}}))
  let historyRequests=0
  await page.route('**/api/admin/monitoring/server/**',route=>{
    const url=new URL(route.request().url())
    switch(url.pathname.split('/').pop()) {
      case 'availability':return route.fulfill({json:{evaluated_at:serverMinute,values:{}}})
      case 'options':return route.fulfill({json:[]})
      case 'routes':return route.fulfill({json:{items:[],total:0}})
      case 'history': {
        historyRequests++
        const id=url.searchParams.get('panel')
        const items=Array.from({length:5},(_,i)=>({route:'/api/'+id+'/'+i,count:5-i}))
        return route.fulfill({json:{start:serverMinute-120,end:serverMinute,step:60,points:3,
          series:[{name:id+' 错误率',values:[0,12,1]}],
          error_routes:{1:{total:7,items},2:{total:1,items:[{route:'/api/last',count:1}]}}}})
      }
      default:return route.fulfill({json:{}})
    }
  })
  await page.goto('/static/#/monitoring/server')
  for (const panel of panels) {
    const card=page.getByRole('article').filter({has:page.getByRole('heading',{name:panel.title})})
    const plot=card.getByRole('img')
    await expect(plot).toBeVisible()
    const before=historyRequests
    await plot.hover()
    const tooltip=card.locator('output')
    await expect(tooltip).toContainText('12 %')
    await expect(tooltip).toContainText('近 15 分钟')
    await expect(tooltip).toContainText('前 5 / 共 7 条')
    await expect(tooltip.locator('.dm-reading-errors .dm-reading-row').first()).toContainText('/api/'+panel.id+'/0')
    await expect(tooltip).toContainText('5 次')
    await plot.hover({position:{x:45,y:60}})
    await expect(tooltip).toContainText('0 %')
    await expect(tooltip).not.toContainText('错误路由')
    expect(historyRequests).toBe(before)
    await card.getByRole('button',{name:'放大'+panel.title}).click()
    const dialog=page.getByRole('dialog')
    const large=dialog.getByRole('img')
    await large.hover()
    await expect(dialog.locator('output')).toContainText('/api/'+panel.id+'/0')
    await large.press('ArrowRight')
    await expect(dialog.locator('output')).toContainText('/api/last')
    await expect(dialog.locator('output')).not.toContainText('共 7 条')
    await dialog.getByRole('button',{name:'关闭'}).click()
  }
})

test('service auto-refresh updates data in place without clearing charts or resetting the routes page', async ({page}) => {
  const {serverMinute}=await mockMonitoring(page,'east')
  await page.clock.install()
  let end=serverMinute
  let start!:()=>void
  const initial=new Promise<void>(resolve=>{start=resolve})
  let release!:()=>void
  const pending=new Promise<void>(resolve=>{release=resolve})
  let refreshing=false
  await page.route('**/api/admin/monitoring',route=>route.fulfill({json:{server_panels:[
    {id:'qps',group_id:'http',group:'HTTP 请求',title:'HTTP 请求吞吐',unit:'请求/s',filters:['route']},
  ]}}))
  await page.route('**/api/admin/monitoring/window?**',async route=>{
    await initial
    await route.fulfill({json:{from:end-3600,to:end}})
  })
  await page.route('**/api/admin/monitoring/server/**',async route=>{
    const url=new URL(route.request().url())
    const q=url.searchParams
    await initial
    const updated=Number(q.get('to'))>serverMinute
    if (updated) {
      refreshing=true
      await pending
    }
    switch(url.pathname.split('/').pop()){
      case 'availability':return route.fulfill({json:{values:{cpu:2,cpu_time:end,memory:3,memory_time:end}}})
      case 'http':return route.fulfill({json:{qps:updated?20:10,p95:41,count:1,error_percent:0,errors:0}})
      case 'options':return route.fulfill({json:['/api/test']})
      case 'routes':return route.fulfill({json:{total:11,partial:true,items:[{route:'/page/'+q.get('page'),qps:updated?20:10}]}})
      case 'history':return route.fulfill({json:q.get('panel')==='api-peak'?{series:[]}:
        {start:end-60,end,step:60,points:2,series:[{name:'吞吐',values:[10,updated?20:10]}]}})
    }
  })
  await page.goto('/static/#/monitoring/server')
  const summary=page.getByRole('region',{name:'服务运行摘要'})
  const cells=summary.locator('dl > div:visible')
  await expect(cells).toHaveCount(7)
  await expect(cells.locator('dt')).toHaveText(['当前主副本','CPU 使用率','内存使用率','平均 QPS','HTTP 5xx','请求延迟 P95','SSE 事件订阅连接数'])
  expect(await cells.evaluateAll(nodes=>nodes.map(n=>n.innerText.trim()))).toEqual(await cells.locator('dt').allInnerTexts())
  const widths=await cells.evaluateAll(nodes=>nodes.map(n=>n.getBoundingClientRect().width))
  start()
  await expect(summary.getByText('CPU 使用率').locator('+ dd')).toHaveText('2%')
  await expect(summary.getByText('平均 QPS').locator('+ dd')).toHaveText('10')
  await expect(cells).toHaveCount(7)
  expect(await cells.evaluateAll(nodes=>nodes.map(n=>n.getBoundingClientRect().width))).toEqual(widths)
  const chart=page.getByRole('img',{name:'HTTP 请求吞吐'})
  const line=page.getByRole('button',{name:'吞吐',exact:true})
  const table=page.getByRole('table',{name:'HTTP 路由统计'})
  await line.click()
  await page.getByRole('button',{name:'下一页'}).click()
  await expect(table).toContainText('/page/2')
  const svg=await chart.elementHandle()
  const rows=await table.elementHandle()
  const before=await summary.boundingBox()
  end+=60
  await page.clock.fastForward(61000)
  await expect.poll(()=>refreshing).toBe(true)
  await expect(page.getByText(/正在读取/)).toHaveCount(0)
  await expect(cells).toHaveCount(7)
  await expect(table).toContainText('/page/2')
  await expect(line).toHaveAttribute('aria-pressed','true')
  expect(await summary.boundingBox()).toEqual(before)
  release()
  await expect(table).toContainText('/page/2')
  await expect(table).toContainText('20')
  await expect(page.getByRole('table',{name:'HTTP 请求吞吐图例'})).toContainText('20')
  await expect(summary.getByText('平均 QPS').locator('+ dd')).toHaveText('20')
  await expect(cells).toHaveCount(7)
  await expect(cells.last().getByRole('button')).toHaveCount(0)
  expect(await svg!.evaluate(node=>node.isConnected)).toBe(true)
  expect(await rows!.evaluate(node=>node.isConnected)).toBe(true)
  expect(await summary.boundingBox()).toEqual(before)
  await checkPinnedRange(page)
})

test('task monitoring binds four charts to one execution and keeps filters scoped to shard attempts', async ({page})=>{
  const {serverMinute: end}=await mockMonitoring(page,'east',false)
  const id='task-monitor', start=end-600
  const requests:URLSearchParams[]=[]
  await page.route('**/api/tasks/task-monitor',r=>r.fulfill({json:{
    id,name:'归档',status:'completed',task_type:'sync',owner:'ordinary',monitoring_enabled:true,created_at:new Date(start*1000).toISOString()
  }}))
  await page.route('**/api/tasks/task-monitor/monitoring?**',r=>{
    const q=new URL(r.request().url()).searchParams
    requests.push(q)
    const old=q.get('execution')==='older', finish=old?start:end
    switch(q.get('view')){
      case 'window':return r.fulfill({json:{run:{id:old?'older':'current',number:old?1:2,started:new Date((finish-600)*1000).toISOString(),finished:new Date(finish*1000).toISOString()},from:finish-600,to:finish,now:end}})
      case 'runs':return r.fulfill({json:{items:[{id:'older',started:new Date((start-600)*1000).toISOString()}],more:false}})
      case 'events':return r.fulfill({json:{items:[{at:new Date(start*1000).toISOString(),attempt:'retry',worker:'w2',shard:'s1',kind:'assigned'}],more:false}})
      case 'attempts':{
        const items=[{attempt:'first',worker:'w1',shard:'s1'},{attempt:'retry',worker:'w2',shard:'s1'}].filter(a=>!q.get('worker')||a.worker===q.get('worker'))
        return r.fulfill({json:{items:q.get('dimension')==='shard_id'?items.slice(0,1):items,total:q.get('dimension')==='shard_id'?1:items.length}})
      }
      case 'history':return r.fulfill({json:{start:finish-600,end:finish,step:300,points:3,last_sample:null,series:(q.getAll('attempt').length?q.getAll('attempt'):['任务']).map(name=>({name,values:[0,null,2]}))}})
      default:throw new Error('unexpected task monitor view')
    }
  })
  await page.goto('/static/#/task/'+id)
  const tabs=page.getByRole('navigation',{name:'任务详情分页'})
  await expect(tabs).toBeVisible()
  expect(requests).toHaveLength(0)
  await tabs.getByRole('link',{name:'监控'}).click()
  const main=page.getByRole('region',{name:'任务监控'})
  await expect(main).toContainText('第 2 次执行')
  for(const title of ['任务传输速度','任务累计传输','分片传输速度','分片累计传输']){
    await expect(main.getByRole('img',{name:title,exact:true})).toBeVisible()
  }
  await main.getByRole('combobox',{name:'工作节点',exact:true}).selectOption('w2')
  await expect.poll(()=>requests.some(q=>q.get('panel')==='shard-speed'&&q.getAll('attempt').join()==='retry')).toBe(true)
  await main.getByRole('button',{name:'放大分片累计传输'}).click()
  const taskDialog=page.getByRole('dialog')
  await expect(taskDialog.getByRole('img')).toBeVisible()
  const beforeLocal=requests.length, taskURL=page.url()
  await taskDialog.getByRole('combobox',{name:'时间范围'}).selectOption('custom')
  await checkRefreshPosition(taskDialog.locator('.dm-chart-time'))
  await taskDialog.getByLabel('开始时间').fill(new Date((end+8*3600-300)*1000).toISOString().slice(0,16))
  await taskDialog.getByRole('button',{name:'应用（北京时间）'}).click()
  await expect.poll(()=>requests.slice(beforeLocal).some(q=>q.get('panel')==='shard-bytes' && q.get('from')===String(end-300) && q.get('attempt')==='retry')).toBe(true)
  await taskDialog.getByRole('button',{name:/刷新/}).click()
  await expect.poll(()=>requests.slice(beforeLocal).filter(q=>q.get('panel')==='shard-bytes').length).toBe(2)
  expect(requests.slice(beforeLocal).every(q=>q.get('view')==='attempts' || q.get('panel')==='shard-bytes')).toBe(true)
  await expect(page).toHaveURL(taskURL)
  await taskDialog.getByRole('button',{name:'关闭'}).click()
  await checkPinnedRange(page)
  await main.getByRole('combobox',{name:'执行',exact:true}).selectOption('older')
  await expect(main).toContainText('第 1 次执行')
  await expect.poll(()=>requests.some(q=>q.get('execution')==='older'&&q.get('to')===String(start)&&q.get('panel')==='task-speed')).toBe(true)
  const refresh = page.locator('.dm-history > .dm-history-controls').getByRole('button',{name:/刷新/})
  const beforeRefresh = requests.length
  await refresh.click()
  await expect.poll(()=>requests.slice(beforeRefresh).some(q=>q.get('view')==='window'&&q.get('execution')==='older')).toBe(true)
  await expect(main.getByRole('combobox',{name:'执行',exact:true})).toHaveValue('older')
  await tabs.getByRole('link',{name:'概览'}).click()
  await expect(main).toHaveCount(0)
})

test('short task shows final bytes and events before the late scrape arrives', async ({page})=>{
  await page.clock.install()
  const {serverMinute:end}=await mockMonitoring(page,'east',false)
  let reads=0, refresh=true
  await page.route('**/api/tasks/short',r=>r.fulfill({json:{
    id:'short',name:'小文件',status:'completed',task_type:'sync',bytes_done:4096,monitoring_enabled:true,
    created_at:new Date((end-10)*1000).toISOString(),
  }}))
  await page.route('**/api/tasks/short/monitoring?**',r=>{
    const q=new URL(r.request().url()).searchParams
    const from=end-10, to=Number(q.get('to'))
    switch(q.get('view')){
      case 'window':{
        reads++
        return r.fulfill({json:{run:{id:'one',current:true,final_bytes:2048,started:new Date(from*1000).toISOString(),finished:new Date(end*1000).toISOString()},
          from,to:refresh?end:end+30,now:refresh?end:end+60,refresh}})
      }
      case 'history':return r.fulfill({json:{start:from,end:to,step:60,points:2,
        series:to>end?[{name:'任务',values:[null,1]}]:[]}})
      case 'events':return r.fulfill({json:{items:[{at:new Date(end*1000).toISOString(),attempt:'a',worker:'w',shard:'s',kind:'succeeded'}]}})
      default:return r.fulfill({json:{items:[],total:0}})
    }
  })
  await page.goto('/static/#/task/short?tab=monitoring')
  const main=page.getByRole('region',{name:'任务监控'})
  await expect(main).toContainText('最终传输量 2.0 KiB')
  await expect(main.getByRole('cell',{name:'成功'})).toBeVisible()
  await expect(main.getByRole('img')).toHaveCount(0)
  refresh=false
  const initial=reads
  await page.clock.fastForward(61000)
  await expect(main.getByRole('img',{name:'任务累计传输',exact:true})).toBeVisible()
  await page.clock.fastForward(61000)
  expect(reads).toBe(initial+1)
})

test('shared monitor follows final bytes across completion and rerun without task updates', async ({page})=>{
  await page.clock.install()
  const {serverMinute:now}=await mockMonitoring(page,'east',false)
  let run='first', completed=false
  await page.route('**/api/tasks/shared-run*',r=>r.fulfill({json:{
    id:'shared-run',name:'共享传输',status:'running',task_type:'sync',owner:'another',read_only:true,
    monitoring_enabled:true,created_at:new Date((now-120)*1000).toISOString()
  }}))
  await page.route('**/api/tasks/shared-run/monitoring?**',r=>{
    const q=new URL(r.request().url()).searchParams
    if(q.get('share')!=='example')return r.fulfill({status:403})
    if(q.get('view')!=='window')return r.fulfill({json:{items:[],total:0,series:[]}})
    return r.fulfill({json:{run:{id:run,current:true,started:new Date((now-60)*1000).toISOString(),
      ...(completed?{finished:new Date(now*1000).toISOString(),final_bytes:run==='first'?2048:0}:{})},
      from:now-60,to:now,now,refresh:!completed}})
  })
  await page.goto('/static/#/task/shared-run?share=example&tab=monitoring')
  const main=page.getByRole('region',{name:'任务监控'})
  await expect(main).toContainText('运行耗时')
  await expect(main).not.toContainText('最终传输量')
  completed=true
  await page.clock.fastForward(61000)
  await expect(main).toContainText('最终传输量 2.0 KiB')
  run='second'
  completed=false
  await page.getByRole('button',{name:/刷新/}).click()
  await expect(main).not.toContainText('最终传输量')
  completed=true
  await page.clock.fastForward(61000)
  await expect(main).toContainText('最终传输量 0 B')
})

test('expanded shard chart retains page two when the running task advances and pages independently', async ({page})=>{
  await page.clock.install()
  const {serverMinute}=await mockMonitoring(page,'east',false)
  const start=serverMinute-7200
  let end=serverMinute
  const queries:URLSearchParams[]=[]
  const attempts=Array.from({length:7},(_,i)=>({attempt:'attempt-'+(i+1),shard:'s'+i,worker:'w'}))
  await page.route('**/api/tasks/rolling',r=>r.fulfill({json:{
    id:'rolling',name:'传输',status:'running',task_type:'sync',owner:'ordinary',monitoring_enabled:true,created_at:new Date(start*1000).toISOString()
  }}))
  await page.route('**/api/tasks/rolling/monitoring?**',r=>{
    const q=new URL(r.request().url()).searchParams
    switch(q.get('view')){
      case 'window':return r.fulfill({json:{run:{id:'current',started:new Date(start*1000).toISOString()},from:q.get('range')==='1h'?end-3600:start,to:end,now:end}})
      case 'attempts':{
        const offset=(Number(q.get('page'))-1)*6
        const matches=Number(q.get('from'))>end-3600?attempts.slice(0,1):attempts
        return r.fulfill({json:{items:q.has('dimension')?[]:matches.slice(offset,offset+6),total:matches.length}})
      }
      case 'history':{
        queries.push(q)
        const from=Number(q.get('from')),to=Number(q.get('to'))
        return r.fulfill({json:{start:from,end:to,step:to-from,points:2,series:q.getAll('attempt').map(name=>({name,values:[1,2]}))}})
      }
      default:return r.fulfill({json:{items:[],more:false}})
    }
  })
  await page.goto('/static/#/task/rolling?tab=monitoring')
  const legend=page.getByRole('table',{name:'分片传输速度图例'})
  await page.getByRole('button',{name:'下一页'}).click()
  await expect(legend).toContainText('attempt-7')
  await page.getByRole('button',{name:'放大分片传输速度'}).click()
  const dialog=page.getByRole('dialog')
  await expect(dialog).toContainText('attempt-7')
  end+=60
  await page.clock.fastForward(61000)
  await expect.poll(()=>queries.some(q=>q.get('panel')==='shard-bytes' && q.get('to')===String(end))).toBe(true)
  await expect(dialog).toContainText('第 2 页')
  await expect(dialog).toContainText('attempt-7')
  await dialog.getByRole('combobox',{name:'时间范围'}).selectOption('1h')
  await expect.poll(()=>queries.some(q=>q.get('from')===String(end-3600) && q.get('attempt')==='attempt-7')).toBe(true)
  await dialog.getByRole('button',{name:'上一页'}).click()
  await expect(dialog).toContainText('attempt-1')
  await dialog.getByRole('button',{name:'关闭'}).click()
  await expect(legend).toContainText('attempt-7')
  await page.getByRole('button',{name:'放大分片传输速度'}).click()
  await expect(dialog).toContainText('attempt-7')
  await dialog.getByRole('combobox',{name:'时间范围'}).selectOption('custom')
  await dialog.getByLabel('开始时间').fill(new Date((end+8*3600-600)*1000).toISOString().slice(0,16))
  await dialog.getByRole('button',{name:'应用（北京时间）'}).click()
  await expect(dialog).toContainText('attempt-1')
  await expect(dialog.getByRole('button',{name:'上一页'})).toHaveCount(0)
})

test('business bookmarks open the task monitor or task list', async ({page}) => {
  const {serverMinute:now}=await mockMonitoring(page,'east')
  await page.route('**/api/admin/monitoring',r=>r.fulfill({json:{enabled:false,task_enabled:true,dashboards:[]}}))
  await page.route('**/api/tasks/bookmark*',r=>r.fulfill({json:{
    id:'bookmark',name:'书签任务',task_type:'sync',status:'completed',monitoring_enabled:true,created_at:new Date(now*1000).toISOString()
  }}))
  await page.route('**/api/tasks/bookmark/monitoring?**',r=>{
    return r.fulfill({json:new URL(r.request().url()).searchParams.get('view')==='runs'?{items:[],more:false}:{run:null,from:0,to:0,now}})
  })
  await page.goto('/static/#/monitoring/business?task_id=bookmark&range=6h')
  await expect(page.getByRole('region',{name:'任务监控'})).toContainText('本次执行暂无观测记录')
  await expect(page.getByRole('combobox',{name:'时间范围'})).toHaveValue('6h')
  await page.goto('/static/#/monitoring/business')
  await expect(page).toHaveURL(/#\/tasks$/)
})

test('public and shared task readers can open monitoring with the same access as the overview', async ({page})=>{
  const {serverMinute:now}=await mockMonitoring(page,'east',false)
  const queries:URLSearchParams[]=[]
  await page.route('**/api/tasks/readonly*',r=>r.fulfill({json:{
    id:'readonly',name:'只读任务',task_type:'sync',status:'completed',owner:'another',read_only:true,
    monitoring_enabled:true,created_at:new Date((now-600)*1000).toISOString()
  }}))
  await page.route('**/api/tasks/readonly/monitoring?**',r=>{
    const q=new URL(r.request().url()).searchParams
    queries.push(q)
    switch(q.get('view')){
      case 'window':return r.fulfill({json:{run:{id:'current',finished:new Date(now*1000).toISOString()},from:now-600,to:now,now}})
      case 'attempts':return r.fulfill({json:{items:[{attempt:'one',worker:'w',shard:'s'}],total:1}})
      case 'history':return r.fulfill({json:{start:now-600,end:now,step:600,points:2,series:[{name:'传输',values:[1,2]}]}})
      default:return r.fulfill({json:{items:[],more:false}})
    }
  })
  const tabs=page.getByRole('navigation',{name:'任务详情分页'})
  await page.goto('/static/#/task/readonly')
  await tabs.getByRole('link',{name:'监控'}).click()
  await expect(page.getByRole('img',{name:'分片累计传输'})).toBeVisible()
  expect(queries.every(q=>!q.has('share'))).toBe(true)
  const before=queries.length
  await page.goto('/static/#/task/readonly?share=example&tab=monitoring')
  await expect.poll(()=>new Set(queries.slice(before).map(q=>q.get('view'))).size).toBe(5)
  await page.getByRole('button',{name:'放大分片累计传输'}).click()
  const dialog=page.getByRole('dialog')
  await dialog.getByRole('combobox',{name:'时间范围'}).selectOption('1h')
  await expect.poll(()=>queries.slice(before).some(q=>q.get('range')==='1h')).toBe(true)
  await dialog.getByRole('button',{name:'关闭'}).click()
  expect(queries.slice(before).every(q=>q.get('share')==='example')).toBe(true)
  await tabs.getByRole('link',{name:'概览'}).click()
  await expect(page).toHaveURL(/#\/task\/readonly\?share=example$/)
  await expect(tabs.getByRole('link',{name:'监控'})).toHaveAttribute('href',/share=example&tab=monitoring/)
})
