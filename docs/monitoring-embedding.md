# DataFlux 内嵌监控

## 入口与访问边界

管理员可从「基础设施 → 监控」进入业务、Server、Worker 三个标签页；对应路由为 `/#/monitoring/business`、`/#/monitoring/server`、`/#/monitoring/workers`，`/#/monitoring` 默认打开业务页。普通用户不显示导航，直接访问路由也不创建 iframe；`GET /api/admin/monitoring` 在认证授权中间件和处理器中均要求管理员权限。关闭认证的本地开发模式沿用现有匿名管理员策略，不应作为生产访问控制方式。

页面一次只加载一个跨域 Grafana iframe，切换标签或点击「重新加载」会销毁旧 iframe。监控开关默认关闭，未启用时隐藏导航，直接访问显示未配置提示。配置通过 Server 运行时接口提供，不需要按环境重新构建前端，也不读取浏览器传入的环境、数据源或看板 URL。Grafana 域名应由部署管理员控制，前端没有反向代理、Grafana API Token 或数据源密码。

## 环境配置

本地部署默认使用原生监控，不需要嵌入 Grafana。详见[本地监控](local-development.md#本地监控)。

Server 支持 TOML `[monitoring]` 和下列环境变量，环境变量覆盖 TOML；配置修改后重启 Server 生效。

| 环境变量 | 示例 |
| --- | --- |
| `DATAFLUX_MONITORING_ENABLED` | `true` |
| `DATAFLUX_MONITORING_ENVIRONMENT` | `local` |
| `DATAFLUX_MONITORING_GRAFANA_URL` | `https://grafana.example.com` |
| `DATAFLUX_MONITORING_DATASOURCE_UID` | `dataflux-vm` |
| 数据源名称 | DataFlux-Prometheus |

启用时，Server 校验环境名非空且无首尾空格、数据源 UID 非空、Grafana 地址为无用户信息/查询串/fragment 的 HTTPS 基础地址。实际数据源 UID 应以当前 Grafana 实例为准。环境和 UID 的对应关系由部署 values 保证，不根据 DataFlux 请求 Host 或浏览器 URL 推断。当前看板内部导航采用根相对 `/d/` 链接；若未来将 Grafana 部署到子路径，除设置基础地址外，还需调整并验收这些内部链接。

禁用时只需设置 `DATAFLUX_MONITORING_ENABLED=false`，不影响原有指标采集、`9091/metrics`、Grafana 原版看板或独立访问。

## 看板交付

从 `deploy/monitoring/grafana/embedded/` 导入以下三个 JSON；标题以 `· Embedded` 区分原版，UID 分别为：

- `dataflux-overview-embed`
- `dataflux-server-health-embed`
- `dataflux-worker-resources-embed`

原版三个看板和 Home 不变。「在 Grafana 中打开」跳转对应原版，并携带当前环境的数据源 UID。嵌入版与原版使用相同指标查询、面板和布局，仅隐藏数据源筛选、移除顶部跨看板导航，并改写内嵌 Worker 选择/清空链接。任务和 Worker 的 DataFlux 详情链接仍在新标签打开。时间范围默认最近 6 小时，自动刷新默认关闭，可在看板内手动刷新或主动选择自动刷新周期；切换 DataFlux 标签时以默认时间和筛选重新加载，不同步各 iframe 的临时状态。

内嵌入口与看板内导航统一携带 `kiosk=1&hideLogo=1`，使用 Grafana 支持的参数隐藏 kiosk 模式的 sticky 品牌页脚，避免 `Powered by Grafana` 悬浮遮挡图表；不通过裁剪 iframe、注入跨域 CSS 或修改全站布局隐藏页脚。原版外部跳转不携带这两个参数。Grafana 版本必须支持 `hideLogo=1`，升级后需回归滚动及看板内导航。修改入口参数需发布 Server，修改内嵌导航链接需重新导入相应 `embedded/` JSON（或更新 provisioning 文件）。

所有 JSON 均由同一生成器维护：

```sh
python3 deploy/monitoring/grafana/generate.py
python3 deploy/monitoring/grafana/validate.py
```

结构校验检查三个嵌入 UID、隐藏数据源、关闭默认自动刷新、内部链接及与原版的查询/布局等价性。不得手工仅修改嵌入版查询造成分叉。

## Grafana 与浏览器要求

Grafana 及其入口必须允许 DataFlux 页面作为 frame 父页面；Grafana 的 `allow_embedding`、入口响应中的 `X-Frame-Options` / CSP `frame-ancestors` 需由平台管理员核对。若为入口补充 `frame-ancestors`，只允许需要的 DataFlux 域名，避免全域放开。DataFlux 自身若部署 CSP，也需允许配置的 Grafana 域名作为 `frame-src`。

沿用 Grafana 原有登录和 Folder/数据源权限策略，不为本功能开启匿名访问。iframe 允许脚本、表单和新窗口，但不允许直接导航 DataFlux 顶层窗口。登录重定向、浏览器 Cookie 限制或身份提供方禁止被嵌入时，应使用「在 Grafana 中打开」完成登录，再点击「重新加载」。不通过放宽全站 Cookie 或删除认证来绕过问题。

跨域限制使 DataFlux 无法读取 iframe 内部的登录状态、查询错误或图表数据；iframe `load` 仅表示页面加载事件，不代表认证通过或指标有效。页面提供加载等待、超时说明、重载和外部链接，不把 `load` 当作业务成功信号。出现 Dashboard not found 时先确认三份嵌入看板已导入；出现 N/A 时在原版看板核对数据源、时间范围和采集状态。

固定数据源和隐藏选择器只减少误操作，**不构成环境访问隔离**。能够直接访问 Grafana 的用户仍受其自身权限约束；DataFlux 的管理员权限不会自动授予或收紧 Grafana 权限，也不会保护已有匿名可读看板。若要求严格的跨环境数据隔离，必须在 Grafana / 数据源侧单独落实授权。

## 发布与验收

1. 在 Grafana 导入三份嵌入版 JSON，保留原版 UID；确认对应 Folder 的访问策略与现有看板一致。
2. 构建包含新前端资源的 Server 镜像；按环境设置四个变量。按部署环境设置上述变量；镜像升级和 Helm 发布仍需正常走发布流程。
3. 使用 管理员验证三个页签：只挂载一个 iframe，只显示所选环境的数据，数据源选择器不可见；业务任务类型/任务 ID、Worker Region/Worker、副本和时间范围仍可操作，Worker 清空筛选不跳回原版。
4. 核对数据源 UID 与部署配置一致；浏览器在 DataFlux 路由中附加数据源参数不能覆盖 Server 返回的配置。
5. 普通用户不可见入口，直接访问页面不能创建 iframe，配置接口返回拒绝；模拟未登录 Grafana 时可从新窗口登录并重载，不把登录页或错误页误判为采集成功。
6. 确认刷新浏览器后仍默认关闭自动刷新，任务/Worker 详情在新标签打开，原版 Grafana 看板和 `9091/metrics` 行为不变。

该功能不新增 Agent 协议、数据库迁移、指标采集任务或 Grafana 写入接口。浏览器查询负载与用户打开同一份原版看板相同；非当前标签不持续发起后台指标查询。
