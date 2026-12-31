# 仪表盘验证

在本目录使用 Python 3.12 生成并检查面板。

```bash
python3 generate.py
python3 validate.py
git diff -- dashboards embedded
```

检查生成差异后，按 [导入说明](README.md) 在测试 Grafana 中验收。

1. 选择实际 Prometheus 数据源，确认 DataFlux 抓取目标的 up 为 1，且 cluster、namespace、job 与面板匹配。
2. 切换时间范围和副本，核对 Server RSS、HTTP 请求速率与原始查询。无流量时允许分位数为空。
3. 筛选 Worker，核对详情链接与 Server 对外地址一致。切换节点后确认资源曲线跟随筛选变化。
4. 选择任务和执行记录，检查任务链接、执行耗时及分片状态。
5. 按[内嵌监控说明](../../../docs/monitoring-embedding.md)验证管理员权限、数据源绑定和登录行为。

静态校验无法验证真实数据源连接、浏览器渲染或权限配置。
