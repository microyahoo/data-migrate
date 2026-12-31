# DataFlux 告警规则

告警语义、阈值、恢复条件与接入验收见 [告警设计](../../../docs/alerting.md)，各条规则见 [规则目录](CATALOG.md)。平台接入后评估规则并发送通知。

## 文件与环境

| 文件 | 内容 | 启用边界 |
| --- | --- | --- |
| `rules/core.yaml` | 核心规则，含警告／严重升级 | 每集群一个数据源，同一份规则可绑多个数据源，完成通知验收后启用 |
| `rules/optional.yaml` | 增强诊断规则 | 核对依赖、指标覆盖和业务基线后按需选择 |
| `rules/drmlp.yaml` | 1 条 drmlp 用户专属规则（任务运行超30分钟提醒），独立于 generate.py 生成链 | 确认 owner 匹配后启用 |
| `generate.py` | 表达式与目录的唯一维护源 | Python 3.8+，仅标准库 |
| `tests/generate.py` / `tests/alerts.test.yaml` | 回归场景生成器／promtool 测试 | 覆盖缺失、主备、有效性、去重、任意 cluster 标签等边界 |

每个集群对应一个独立数据源，同一份规则可绑定多个数据源（obs/vmalert 按数据源独立评估），表达式**不匹配 cluster 标签**，告警身份仅 namespace——序列自带的 cluster 不参与选择与聚合。均使用 `namespace="dataflux",job="dataflux-metrics"`；KSM 使用 `service="kube-state-metrics"`，Deployment 与主容器名为 `dataflux-server`。这些是实际指标标签，不是 Grafana 数据源显示名称；接入时逐数据源核对（确认该数据源内 `namespace="dataflux"` 的序列只属于一个集群）。

Worker 告警身份附带 `worker_url/ip_address` 标签，由 Server 指标自带（`worker_url` 由 `DATAFLUX_PUBLIC_URL` 生成，`ip_address` 来自 Agent 连接）。需要先发版 Server 再替换 obs 侧 worker 规则表达式；旧序列不带这两个标签时表达式退化仍能触发，仅身份无链接信息；发版后所有 worker 序列身份变化，会漂移一轮告警指纹（旧告警挂起、按新标签重新触发），属预期。

## 接入方式

- 文件是 Prometheus/vmalert 的 `groups` 规则格式，评估周期 15 秒，**不是 Kubernetes 资源，不可直接 `kubectl apply`**。
- Prometheus 的 `rule_files` 或 vmalert 的 `-rule` 显式选择核心／可选文件；不要通配加载整个目录。多集群数据源场景（如 obs 多数据源绑定）由平台按数据源独立评估；**单一查询端点同时包含多个集群的同 namespace 数据时不适用**——需重新引入 cluster 匹配。
- 使用 VM Operator 时，由部署仓库按实际 CRD 版本将所选 `groups` 包装为 `VMRule`，并核对规则选择器；本目录不假定集群已配置这些资源。
- Observability（夜莺）接入时，把 `expr`、`for`、级别、标签与注释映射到平台规则配置。这里不是夜莺原生导入 JSON，未验证其导入 API。
- 表达式有结果即满足异常条件，即使返回值是 `0`，例如离线 Worker 的 `connected == 0`。不能统一再追加 `> 0`，否则会漏报。需要数值阈值模式的平台应先显式转换为存在性结果，并验证空向量与零值行为。
- `for` 是表达式持续命中时间；例如排队 `>1800` 秒再持续 `1m`，不是从零累计的总计时。
- 规则不依赖 recording rule，也不依赖 Grafana 的 `$datasource`、`$region` 或时间范围变量。

`annotations.notification_mode` **仅表达通知约定，不会自动配置平台行为**：

| 值 | 平台仍需配置的行为 |
| --- | --- |
| `event_no_resolved` | 事件持久去重，关闭恢复通知，处理首次启用时的历史补报 |
| `state_valid_recovery_required` | 必须有有效正常观测才能通知恢复；未知不能伪装恢复 |

接收人、飞书渠道、限流、静默、跨级别抑制、去重存储和恢复判定均须在通知平台配置。未具备有效恢复判定时，先关闭相关状态规则的自动恢复通知；仅设置抑制或重复通知间隔不够。

## 修改与验证

在仓库根目录执行，修改生成器后同步生成全部产物：

```sh
python3 deploy/monitoring/alerts/generate.py
python3 deploy/monitoring/alerts/tests/generate.py
python3 deploy/monitoring/alerts/generate.py --check
python3 deploy/monitoring/alerts/tests/generate.py --check
git diff --check
```

使用固定版本 promtool 校验规则和测试，不需要启动 DataFlux 或 Grafana：

```sh
docker run --rm --entrypoint /bin/promtool \
  -v "$PWD/deploy/monitoring/alerts:/work:ro" \
  prom/prometheus:v3.2.1 check rules \
  /work/rules/core.yaml /work/rules/optional.yaml /work/rules/drmlp.yaml

docker run --rm --entrypoint /bin/promtool \
  -v "$PWD/deploy/monitoring/alerts:/work:ro" -w /work/tests \
  prom/prometheus:v3.2.1 test rules /work/tests/alerts.test.yaml
```

Promtool 语法和离线结果通过不等于生产就绪。仍需逐数据源核对（确认 `namespace="dataflux"` 序列的单集群隔离）、逐项查询覆盖，并演练持续时间、切主、断采、失败去重与恢复；详见设计中的验收清单。
