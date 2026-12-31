# DataFlux 告警 obs（夜莺）手动接入配置

> 本文所有 PromQL 由 `deploy/monitoring/alerts/generate.py` 当前版本的规则单行化而来，与 `deploy/monitoring/alerts/rules/core.yaml`、`optional.yaml` 一一对应，可直接粘贴到 obs。每个集群对应一个独立数据源，同一份规则可绑定多个数据源（obs 按数据源独立评估）；表达式不匹配 cluster 标签，告警身份仅 namespace。规则语义、阈值依据与完整验收边界见 [告警设计](alerting.md)。

## 0. 添加范围

首批共 **34 条** = 30 条核心规则（§3）+ 4 条建议一并添加的可选规则（§4）。其余 15 条可选规则按需后补（§5）。

## 1. 前置核对（添加任何规则之前，在 obs 即时查询中逐条执行）

1. **up 标签与主备双抓（逐数据源执行）**：在每个数据源上执行 `up{namespace="dataflux",job="dataflux-metrics"}`，应返回 2 个 instance（主、备 9091 端口均被抓取），且序列只属于单一集群（表达式不匹配 cluster 标签，靠数据源隔离；若该数据源同时含多个集群的同 namespace 序列，必须先在采集侧拆分，不得直接加规则）。若 up 上没有 namespace 标签，以 up 为门槛的规则会静默失效，必须先修采集侧 relabel。
2. **KSM 指标可用（逐数据源执行）**：`kube_deployment_spec_replicas{namespace="dataflux",service="kube-state-metrics",deployment="dataflux-server"}` 在每个数据源上均应有返回。若没有，服务不可用／HA／OOM／CrashLoop／频繁重启 5 条核心规则全部静默失效——此时 `DataFluxKSMDeploymentSignalsMissing`（§4）必须最先加。
3. **collector 状态（逐数据源执行）**：`dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics"}` 中 worker／business／task_inventory 三个 collector 在主节点应为 1；`dataflux_business_observation_valid` 应为 1。
4. **抓取与评估频率**：指标抓取间隔不超过 30 秒（建议 15 秒）；obs 规则执行频率必须配置为 **15 秒**。表达式内置 30/60/90/120/300 秒新鲜度窗口，评估或抓取变慢会造成抖动误报。
5. **触发判定方式**：obs 触发条件必须是“查询有数据即告警”，**不得**配置成数值阈值模式（不少异常的返回值是 0，例如 `connected == 0`）。
6. 时钟同步（NTP）正常。

## 2. obs 通用配置（每条规则除 PromQL／级别／持续时长外均相同）

- **数据源：按集群绑定（每集群一个数据源，同一规则可绑多个）**。obs 按数据源独立评估，同一规则在每个数据源上各自产生事件；表达式不匹配 cluster 标签，环境隔离由数据源提供。某集群尚未部署／未抓取 DataFlux 时不要绑定该数据源，否则存在性规则会立即误报。
- 规则类型：Prometheus 即时查询；执行频率：15 秒。
- 级别映射：`critical` → 一级（严重），`warning` → 二级（警告）。
- 持续时长（prom_for_duration）：见各规则；`0 秒` 表示命中立即通知。它是“表达式持续命中时间”，不是从零累计的总计时。
- **恢复通知：状态类规则一律关闭“恢复通知”。** 夜莺“查不到数据即恢复”与设计要求的“未知不等于恢复”冲突；如业务确需恢复通知，需接受断采／切主期间可能误发恢复的偏差。
- **事件类规则**（核心 3 条：`DataFluxServerOOMKilled`、`DataFluxTaskExecutionFailed`、`DataFluxRemoteSyncFailed`）：关闭恢复通知，通知重复间隔设为最大值或不重发（≥ 86400 秒），依赖事件指纹在 24 小时窗口内去重。
- 通知渠道：飞书群；一级（严重）建议 @ 值班或加急，二级进普通告警群。
- 同表达式双级别规则（如 MetricsUnavailableWarning／Critical）在 obs 是两条独立规则，会各发一条通知，平台无自动升级抑制；接受双通知或群内约定只响应严重级。
- 维护窗口使用 obs 的屏蔽／静默功能，不要修改 PromQL 硬编码时间。

## 3. 核心规则（30 条）

### 3.1 服务可用性（10 条）

#### DataFluxServiceUnavailable

- 级别：`一级（严重）`　持续时长：`60 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`业务服务无可用副本。只表示Deployment没有可用副本，不等于业务Service端点数；readiness必须绑定主节点。KSM缺失转独立观测源告警。`

```promql
(max by(namespace) ( (kube_deployment_status_replicas_available{namespace="dataflux",service="kube-state-metrics",deployment="dataflux-server"}) and (time() - timestamp(kube_deployment_status_replicas_available{namespace="dataflux",service="kube-state-metrics",deployment="dataflux-server"}) >= 0) and (time() - timestamp(kube_deployment_status_replicas_available{namespace="dataflux",service="kube-state-metrics",deployment="dataflux-server"}) <= 90) ) == 0) and on(namespace) (max by(namespace) ( (kube_deployment_spec_replicas{namespace="dataflux",service="kube-state-metrics",deployment="dataflux-server"}) and (time() - timestamp(kube_deployment_spec_replicas{namespace="dataflux",service="kube-state-metrics",deployment="dataflux-server"}) >= 0) and (time() - timestamp(kube_deployment_spec_replicas{namespace="dataflux",service="kube-state-metrics",deployment="dataflux-server"}) <= 90) ) > 0)
```

#### DataFluxHARedundancyLow

- 级别：`二级（警告）`　持续时长：`300 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`Server HA冗余不足。备Server NotReady正常；不使用available<desired。Running仅匹配目标Deployment和主容器，KSM重复抓取先去重。`

```promql
(sum by(namespace) ( (max by(namespace,pod) ( (kube_pod_container_status_running{namespace="dataflux",service="kube-state-metrics",container="dataflux-server"}) and (time() - timestamp(kube_pod_container_status_running{namespace="dataflux",service="kube-state-metrics",container="dataflux-server"}) >= 0) and (time() - timestamp(kube_pod_container_status_running{namespace="dataflux",service="kube-state-metrics",container="dataflux-server"}) <= 90) )) and on(namespace,pod) (max by(namespace,pod) ( max by(namespace,pod,owner_name) ( (kube_pod_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="ReplicaSet",owner_is_controller!="false"}) and (time() - timestamp(kube_pod_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="ReplicaSet",owner_is_controller!="false"}) >= 0) and (time() - timestamp(kube_pod_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="ReplicaSet",owner_is_controller!="false"}) <= 90) ) * on(namespace,owner_name) group_left() label_replace(max by(namespace,replicaset) ( (kube_replicaset_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="Deployment",owner_name="dataflux-server",owner_is_controller!="false"}) and (time() - timestamp(kube_replicaset_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="Deployment",owner_name="dataflux-server",owner_is_controller!="false"}) >= 0) and (time() - timestamp(kube_replicaset_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="Deployment",owner_name="dataflux-server",owner_is_controller!="false"}) <= 90) ), "owner_name", "$1", "replicaset", "(.*)") )) ) > 0) and on(namespace) (sum by(namespace) ( (max by(namespace,pod) ( (kube_pod_container_status_running{namespace="dataflux",service="kube-state-metrics",container="dataflux-server"}) and (time() - timestamp(kube_pod_container_status_running{namespace="dataflux",service="kube-state-metrics",container="dataflux-server"}) >= 0) and (time() - timestamp(kube_pod_container_status_running{namespace="dataflux",service="kube-state-metrics",container="dataflux-server"}) <= 90) )) and on(namespace,pod) (max by(namespace,pod) ( max by(namespace,pod,owner_name) ( (kube_pod_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="ReplicaSet",owner_is_controller!="false"}) and (time() - timestamp(kube_pod_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="ReplicaSet",owner_is_controller!="false"}) >= 0) and (time() - timestamp(kube_pod_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="ReplicaSet",owner_is_controller!="false"}) <= 90) ) * on(namespace,owner_name) group_left() label_replace(max by(namespace,replicaset) ( (kube_replicaset_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="Deployment",owner_name="dataflux-server",owner_is_controller!="false"}) and (time() - timestamp(kube_replicaset_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="Deployment",owner_name="dataflux-server",owner_is_controller!="false"}) >= 0) and (time() - timestamp(kube_replicaset_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="Deployment",owner_name="dataflux-server",owner_is_controller!="false"}) <= 90) ), "owner_name", "$1", "replicaset", "(.*)") )) ) < on(namespace) max by(namespace) ( (kube_deployment_spec_replicas{namespace="dataflux",service="kube-state-metrics",deployment="dataflux-server"}) and (time() - timestamp(kube_deployment_spec_replicas{namespace="dataflux",service="kube-state-metrics",deployment="dataflux-server"}) >= 0) and (time() - timestamp(kube_deployment_spec_replicas{namespace="dataflux",service="kube-state-metrics",deployment="dataflux-server"}) <= 90) ))
```

#### DataFluxMetricsUnavailableWarning

- 级别：`二级（警告）`　持续时长：`120 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`指标抓取全部中断。目标全部up=0与全部消失使用同一namespace身份，环境由obs事件所属数据源区分；主备指标均可抓取，不用它证明业务主节点就绪。`

```promql
label_replace(vector(1), "namespace", "dataflux", "", "") unless on(namespace) (max by(namespace) ( max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) ) == 1)
```

#### DataFluxMetricsUnavailableCritical

- 级别：`一级（严重）`　持续时长：`300 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`指标抓取全部中断。目标全部up=0与全部消失使用同一namespace身份，环境由obs事件所属数据源区分；主备指标均可抓取，不用它证明业务主节点就绪。`

```promql
label_replace(vector(1), "namespace", "dataflux", "", "") unless on(namespace) (max by(namespace) ( max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) ) == 1)
```

#### DataFluxDependencyUnavailableWarning

- 级别：`二级（警告）`　持续时长：`60 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`PostgreSQL／Redis不可用。限定当前归并主节点，备用节点完成时间=0不报警；未配置Redis不产生此事件。检查过期由检查停止告警覆盖。`

```promql
max by(namespace,dependency) ( (((dataflux_dependency_up{namespace="dataflux",job="dataflux-metrics"}) and on(namespace,job,instance,dependency) ((dataflux_dependency_check_last_completed_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} > 0) and (time() - dataflux_dependency_check_last_completed_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} >= 0) and (time() - dataflux_dependency_check_last_completed_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} <= 60))) and on(namespace,job,instance) ((dataflux_observation_projection_enabled{namespace="dataflux",job="dataflux-metrics"} == 1) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1))) == 0 )
```

#### DataFluxDependencyUnavailableCritical

- 级别：`一级（严重）`　持续时长：`300 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`PostgreSQL／Redis不可用。限定当前归并主节点，备用节点完成时间=0不报警；未配置Redis不产生此事件。检查过期由检查停止告警覆盖。`

```promql
max by(namespace,dependency) ( (((dataflux_dependency_up{namespace="dataflux",job="dataflux-metrics"}) and on(namespace,job,instance,dependency) ((dataflux_dependency_check_last_completed_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} > 0) and (time() - dataflux_dependency_check_last_completed_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} >= 0) and (time() - dataflux_dependency_check_last_completed_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} <= 60))) and on(namespace,job,instance) ((dataflux_observation_projection_enabled{namespace="dataflux",job="dataflux-metrics"} == 1) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1))) == 0 )
```

#### DataFluxHTTPServerErrorRate

- 级别：`二级（警告）`　持续时长：`300 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`HTTP服务端错误异常。按route聚合普通API；不混入SSE、上传下载、静态资源与探针。无请求时不补0，不触发。`

```promql
(sum by(namespace,route) ( increase(dataflux_http_requests_total{namespace="dataflux",job="dataflux-metrics",request_kind="api",status_code=~"5[0-9][0-9]|aborted"}[5m]) ) / sum by(namespace,route) ( increase(dataflux_http_requests_total{namespace="dataflux",job="dataflux-metrics",request_kind="api"}[5m]) ) > 0.05) and (sum by(namespace,route) ( increase(dataflux_http_requests_total{namespace="dataflux",job="dataflux-metrics",request_kind="api"}[5m]) ) >= 20) and (sum by(namespace,route) ( increase(dataflux_http_requests_total{namespace="dataflux",job="dataflux-metrics",request_kind="api",status_code=~"5[0-9][0-9]|aborted"}[5m]) ) >= 5)
```

#### DataFluxServerOOMKilled

- 级别：`一级（严重）`　持续时长：`0 秒`　通知模式：`事件类（不发送恢复通知）`
- 备注（粘贴到 obs 规则备注）：`Server发生新的OOMKilled。要求近5分钟发生重启，避免历史last_terminated_reason常驻导致持续误报；平台事件型通知，不发送恢复，不保证监控中断期间补报。`

```promql
((max by(namespace,pod,container) ( (kube_pod_container_status_last_terminated_reason{namespace="dataflux",service="kube-state-metrics",container="dataflux-server",reason="OOMKilled"}) and (time() - timestamp(kube_pod_container_status_last_terminated_reason{namespace="dataflux",service="kube-state-metrics",container="dataflux-server",reason="OOMKilled"}) >= 0) and (time() - timestamp(kube_pod_container_status_last_terminated_reason{namespace="dataflux",service="kube-state-metrics",container="dataflux-server",reason="OOMKilled"}) <= 90) ) == 1) and on(namespace,pod,container) (max by(namespace,pod,container) ( increase(kube_pod_container_status_restarts_total{namespace="dataflux",service="kube-state-metrics",container="dataflux-server"}[5m]) ) > 0)) and on(namespace,pod) (max by(namespace,pod) ( max by(namespace,pod,owner_name) ( (kube_pod_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="ReplicaSet",owner_is_controller!="false"}) and (time() - timestamp(kube_pod_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="ReplicaSet",owner_is_controller!="false"}) >= 0) and (time() - timestamp(kube_pod_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="ReplicaSet",owner_is_controller!="false"}) <= 90) ) * on(namespace,owner_name) group_left() label_replace(max by(namespace,replicaset) ( (kube_replicaset_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="Deployment",owner_name="dataflux-server",owner_is_controller!="false"}) and (time() - timestamp(kube_replicaset_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="Deployment",owner_name="dataflux-server",owner_is_controller!="false"}) >= 0) and (time() - timestamp(kube_replicaset_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="Deployment",owner_name="dataflux-server",owner_is_controller!="false"}) <= 90) ), "owner_name", "$1", "replicaset", "(.*)") ))
```

#### DataFluxServerCrashLoop

- 级别：`一级（严重）`　持续时长：`120 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`Server持续CrashLoopBackOff`

```promql
(max by(namespace,pod,container) ( (kube_pod_container_status_waiting_reason{namespace="dataflux",service="kube-state-metrics",container="dataflux-server",reason="CrashLoopBackOff"}) and (time() - timestamp(kube_pod_container_status_waiting_reason{namespace="dataflux",service="kube-state-metrics",container="dataflux-server",reason="CrashLoopBackOff"}) >= 0) and (time() - timestamp(kube_pod_container_status_waiting_reason{namespace="dataflux",service="kube-state-metrics",container="dataflux-server",reason="CrashLoopBackOff"}) <= 90) ) == 1) and on(namespace,pod) (max by(namespace,pod) ( max by(namespace,pod,owner_name) ( (kube_pod_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="ReplicaSet",owner_is_controller!="false"}) and (time() - timestamp(kube_pod_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="ReplicaSet",owner_is_controller!="false"}) >= 0) and (time() - timestamp(kube_pod_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="ReplicaSet",owner_is_controller!="false"}) <= 90) ) * on(namespace,owner_name) group_left() label_replace(max by(namespace,replicaset) ( (kube_replicaset_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="Deployment",owner_name="dataflux-server",owner_is_controller!="false"}) and (time() - timestamp(kube_replicaset_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="Deployment",owner_name="dataflux-server",owner_is_controller!="false"}) >= 0) and (time() - timestamp(kube_replicaset_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="Deployment",owner_name="dataflux-server",owner_is_controller!="false"}) <= 90) ), "owner_name", "$1", "replicaset", "(.*)") ))
```

#### DataFluxServerFrequentRestarts

- 级别：`一级（严重）`　持续时长：`0 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`Server频繁重启。滚动15分钟不少于3次；已有平台统一规则时复用，不重复建规则。`

```promql
(max by(namespace,pod,container) ( increase(kube_pod_container_status_restarts_total{namespace="dataflux",service="kube-state-metrics",container="dataflux-server"}[15m]) ) >= 3) and on(namespace,pod) (max by(namespace,pod) ( max by(namespace,pod,owner_name) ( (kube_pod_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="ReplicaSet",owner_is_controller!="false"}) and (time() - timestamp(kube_pod_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="ReplicaSet",owner_is_controller!="false"}) >= 0) and (time() - timestamp(kube_pod_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="ReplicaSet",owner_is_controller!="false"}) <= 90) ) * on(namespace,owner_name) group_left() label_replace(max by(namespace,replicaset) ( (kube_replicaset_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="Deployment",owner_name="dataflux-server",owner_is_controller!="false"}) and (time() - timestamp(kube_replicaset_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="Deployment",owner_name="dataflux-server",owner_is_controller!="false"}) >= 0) and (time() - timestamp(kube_replicaset_owner{namespace="dataflux",service="kube-state-metrics",owner_kind="Deployment",owner_name="dataflux-server",owner_is_controller!="false"}) <= 90) ), "owner_name", "$1", "replicaset", "(.*)") ))
```

### 3.2 任务与同步（8 条）

#### DataFluxTaskQueueTooLong

- 级别：`二级（警告）`　持续时长：`60 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`任务启动排队过久。当前已到期队列等待超过30分钟，再持续1分钟。reason与名称不加入告警指纹；owner与链接随身份展示，改名会触发新告警。`

```promql
max by(namespace,task_id,queue_id,task_url,owner_display_name) ( ((dataflux_task_queue_wait_seconds{namespace="dataflux",job="dataflux-metrics"}) and on(namespace,job,instance) ((((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="business"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1)) and on(namespace,job,instance) (dataflux_business_observation_valid{namespace="dataflux",job="dataflux-metrics"} == 1))) > 1800 )
```

#### DataFluxTaskDispatchWaitTooLong

- 级别：`二级（警告）`　持续时长：`60 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`执行内分片调度等待过久。剩余非终态分片全部pending的持久化等待；reason变化不重置计时，也不重置告警身份。`

```promql
max by(namespace,task_id,execution_id,task_url,owner_display_name) ( ((dataflux_task_dispatch_wait_seconds{namespace="dataflux",job="dataflux-metrics"}) and on(namespace,job,instance) ((((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="business"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1)) and on(namespace,job,instance) (dataflux_business_observation_valid{namespace="dataflux",job="dataflux-metrics"} == 1))) > 1800 )
```

#### DataFluxTaskImportStalled

- 级别：`二级（警告）`　持续时长：`60 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`导入阶段无进展。仅累计确认可观测的间隔，采集失败和切主空白冻结；有效零速本身不等于停滞。`

```promql
max by(namespace,task_id,execution_id,task_url,owner_display_name) ( (((dataflux_task_no_progress_observable_seconds{namespace="dataflux",job="dataflux-metrics",phase=~"importing"}) and on(namespace,job,instance) ((((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="business"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1)) and on(namespace,job,instance) (dataflux_business_observation_valid{namespace="dataflux",job="dataflux-metrics"} == 1))) > 900) and on(namespace,job,instance,task_id,execution_id) (dataflux_task_execution_observable{namespace="dataflux",job="dataflux-metrics"} == 1) )
```

#### DataFluxTaskExecutionStalled

- 级别：`二级（警告）`　持续时长：`60 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`传输／校验阶段无进展。仅累计确认可观测的间隔，采集失败和切主空白冻结；有效零速本身不等于停滞。`

```promql
max by(namespace,task_id,execution_id,task_url,owner_display_name) ( (((dataflux_task_no_progress_observable_seconds{namespace="dataflux",job="dataflux-metrics",phase=~"transferring|verifying"}) and on(namespace,job,instance) ((((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="business"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1)) and on(namespace,job,instance) (dataflux_business_observation_valid{namespace="dataflux",job="dataflux-metrics"} == 1))) > 1800) and on(namespace,job,instance,task_id,execution_id) (dataflux_task_execution_observable{namespace="dataflux",job="dataflux-metrics"} == 1) )
```

#### DataFluxTaskUnobservableTooLong

- 级别：`二级（警告）`　持续时长：`60 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`执行长期不可观测／终态未收敛。覆盖worker_disconnected/shard_unknown/reconciling/no_active_work/unsupported_progress/terminal_not_finalized；不能要求execution_observable=1。`

```promql
max by(namespace,task_id,execution_id,task_url,owner_display_name) ( ((dataflux_task_execution_unobservable_seconds{namespace="dataflux",job="dataflux-metrics"}) and on(namespace,job,instance) ((((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="business"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1)) and on(namespace,job,instance) (dataflux_business_observation_valid{namespace="dataflux",job="dataflux-metrics"} == 1))) > 1800 )
```

#### DataFluxTaskExecutionFailed

- 级别：`二级（警告）`　持续时长：`0 秒`　通知模式：`事件类（不发送恢复通知）`
- 备注（粘贴到 obs 规则备注）：`任务执行失败事件。24小时事件窗口，不套瞬时business valid门槛。任务按execution_id、Remote按sync_id持久去重至少25小时，关闭恢复；repeat_interval不能替代去重。关键任务可配置升级。`

```promql
max by(namespace,task_id,execution_id,task_url) ( (dataflux_task_execution_failure_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} > 0) and (time() - dataflux_task_execution_failure_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} >= 0) and (time() - dataflux_task_execution_failure_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} <= 86400) )
```

#### DataFluxRemoteSyncFailed

- 级别：`二级（警告）`　持续时长：`0 秒`　通知模式：`事件类（不发送恢复通知）`
- 备注（粘贴到 obs 规则备注）：`Remote同步失败事件。24小时事件窗口，不套瞬时business valid门槛。任务按execution_id、Remote按sync_id持久去重至少25小时，关闭恢复；repeat_interval不能替代去重。关键任务可配置升级。`

```promql
max by(namespace,remote_id,sync_id) ( (dataflux_remote_sync_failure_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} > 0) and (time() - dataflux_remote_sync_failure_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} >= 0) and (time() - dataflux_remote_sync_failure_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} <= 86400) )
```

#### DataFluxRegionWithoutEligibleWorkers

- 级别：`一级（严重）`　持续时长：`300 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`区域有到期任务但无基础合格Worker。先按task_type去重再按region求和，不能把多个Server快照相加。eligible缺失不是0；指标不证明满足每个任务所有约束。`

```promql
(sum by(namespace,region) ( max by(namespace,region,task_type) ( (dataflux_region_due_tasks{namespace="dataflux",job="dataflux-metrics"}) and on(namespace,job,instance) ((((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="business"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1)) and on(namespace,job,instance) (dataflux_business_observation_valid{namespace="dataflux",job="dataflux-metrics"} == 1)) ) ) > 0) and on(namespace,region) (max by(namespace,region) ( (dataflux_region_eligible_workers{namespace="dataflux",job="dataflux-metrics"}) and on(namespace,job,instance) ((((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="business"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1)) and on(namespace,job,instance) (dataflux_business_observation_valid{namespace="dataflux",job="dataflux-metrics"} == 1)) ) == 0)
```

### 3.3 Worker 资源（6 条）

#### DataFluxWorkerOffline

- 级别：`二级（警告）`　持续时长：`180 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`可调度Worker离线。主动禁用调度的维护Worker默认不报警；快照失效是未知，不是离线或恢复。`

```promql
max by(namespace,worker_id,region,worker_url,ip_address) ( (((dataflux_worker_connected{namespace="dataflux",job="dataflux-metrics"}) and on(namespace,job,instance) (((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="worker"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1))) == 0) and on(namespace,job,instance,worker_id,region) (dataflux_worker_scheduling_state{namespace="dataflux",job="dataflux-metrics",state="enabled"} == 1) )
```

#### DataFluxWorkerResourceSampleStale

- 级别：`二级（警告）`　持续时长：`300 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`Worker资源样本缺失／过期`

```promql
max by(namespace,worker_id,region,worker_url,ip_address) ( ((dataflux_worker_resource_sample_state{namespace="dataflux",job="dataflux-metrics",state=~"missing|aging|stale"} == 1) and on(namespace,job,instance,worker_id,region) ((dataflux_worker_connected{namespace="dataflux",job="dataflux-metrics"} == 1) and on(namespace,job,instance) (((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="worker"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1)))) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_protocol_supported{namespace="dataflux",job="dataflux-metrics"} == 1) )
```

#### DataFluxWorkerCriticalPressure

- 级别：`二级（警告）`　持续时长：`180 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`Worker综合资源压力过高。采用Server原生综合压力和恢复算法；不是任意单项超过90%就自行构造综合压力。`

```promql
max by(namespace,worker_id,region,worker_url,ip_address) ( (((dataflux_worker_resource_pressure_state{namespace="dataflux",job="dataflux-metrics",state="critical"}) and on(namespace,job,instance,worker_id,region) ((((dataflux_worker_connected{namespace="dataflux",job="dataflux-metrics"} == 1) and on(namespace,job,instance) (((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="worker"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1))) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_protocol_supported{namespace="dataflux",job="dataflux-metrics"} == 1)) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_sample_state{namespace="dataflux",job="dataflux-metrics",state="fresh"} == 1))) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_domain_state{namespace="dataflux",job="dataflux-metrics",domain="pressure",state="available"} == 1)) == 1 )
```

#### DataFluxWorkerMemoryHigh

- 级别：`二级（警告）`　持续时长：`300 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`Worker内存使用率过高`

```promql
max by(namespace,worker_id,region,worker_url,ip_address) ( (((dataflux_worker_memory_utilization_ratio{namespace="dataflux",job="dataflux-metrics"}) and on(namespace,job,instance,worker_id,region) ((((dataflux_worker_connected{namespace="dataflux",job="dataflux-metrics"} == 1) and on(namespace,job,instance) (((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="worker"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1))) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_protocol_supported{namespace="dataflux",job="dataflux-metrics"} == 1)) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_sample_state{namespace="dataflux",job="dataflux-metrics",state="fresh"} == 1))) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_domain_state{namespace="dataflux",job="dataflux-metrics",domain="memory",state="available"} == 1)) > 0.9 )
```

#### DataFluxWorkerCPUHigh

- 级别：`二级（警告）`　持续时长：`300 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`Worker CPU使用率过高。采样窗口内有效CPU使用率超过90%持续5分钟。与综合压力规则独立，单项阈值仅提示需关注，不构成调度熔断依据。`

```promql
max by(namespace,worker_id,region,worker_url,ip_address) ( (((dataflux_worker_cpu_utilization_ratio{namespace="dataflux",job="dataflux-metrics"}) and on(namespace,job,instance,worker_id,region) ((((dataflux_worker_connected{namespace="dataflux",job="dataflux-metrics"} == 1) and on(namespace,job,instance) (((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="worker"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1))) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_protocol_supported{namespace="dataflux",job="dataflux-metrics"} == 1)) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_sample_state{namespace="dataflux",job="dataflux-metrics",state="fresh"} == 1))) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_domain_state{namespace="dataflux",job="dataflux-metrics",domain="cpu",state="available"} == 1)) > 0.9 )
```

#### DataFluxWorkerLoadHigh

- 级别：`二级（警告）`　持续时长：`300 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`Worker主机负载过高。一分钟负载超过CPU核数2倍持续5分钟，表示主机整体排队过载（含其他进程）。核数来自cpu_capacity_cores，缺失或为0不评估；主机负载不等于Worker自身CPU使用率。`

```promql
max by(namespace,worker_id,region,worker_url,ip_address) ( (((((dataflux_worker_host_load1{namespace="dataflux",job="dataflux-metrics"}) and on(namespace,job,instance,worker_id,region) ((((dataflux_worker_connected{namespace="dataflux",job="dataflux-metrics"} == 1) and on(namespace,job,instance) (((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="worker"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1))) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_protocol_supported{namespace="dataflux",job="dataflux-metrics"} == 1)) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_sample_state{namespace="dataflux",job="dataflux-metrics",state="fresh"} == 1))) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_domain_state{namespace="dataflux",job="dataflux-metrics",domain="cpu",state="available"} == 1)) / (((dataflux_worker_cpu_capacity_cores{namespace="dataflux",job="dataflux-metrics"}) and on(namespace,job,instance,worker_id,region) ((((dataflux_worker_connected{namespace="dataflux",job="dataflux-metrics"} == 1) and on(namespace,job,instance) (((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="worker"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1))) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_protocol_supported{namespace="dataflux",job="dataflux-metrics"} == 1)) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_sample_state{namespace="dataflux",job="dataflux-metrics",state="fresh"} == 1))) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_domain_state{namespace="dataflux",job="dataflux-metrics",domain="cpu",state="available"} == 1))) and ((((dataflux_worker_cpu_capacity_cores{namespace="dataflux",job="dataflux-metrics"}) and on(namespace,job,instance,worker_id,region) ((((dataflux_worker_connected{namespace="dataflux",job="dataflux-metrics"} == 1) and on(namespace,job,instance) (((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="worker"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1))) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_protocol_supported{namespace="dataflux",job="dataflux-metrics"} == 1)) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_sample_state{namespace="dataflux",job="dataflux-metrics",state="fresh"} == 1))) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_domain_state{namespace="dataflux",job="dataflux-metrics",domain="cpu",state="available"} == 1)) > 0)) > 2 )
```

#### DataFluxWorkerFilesystemFullWarning

- 级别：`二级（警告）`　持续时长：`600 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`Worker文件系统空间不足。逐文件系统判断且仅评估系统盘（role=root），排除只读挂载及 remote 挂载盘与显式数据/日志路径；挂载的其他盘满不告警，由看板与人工巡检覆盖。通知补充path/mount_point/role/capacity_id；共享存储仅在身份明确时合并，默认不跨Worker误去重。路径白名单由部署决定。`

```promql
max by(namespace,worker_id,region,worker_url,ip_address,filesystem_id) ( ((((1 - dataflux_worker_filesystem_available_bytes{namespace="dataflux",job="dataflux-metrics",read_only!="true",role="root"} / dataflux_worker_filesystem_capacity_bytes{namespace="dataflux",job="dataflux-metrics",read_only!="true",role="root"}) and (dataflux_worker_filesystem_capacity_bytes{namespace="dataflux",job="dataflux-metrics",read_only!="true",role="root"} > 0) and (dataflux_worker_filesystem_available{namespace="dataflux",job="dataflux-metrics",read_only!="true",role="root"} == 1))) and on(namespace,job,instance,worker_id,region) ((((dataflux_worker_connected{namespace="dataflux",job="dataflux-metrics"} == 1) and on(namespace,job,instance) (((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="worker"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1))) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_protocol_supported{namespace="dataflux",job="dataflux-metrics"} == 1)) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_sample_state{namespace="dataflux",job="dataflux-metrics",state="fresh"} == 1))) > 0.9 )
```

#### DataFluxWorkerFilesystemFullCritical

- 级别：`一级（严重）`　持续时长：`300 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`Worker文件系统空间不足。逐文件系统判断且仅评估系统盘（role=root），排除只读挂载及 remote 挂载盘与显式数据/日志路径；挂载的其他盘满不告警，由看板与人工巡检覆盖。通知补充path/mount_point/role/capacity_id；共享存储仅在身份明确时合并，默认不跨Worker误去重。路径白名单由部署决定。`

```promql
max by(namespace,worker_id,region,worker_url,ip_address,filesystem_id) ( ((((1 - dataflux_worker_filesystem_available_bytes{namespace="dataflux",job="dataflux-metrics",read_only!="true",role="root"} / dataflux_worker_filesystem_capacity_bytes{namespace="dataflux",job="dataflux-metrics",read_only!="true",role="root"}) and (dataflux_worker_filesystem_capacity_bytes{namespace="dataflux",job="dataflux-metrics",read_only!="true",role="root"} > 0) and (dataflux_worker_filesystem_available{namespace="dataflux",job="dataflux-metrics",read_only!="true",role="root"} == 1))) and on(namespace,job,instance,worker_id,region) ((((dataflux_worker_connected{namespace="dataflux",job="dataflux-metrics"} == 1) and on(namespace,job,instance) (((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="worker"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1))) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_protocol_supported{namespace="dataflux",job="dataflux-metrics"} == 1)) and on(namespace,job,instance,worker_id,region) (dataflux_worker_resource_sample_state{namespace="dataflux",job="dataflux-metrics",state="fresh"} == 1))) > 0.95 )
```

### 3.4 观测保障（6 条）

#### DataFluxWorkerCollectorUnavailable

- 级别：`一级（严重）`　持续时长：`60 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`Worker资源快照停止／未启用。本环境明确要求worker启用；全部误关闭、成功时间缺失/为0/未来值均为异常，备用节点0不单独报警。计划关闭时禁用这条期望规则。无主/全抓取中断时抑制重复通知，不把未知发成恢复。`

```promql
label_replace(vector(1), "namespace", "dataflux", "", "") unless on(namespace) (max by(namespace) ( ((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="worker"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="worker"} <= 120))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1) ) == 1)
```

#### DataFluxBusinessObservationInvalidWarning

- 级别：`二级（警告）`　持续时长：`120 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`业务观测失效／停止。本环境明确要求business启用；全部误关闭、成功时间缺失/为0/未来值均为异常，备用节点0不单独报警。计划关闭时禁用这条期望规则。无主/全抓取中断时抑制重复通知，不把未知发成恢复。`

```promql
label_replace(vector(1), "namespace", "dataflux", "", "") unless on(namespace) (max by(namespace) ( (((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="business"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} <= 120))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1)) and on(namespace,job,instance) (dataflux_business_observation_valid{namespace="dataflux",job="dataflux-metrics"} == 1) ) == 1)
```

#### DataFluxBusinessObservationInvalidCritical

- 级别：`一级（严重）`　持续时长：`300 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`业务观测持续失效／停止。本环境明确要求business启用；全部误关闭、成功时间缺失/为0/未来值均为异常，备用节点0不单独报警。计划关闭时禁用这条期望规则。无主/全抓取中断时抑制重复通知，不把未知发成恢复。`

```promql
label_replace(vector(1), "namespace", "dataflux", "", "") unless on(namespace) (max by(namespace) ( (((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="business"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} <= 120))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1)) and on(namespace,job,instance) (dataflux_business_observation_valid{namespace="dataflux",job="dataflux-metrics"} == 1) ) == 1)
```

#### DataFluxInventoryUnavailable

- 级别：`二级（警告）`　持续时长：`300 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`任务库存采集异常。本环境明确要求task_inventory启用；全部误关闭、成功时间缺失/为0/未来值均为异常，备用节点0不单独报警。计划关闭时禁用这条期望规则。无主/全抓取中断时抑制重复通知，不把未知发成恢复。`

```promql
label_replace(vector(1), "namespace", "dataflux", "", "") unless on(namespace) (max by(namespace) ( (((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="task_inventory"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="task_inventory"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="task_inventory"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="task_inventory"} <= 300))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1)) and on(namespace,job,instance) (dataflux_task_inventory_valid{namespace="dataflux",job="dataflux-metrics"} == 1) ) == 1)
```

#### DataFluxObservationEventQuarantined

- 级别：`一级（严重）`　持续时长：`60 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`生命周期事件隔离。人工修复，不能直接跳过后宣布业务数据完整；归并状态过期由归并停止兜底。`

```promql
max by(namespace) ( (dataflux_observation_events_quarantined{namespace="dataflux",job="dataflux-metrics"} > 0) and on(namespace,job,instance) (((dataflux_observation_projection_enabled{namespace="dataflux",job="dataflux-metrics"} == 1) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1)) and on(namespace,job,instance) ((dataflux_observation_projection_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} > 0) and (time() - dataflux_observation_projection_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} >= 0) and (time() - dataflux_observation_projection_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} <= 60))) )
```

#### DataFluxBusinessDetailsTruncated

- 级别：`一级（严重）`　持续时长：`60 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`业务告警明细被截断。使用当前快照遗漏Gauge，不用逐轮累计dropped_total；按kind定位执行/队列/失败/分片，明细缺失可能造成对象级漏报。`

```promql
max by(namespace,kind) ( (dataflux_business_metrics_detail_series_dropped{namespace="dataflux",job="dataflux-metrics"}) and on(namespace,job,instance) ((((dataflux_metrics_collector_enabled{namespace="dataflux",job="dataflux-metrics",collector="business"} == 1) and on(namespace,job,instance,collector) ((dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} > 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} >= 0) and (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",collector="business"} <= 30))) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1)) and on(namespace,job,instance) (dataflux_business_observation_valid{namespace="dataflux",job="dataflux-metrics"} == 1)) ) > 0
```

## 4. 建议与核心规则一并添加的可选规则（4 条）

这 4 条为核心规则的盲区兜底：KSM 信号缺失兜底 5 条 KSM 核心规则；依赖检查停止兜底依赖不可用规则（检查循环死亡时依赖指标过期、核心规则被新鲜度门槛过滤掉）；归并停止是事件隔离／业务观测失效的根因上下文。

> `DataFluxDependencyCheckStoppedRedis` 仅在部署明确配置了 Redis 时添加；未配置 Redis 时跳过该条，其余 3 条必加。

#### DataFluxProjectionStopped

- 级别：`二级（警告）`　持续时长：`120 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`生命周期归并停止／未启用。空批次也更新成功时间；预期启用，不依赖business_enabled。隔离事件与观测失效优先保留根因通知。`

```promql
label_replace(vector(1), "namespace", "dataflux", "", "") unless on(namespace) (max by(namespace) ( ((dataflux_observation_projection_enabled{namespace="dataflux",job="dataflux-metrics"} == 1) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1)) and on(namespace,job,instance) ((dataflux_observation_projection_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} > 0) and (time() - dataflux_observation_projection_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} >= 0) and (time() - dataflux_observation_projection_last_success_timestamp_seconds{namespace="dataflux",job="dataflux-metrics"} <= 120)) ) == 1)
```

#### DataFluxDependencyCheckStoppedPostgres

- 级别：`二级（警告）`　持续时长：`120 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`postgres依赖检查停止／缺失。含缺失、尚未完成及完成时间超过60秒；只匹配当前主节点。Redis规则仅在部署明确配置Redis时启用，启动有2分钟for宽限。`

```promql
max by(namespace) ( ((dataflux_observation_projection_enabled{namespace="dataflux",job="dataflux-metrics"} == 1) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1)) unless on(namespace,job,instance) ((dataflux_dependency_check_last_completed_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",dependency="postgres"} > 0) and (time() - dataflux_dependency_check_last_completed_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",dependency="postgres"} >= 0) and (time() - dataflux_dependency_check_last_completed_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",dependency="postgres"} <= 60)) )
```

#### DataFluxDependencyCheckStoppedRedis

- 级别：`二级（警告）`　持续时长：`120 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`redis依赖检查停止／缺失。含缺失、尚未完成及完成时间超过60秒；只匹配当前主节点。Redis规则仅在部署明确配置Redis时启用，启动有2分钟for宽限。`

```promql
max by(namespace) ( ((dataflux_observation_projection_enabled{namespace="dataflux",job="dataflux-metrics"} == 1) and on(namespace,job,instance) (max by(namespace,job,instance) ( (up{namespace="dataflux",job="dataflux-metrics"}) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) >= 0) and (time() - timestamp(up{namespace="dataflux",job="dataflux-metrics"}) <= 60) ) == 1)) unless on(namespace,job,instance) ((dataflux_dependency_check_last_completed_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",dependency="redis"} > 0) and (time() - dataflux_dependency_check_last_completed_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",dependency="redis"} >= 0) and (time() - dataflux_dependency_check_last_completed_timestamp_seconds{namespace="dataflux",job="dataflux-metrics",dependency="redis"} <= 60)) )
```

#### DataFluxKSMDeploymentSignalsMissing

- 级别：`二级（警告）`　持续时长：`300 秒`　通知模式：`状态类`
- 备注（粘贴到 obs 规则备注）：`Server Deployment观测信号缺失。只对预期存在的Deployment启用；包含KSM断采/标签不匹配/对象删除，不宣称一定是KSM进程故障。平台已有源健康规则时合并处理。`

```promql
(label_replace(vector(1), "namespace", "dataflux", "", "") unless on(namespace) max by(namespace) ( (kube_deployment_spec_replicas{namespace="dataflux",service="kube-state-metrics",deployment="dataflux-server"}) and (time() - timestamp(kube_deployment_spec_replicas{namespace="dataflux",service="kube-state-metrics",deployment="dataflux-server"}) >= 0) and (time() - timestamp(kube_deployment_spec_replicas{namespace="dataflux",service="kube-state-metrics",deployment="dataflux-server"}) <= 90) )) or (label_replace(vector(1), "namespace", "dataflux", "", "") unless on(namespace) max by(namespace) ( (kube_deployment_status_replicas_available{namespace="dataflux",service="kube-state-metrics",deployment="dataflux-server"}) and (time() - timestamp(kube_deployment_status_replicas_available{namespace="dataflux",service="kube-state-metrics",deployment="dataflux-server"}) >= 0) and (time() - timestamp(kube_deployment_status_replicas_available{namespace="dataflux",service="kube-state-metrics",deployment="dataflux-server"}) <= 90) ))
```

## 5. 其余可选规则（16 条，按需后补）

完整表达式见 [optional.yaml](../deploy/monitoring/alerts/rules/optional.yaml)，配置方式与 §2 相同。

| 规则名 | 告警项目 | 持续 | 级别 | 启用建议 |
| --- | --- | --- | --- | --- |
| `DataFluxHTTPP95Slow` | HTTP普通API耗时过高 | 5m | 警告 | 观察一周 P95 基线后启用 |
| `DataFluxDatabaseErrors` | PostgreSQL／Redis操作错误持续增长 | 1m | 警告 | 上线初期先观察，区分抖动与持续错误后启用 |
| `DataFluxPostgresDeadlock` | PostgreSQL发生死锁 | 0s | 警告 | 出现过死锁事故或有审计要求时启用 |
| `DataFluxPostgresP95Slow` | postgres操作P95耗时过高 | 5m | 警告 | 基线明确后启用 |
| `DataFluxPostgresLongOperation` | PostgreSQL有操作超过30秒 | 60s | 警告 | 建议启用，与 P95 规则互补 |
| `DataFluxRedisP95Slow` | redis操作P95耗时过高 | 5m | 警告 | 基线明确后启用 |
| `DataFluxRedisPoolCongested` | Redis连接池等待偏高且仍有排队 | 5m | 警告 | Redis 长期低延迟可不启用 |
| `DataFluxPostgresPoolBusy` | PostgreSQL连接池持续接近上限 | 10m | 警告 | 连接池容量调整前先观察 |
| `DataFluxProjectionBacklog` | 生命周期归并积压 | 2m | 警告 | 可与归并停止一起启用 |
| `DataFluxCleanupNeverSucceeded` | 诊断清理首次长期未成功 | 2h | 警告 | 部署满 2 天后启用 |
| `DataFluxCleanupStopped` | 诊断清理停止 | 5m | 警告 | 建议启用 |
| `DataFluxCleanupOverdue` | 诊断数据清理积压 | 30m | 警告 | 存储紧张时启用 |
| `DataFluxWorkerProtocolUnsupported` | 在线Worker未协商资源协议 | 10m | 警告 | 存在旧版 Agent 时启用 |
| `DataFluxWorkerResourceDomainUnavailable` | Worker适用资源域不可用 | 5m | 警告 | 按部署能力白名单启用 |
| `DataFluxCancelingBacklogPresent` | 持续存在取消／删除收尾积压 | 10m | 警告 | 取消／删除高频场景启用 |
| `DataFluxMultipleAvailableReplicas` | 多个可用副本异常线索 | 2m | 警告 | 仅 readiness 明确单主时启用 |

## 6. 上线验收清单

1. 逐条规则在 obs 使用“调试／测试”功能验证表达式可执行；当前无异常即无结果属正常。**合法空结果只证明表达式可执行，不证明指标覆盖成立**——覆盖核对依赖 §1 的前置查询。
2. 演练断采：缩容 metrics Service 或改错 job 标签，确认 `DataFluxMetricsUnavailableWarning`（2 分钟）先到、`Critical`（5 分钟）后到，且 collector 期望类规则按设计同样触发（同一根因，接受多条通知）。
3. 演练 HA：把备 Server Pod 缩为 0，确认 `DataFluxHARedundancyLow` 在 5 分钟后触发；恢复后确认未发送误导性恢复通知。
4. 演练失败事件去重：制造一次任务失败，确认 `DataFluxTaskExecutionFailed` 只通知一次，24 小时内不因重复评估重发。
5. 演练 Worker：下线一个可调度 Worker，确认 `DataFluxWorkerOffline` 3 分钟后触发、其资源派生规则不误报恢复。
6. 核对飞书接收对象、级别路由、限流与静默配置。

## 7. 变更维护

规则修改的唯一入口是 `deploy/monitoring/alerts/generate.py`（新增环境时只需在 obs 绑定对应数据源，无需改表达式）；本文 PromQL 为其单行化产物，规则变更后需同步更新本文（重新对照生成），不要直接手改本文中的表达式。
