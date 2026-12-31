# 远端 params 控制面混杂问题与拆分方案

> 状态：**问题已确认，方案未实施**。本文只记录问题与修改方案，不含代码改动。
>
> 相关文档：[`remote-prefix-alias.md`](remote-prefix-alias.md)（`dm_path_*` 的来源）、
> [`remote-config-sync.md`](remote-config-sync.md)（推送链路）、
> [`remote-access-control.md`](remote-access-control.md)。

---

## 0. 一句话结论

`remotes.params` 同时承担了两种语义完全不同的职责：rclone 连接参数，和控制面元数据。
两者共用一个 `map[string]string`，导致「这个键谁说了算」无法从数据结构上判断，
只能在每个入口手工区分。远端默认参数特性（`dm_defaults_disabled`）连续三轮 review
在同一处发现 bug，是这一结构的必然结果，不是偶然的疏忽。

---

## 1. 现状

### 1.1 混在 params 里的控制面键

| 键 | 用途 | 是否带 `dm_` 前缀 |
|---|---|---|
| `dm_region` | 远端所在区域，调度据此匹配同区域 Worker | 是 |
| `dm_path_display` | 路径别名：用户可见前缀 | 是 |
| `dm_path_actual` | 路径别名：真实物理前缀 | 是 |
| `dm_defaults_disabled` | 操作员明确拒绝的服务端默认参数 | 是 |
| `sftp_enabled` | 文件系统远端是否暴露 SFTP | **否** |
| `local_root` | 同区域 Worker 可直读的本地路径 | **否** |
| `dm_key_file` | Worker 本地私钥来源 | **否** |

即：`dm_` 前缀是**事实上的**控制面命名约定，但不是完整的——上表后三项同样不是
rclone 参数，却用裸键混在 params 里。因此 `IsControlPlaneParam()` 只能识别其中一半。

### 1.2 已有的补偿机制（都是手工的）

| 位置 | 机制 | 本质 |
|---|---|---|
| `remoteRCParams` | 按 `dm_` 前缀剔除；按名字删 `local_root` / `dm_key_file`；再按 `sftp_` 前缀删掉 `sftp_enabled` 及历史遗留键 | 三套规则拼在一次遍历里 |
| `remoteForViewerCtx` | 非管理员只保留 `dm_` 前缀键 | 反向白名单 |
| `RemoteFormPage.collectParams` | 前端剔除 `dm_` 前缀，其余键需另有提交路径 | 又一份手工白名单 |
| `handleUpdateRemote` | 记录只能从 `existing`（存储）读，不能从请求体读 | 猜来源 |

每一处都在重复回答同一个问题：这个键属于哪一侧。四处规则各自维护，任一处漏掉
就是一次线上 bug。

---

## 2. 问题成因

### 2.1 已修复的三轮 bug 是同一个症状

远端默认参数特性引入 `dm_defaults_disabled` 后，连续三轮 review 在同一处发现问题：

1. **第一轮**：拒绝的默认值仍留在 params 里 → sftp 远端照旧生效（`params` 才是 rclone 的事实来源）。
2. **第二轮**：更新时省略 `defaults_disabled` 走「保留存储」分支，却从请求体反推记录 → 开关被静默撤销。
3. **第三轮**：前端把整个 params（含旧的 `dm_defaults_disabled`）原样回传 → 后端把请求自己带的副本当成存储决定。

三次的表层现象不同（删除、覆盖、回传），根因相同：**params 这一个 map 里存在
两种权威数据，而没有任何结构性标记能区分它们**。修法只能是「前端记得剔除、
后端记得改读 existing」，即每一步都靠人记住。

### 2.2 只要还共用 map，这类 bug 就不会停

下一个高风险键是 `dm_path_*`。它已经在多个位置被特殊处理：

- 前端 `pathAlias` / `pathPrefix` 两个独立 state，提交时手工写回 `dm_path_*`；
- 后端 `validateRemote` 里校验两者同现、不能相同、actual 不能以 display 开头；
- 出口 `remoteForViewerCtx` 依赖 `dm_` 前缀向普通用户暴露。

同样的「谁说的算」问题在这里只是还没被触发。任何新增控制面键（远端标签、
配额、维护窗口……）都会复制一遍这个模式。

---

## 3. 修改方案

### 3.1 目标

1. `params` 成为**纯粹的 rclone 参数**：只有 `[remote_defaults.*]` 与用户填写的
   连接参数，不含任何控制面数据。
2. 控制面数据成为 `model.Remote` 的**独立字段**，来源可判定、无需白名单。
3. 记录（`DefaultsDisabled`）可安全降级为**纯展示投影**，不再是运行时权威。

### 3.2 具体改动

#### 阶段一：把控制面键提升为结构字段

`model.Remote` 新增字段（JSON 名与前端一致，`params` 中不再出现）：

| 现位置 | 新位置 | 说明 |
|---|---|---|
| `params.dm_region` | `Region string` | 已是所有调度的输入，独立后 `remoteRegion()` 不再解析 map |
| `params.dm_path_display` | `PathDisplay string` | 与 `PathActual` 成对，校验移到结构层 |
| `params.dm_path_actual` | `PathActual string` | 同上 |
| `params.dm_defaults_disabled` | `DefaultsDisabled []string` | 从逗号串变成结构化列表 |
| `params.sftp_enabled` | `SFTPEnabled bool` | 同时消除「裸键 vs dm_」的不一致 |
| `params.local_root` | `LocalRoot string` | |
| `params.dm_key_file` | `KeyFileSource string` | 与 `key_pem` 区分：后者是真参数 |

存储侧两种选择：

- **A. 新列**（推荐）：需要一次 schema 迁移，但查询、索引、类型都正确。
  `dm_region` 尤其值得独立成列——调度按 region 过滤，从 JSON 里读既慢又没法建索引。
- **B. 仍存在 params 的保留命名空间**：不动 schema，但把前缀统一改成 `dm_`
  （含 `sftp_enabled` / `local_root` 等），并把「剔除」收敛到一个函数。
  这是低风险过渡态，不能解决根本问题。

建议先做 A 的 `Region` 与 `DefaultsDisabled`（收益最大、语义最清晰），
其余键可分批迁移。

#### 阶段二：由结构推导，而不是手工剔除

迁移完成后，以下代码可以**删除**而非修改：

| 现有代码 | 处理 |
|---|---|
| `IsControlPlaneParam` / `ControlPlaneParamPrefix` | 删除，params 里不再有控制面键 |
| `remoteRCParams` 中的 `dm_` 剔除循环 | 删除 |
| `remoteForViewerCtx` 的 `dm_` 白名单 | 改为按字段输出：普通用户给 `Region` / `PathDisplay`，不给 params |
| 前端 `collectParams` 的 `isControlPlaneParam` | 删除，params 天然干净 |
| `handleUpdateRemote` 里「记录只能从 existing 读」的注释与分支 | 删除，`DefaultsDisabled` 是独立字段，语义自明 |

这才是「结构性终点」：不是再补一次两边都堵，而是让错误的数据形状无法表达。

#### 阶段三：让拒绝记录降级为投影

`applyDeclinedDefaults` 目前在拒绝时删除 params 中的键。迁移完成后这个删除
仍然需要（`params` 依然决定 rclone 行为），但**记录本身不再参与运行时判断**：

- 「操作员拒绝」= 该键不在 params 且记录里有；
- 「从未有过」= 该键不在 params 且记录里没有。

两者在 params 里同形，因此记录仍需保留——但它是**展示用**的，只服务于 UI 的
「已关闭」标注，不再用于任何写路径的决策。

### 3.3 push fallback 需要版本化，而不是「键缺失即注入」

这是记录无法降为零投影的**唯一**原因。

`remoteRCParams` 现在的规则是：params 里没有这个键，就注入默认值。于是
「操作员主动拒绝」和「远端创建于该特性之前」在 params 里同形，必须靠记录区分。

要让 fallback 与之解耦，改为**一次性迁移标记**：

1. 新增 `Remote.ParamsSchemaVersion int`（或 `DefaultsAppliedAt`）。
2. fallback 只对 `version < N` 的远端生效；远端一旦被显式保存过，
   `version` 提升到 N，此后不再注入任何缺省值。
3. 升级路径：启动时不做批量改写；每个远端在**下一次自然保存**时升级，
   或由运维执行一次显式迁移任务（推荐后者，行为可预期）。

这样：

- 「键缺失」在 version ≥ N 的远端上**只表示拒绝或未设置**，不再需要和 fallback 区分；
- 记录彻底变成纯投影，甚至可以删掉；
- 代价是多一个整数字段，但它**有终点**：所有远端升到 N 之后，
  fallback 代码路径即可删除，不像现在的永久双写。

`no_check_bucket` 这类「缺了会失败」的兜底项要单独评估：迁移期间必须保证
存量远端仍带兜底，否则会出现上传 `TooManyBuckets`。建议把这类键归为
「强制默认」（不可拒绝，直接写入 params），与可拒绝的调优项分开管理，
避免用 fallback 承担正确性职责。

---

## 4. 影响面

| 层次 | 改动 |
|---|---|
| `model.Remote` | 新增字段；`IsControlPlaneParam` 移除；`DefaultsDisabled()` 改为字段读取 |
| 存储 | 阶段一选 A 需迁移；选 B 无需迁移 |
| `internal/api` | `remoteRCParams`、`remoteForResponse`、`remoteForViewerCtx`、`validateRemote`、创建/更新 handler |
| `internal/agent` | 白名单不变（它只消费 rclone 参数，天然不受影响） |
| 前端 | `RemoteFormPage` 去掉 `dm_` 剔除与别名回写；类型定义新增字段 |
| OpenAPI | `Remote` schema 变化，需同步 `TestOpenAPIDescribesEverySchemaField` |
| dmctl / 其他客户端 | **破坏性变更**：读取 `params.dm_region` 的脚本会失效，需评估兼容层 |

破坏性影响是本方案最大的成本。若短期内无法承担，退而求其次：

- **过渡方案**：保留 params 结构，但把「哪些键属于控制面」收敛为**唯一一个函数**，
  前端通过 API 拿到这份清单（而不是各自硬编码 `dm_` 前缀）；同时统一前缀，
  把 `sftp_enabled` / `local_root` / `dm_key_file` 改为 `dm_` 开头。
- 这不能消除问题，但把「四处规则各自维护」变成「一处规则向两侧分发」，
  至少不会再出现前端剔除与后端读取不一致的情况。

---

## 5. 建议的推进顺序

1. **先做过渡方案的后半段**：统一控制面键前缀，把 `sftp_enabled` 等改为 `dm_`。
   改动小、无破坏性，立刻消除「白名单只覆盖一半」的问题。
2. **再做 `dm_region` 独立成列**：收益明确（调度查询、索引），且可以保留
   params 里的副本一段时间做双读校验。
3. **然后做 `DefaultsDisabled` 独立字段**，配合 fallback 版本化。
4. **最后**清理 `IsControlPlaneParam` 等补偿机制。

不建议一次性完成：涉及存储迁移、OpenAPI schema、前端表单、可能的对外客户端兼容，
风险集中且难以回滚。

---

## 6. 为什么现在只记录、不实施

本议题与「远端默认参数」特性是**正交**的：该特性已通过三轮 review 收敛，
当前实现自洽（前端剔除 + 后端读 existing + 显式提交空数组 + 拒绝时删键），
测试覆盖了全部已发现的失败路径。

把结构性重构塞进同一个提交会：

- 让一次可审查的变更变成跨层重构，review 成本大幅上升；
- 与特性本身的回滚边界混淆（出问题时无法单独回退其一）；
- 在 fallback 尚未版本化之前，先拆记录字段会放大而不是缩小风险。

因此本文只作为**后续独立议题**的需求与方案记录。
