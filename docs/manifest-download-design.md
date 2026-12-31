# 本地上传清单文件下载 — 设计

日期：2026-11-11
状态：待评审

## 1. 背景

用户在创建任务时通过 `POST /api/tasks/{id}/paths-file` 上传的清单文件，目前只保存在
Server 的 `UploadTempDir`（`internal/api/artifact_paths.go`）。导入完成后文件被刻意保留，
但只打日志、没有清理策略（`keepManifestUploadTemp` 的 TODO），也没有任何下载入口。

需求：本地上传的清单文件支持下载。清单在导入的同时异步保存到 S3 兼容对象存储并设为
`public-read`，任务详情页直接点击链接下载。

## 2. 目标与非目标

目标：

- 本地上传的清单在任务详情页可下载。
- S3 上传失败不影响清单导入和任务传输。
- 删除任务时清理对象；重新上传清单时只保留当前版本。
- 未配置对象存储时功能关闭，行为与现在完全一致。

非目标：

- 不回填历史任务（旧临时文件无法可靠对应到任务）。
- 不提供清单版本历史，只保留当前版本。
- 不支持浏览器直传 S3（导入必须在 Server 侧切分清单）。
- 不把公开 URL 写入任务 JSON；下载统一经过鉴权后的 302。

## 3. 已确认的决策

| 决策点 | 结论 |
|---|---|
| 权限模型 | 公开直链（`public-read` 对象） |
| 对象存储 | 已有 S3 兼容存储，endpoint/bucket/region/AK/SK 可配置 |
| 保留策略 | 随任务生命周期：删除任务时删除对象 |
| 上传失败语义 | 不影响导入；任务上记录状态，并清理本地副本，失败后需重新上传清单 |
| 配置方式 | 全部走环境变量（与 `UploadTempDir` 一致，避免密钥落 TOML/ConfigMap） |

公开直链的风险与缓解写在「安全与错误处理」一节。

## 4. 总体架构

新增包 `internal/manifeststore`，把对象存储细节与 API 层隔离：

```go
type Store interface {
    Upload(ctx context.Context, key string, r io.ReaderAt, size int64, opts UploadOptions) error
    Delete(ctx context.Context, key string) error
}
```

- `internal/manifeststore/s3.go`：基于 `aws-sdk-go-v2` 的 `s3` 和 `feature/s3/manager`
  实现。10 GiB 上限的清单必须使用 multipart upload，`s3.PutObject` 单次请求有 5 GiB
  限制，因此用 manager 并配置 16 MiB part、并发 3。
- `Server` 新增字段 `ManifestStore manifeststore.Store`。为 nil 表示功能未配置。
- key/URL 生成是纯函数，便于单元测试；URL 拼接时对 key 做路径转义。
- 任务删除复用 `Scheduler.OnTaskDeleted` 钩子；主备切换复用
  `OnBecomeLead`/`OnLoseLead`（已有 `RecoverInterruptedLocalManifestImports` 先例）。

依赖变更：`go.mod` 增加 `github.com/aws/aws-sdk-go-v2/{config,credentials,service/s3,feature/s3/manager}`，
并执行 `go mod vendor`（仓库使用 vendor 目录）。这是本设计唯一明显增重的依赖。

## 5. 数据模型

迁移 `000056_tasks_manifest_download`，`tasks` 表新增：

| 列 | 类型 | 说明 |
|---|---|---|
| `manifest_download_status` | `TEXT NOT NULL DEFAULT ''` | `''` / `uploading` / `ready` / `failed` |
| `manifest_object_key` | `TEXT NOT NULL DEFAULT ''` | S3 key，内部字段，不出现在 JSON |
| `manifest_upload_temp_path` | `TEXT NOT NULL DEFAULT ''` | 本地副本路径；终态（ready/failed）后清空并在本机删除文件，内部字段 |
| `manifest_download_error` | `TEXT NOT NULL DEFAULT ''` | 面向用户的简短错误，不含 endpoint/凭证 |
| `manifest_download_updated_at` | `TIMESTAMPTZ` | 中断恢复/超时判定 |

同时更新 `migrations/migrations.go` 的 `LatestVersion` / `RequiredVersion` 为 56。

`model.Task` 新增：

```go
ManifestDownloadStatus    string    `json:"manifest_download_status,omitempty"`
ManifestDownloadError     string    `json:"manifest_download_error,omitempty"`
ManifestObjectKey         string    `json:"-"`
ManifestUploadTempPath    string    `json:"-"`
ManifestDownloadUpdatedAt time.Time `json:"-"`
```

状态只在**本地上传**路径产生。远程清单、扫描清单、diff 清单以及 S3 未启用时保持空值，
UI 不显示下载入口。

### 状态机

```text
本地清单接收成功 ──> uploading ──成功──> ready
                       │
                       ├─失败/中断──> failed ──重新上传清单──> uploading
                       └─任务删除──> 删除对象与本地副本
```

所有状态写入使用定向 UPDATE，不使用整行 `UpdateTask`，避免与调度器的进度更新互相覆盖。
同一条任务的上传在进程内串行化：新上传或删除任务前先取消并等待旧上传协程退出，因此旧协程
不会覆盖新一次上传的状态。主备切换时旧主机会在 `OnLoseLead` 中取消上传，新主机在
`OnBecomeLead` 中把陈旧的 `uploading` 标成 `failed`；跨进程的最后一刻写入不会造成状态
倒退（最坏情况是一次重试）。

`manifest_object_key` 只在**新上传成功时**才切换。重新上传期间它仍指向旧对象；由于状态是
`uploading`，下载入口暂时不可用。新上传失败时旧对象不被删除，仍可由删除任务清理；新上传
成功后才删除旧对象。

## 6. 上传流程

1. `handleUploadPathsFile` 确认是本地文件上传（`sourceFS == ""` 且 `tmp != nil`）后，
   生成 key：

   ```text
   {prefix}/{taskID}/{32字节随机token}/manifest{原扩展名}
   ```

   任务 ID 是时间戳、可猜，随机 token 保证公开 URL 不可枚举。

2. `tmp.Stat()` 得到大小，写入 `uploading` 和临时文件路径，并把上传协程注册到
   `Server.manifestUploads`（结构类似 `manifestImports`，支持取消和等待）。新 key 暂存在
   注册表项中，**不**覆盖 `manifest_object_key`。

3. 上传协程用 `io.NewSectionReader(tmp, 0, size)` 读取，不影响导入协程对同一个
   `*os.File` 的顺序读取。两边并发读同一文件。

4. 成功：把 `manifest_object_key` 切换为新 key、写 `ready`、清错误、清空临时路径、删除旧
   key、删除本地临时文件。这会消掉现有 `keepManifestUploadTemp` 的 TODO。

5. 失败：SDK 自带重试之外再做 2 次退避重试，最终写 `failed` + 通用提示，删除本地文件并
   清空 `manifest_upload_temp_path`（失败后由重新上传清单重试）；完整错误只进服务端日志。
   整次上传有 6 小时预算，超时同样写 `failed`（「上传超时，请重新上传清单」），否则任务
   会永远停在 `uploading` 且没有出口。

6. 重新上传清单：
   - 取消并等待旧上传协程；
   - 使用新 key 从 `uploading` 开始，旧 key 保持原值；
   - 新上传成功后才切换 key 并删除旧对象；
   - 新上传失败时旧 key 仍在任务上，但状态为 `failed`，下载入口不可用；旧对象可由删除任务
     清理。

7. 删除任务：
   - `handleDeleteTask` 取消并等待上传协程；被取消的上传协程在退出前 best-effort 删除自己
     的 pending key（manager 会 abort 未完成的 multipart）；
   - `OnTaskDeleted` 中 best-effort 删除 `manifest_object_key`（当前对象）和本地临时文件。

8. 主备切换：
   - `OnLoseLead` 取消上传协程、标记 `failed` 并删除本地副本（「上传中断，请重新上传清单」）；
   - `OnBecomeLead` 把陈旧的 `uploading` 标成 `failed`，清空 `manifest_upload_temp_path`
     （旧 Pod 的磁盘路径在本 Pod 不可读），避免永久停留。

### 对象元数据

| 元数据 | 值 |
|---|---|
| `Content-Type` | `text/plain; charset=utf-8` |
| `Content-Disposition` | `attachment; filename*=UTF-8''<encoded>` |
| `Cache-Control` | `public, max-age=31536000, immutable` |
| `x-amz-acl` | `public-read`（可通过配置置空，依赖 bucket policy） |

key 是随机且不可变的，因此可以使用强缓存。

## 7. API

一个 passthrough 操作，沿用 `openapi.go` 中 `huma.Register` + `humago.Unwrap` 的现有模式。

### GET /api/tasks/{id}/manifest-file

- 使用 `loadTaskForRead` 校验 owner/admin/公开任务/`?share=` token。
- 非本地上传（`ManifestFileName == ""` 或 `ManifestSource != ""`）→ 404。
- `uploading` / `failed` → 409，body 说明当前状态。
- `ready` → `302 Location: <public URL>`。
- 响应头 `Cache-Control: no-store`。
- 浏览器随后直接向 S3 下载，不占 Server 带宽。使用导航跳转而非 fetch，因此 S3 侧不需要
  CORS 配置。

归档失败后不再提供「重试上传」接口：所有失败路径都会删除本地副本并清空
`manifest_upload_temp_path`，重试的实际入口是重新上传清单（`POST
/api/tasks/{id}/paths-file`），它会以新的 object key 重新归档。

## 8. 前端

- `web/src/api/types.ts`：任务类型增加 `manifest_download_status`、`manifest_download_error`。
- `TaskDetailPage` 的「清单信息」卡片中，`清单来源` 在本地清单时的展示：

| 状态 | 展示 |
|---|---|
| `ready` | `本地上传 · <文件名>` 变为可点击下载链接，分享链接自动带 `?share=` |
| `uploading` | `清单文件上传中…` |
| `failed` | `清单文件上传失败` + 提示「请重新上传清单」，不提供归档重试按钮 |
| `''` | 保持现有的纯文本，不显示入口 |

下载使用普通 `<a href>`，不需要 JS 下载逻辑。

## 9. 配置

全部通过环境变量，与 `DATAFLUX_SERVER_UPLOAD_TEMP_DIR` 的现有做法一致：

| 变量 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| `DATAFLUX_MANIFEST_S3_ENDPOINT` | 否 | — | 原生 AWS S3 可留空（SDK 默认 endpoint）；MinIO/Ceph 等 S3 兼容存储需填 |
| `DATAFLUX_MANIFEST_S3_REGION` | 否 | `us-east-1` | |
| `DATAFLUX_MANIFEST_S3_BUCKET` | 是 | — | **启用开关**；为空则功能关闭 |
| `DATAFLUX_MANIFEST_S3_ACCESS_KEY` | 否 | — | 为空则走 SDK 默认凭证链 |
| `DATAFLUX_MANIFEST_S3_SECRET_KEY` | 否 | — | |
| `DATAFLUX_MANIFEST_S3_PREFIX` | 否 | `dataflux/manifests` | key 前缀 |
| `DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL` | 是 | — | 公网访问域名，可指向 CDN |
| `DATAFLUX_MANIFEST_S3_ACL` | 否 | `public-read` | 对象公开直链，无需 bucket policy；显式置空表示不发 ACL 头、由 bucket policy 提供公共读（ACL 被禁用的存储） |
| `DATAFLUX_MANIFEST_S3_FORCE_PATH_STYLE` | 否 | `true` | S3 兼容存储通常需要 |

启动校验：

- bucket 为空：功能关闭，不创建 store，不发任何 S3 请求。
- bucket 非空：public_base_url 必须能解析为 http(s) URL；endpoint 非空时也必须能
  解析为 http(s) URL（为空则走 AWS 默认 endpoint）；region 非空；prefix 做 `/`
  归一化；否则 `log.Fatalf`，避免运行后才发现链接是坏的。

部署侧：创建 bucket，给该前缀配置公共读，或允许对象 ACL；建议额外配置一条 lifecycle
作为对象删除失败时的兜底（例如 90 天）。

> **暴露面提醒**：下载地址是公开对象 URL，持有链接的人无需认证即可反复下载，而
> 清单内容是一份完整的源端文件路径列表。部署时请确认该 bucket/前缀确实应对外
> 公开，并使用独立 bucket/前缀、禁止列目录、配置 lifecycle；不要把链接写进日志、
> 工单或公开文档。

### 部署位置

**Kubernetes（`deploy/deploy.sh --mode=k8s`）**

在 `deploy/.env` 中填写不带 `DATAFLUX_` 前缀的 `MANIFEST_S3_*`：

| `.env` 变量 | 落在 |
|---|---|
| `MANIFEST_S3_ENDPOINT` / `REGION` / `BUCKET` / `PREFIX` / `PUBLIC_BASE_URL` / `ACL` / `FORCE_PATH_STYLE` | ConfigMap `dataflux-manifest-s3` |
| `MANIFEST_S3_ACCESS_KEY` / `SECRET_KEY` | Secret `dataflux-secrets` 的 `manifest-s3-access-key` / `manifest-s3-secret-key` |

`deploy.sh` 用 `kubectl create ... --dry-run=client -o yaml | kubectl apply -f -`
生成/更新这两个对象；`deploy/k8s/03-dataflux.yaml` 用 `configMapKeyRef` /
`secretKeyRef` 映射成上表中的 `DATAFLUX_MANIFEST_S3_*`，所有引用都是 `optional`，
因此手工 apply 示例清单（未经 deploy.sh）也不会阻止 Pod 启动。

- `MANIFEST_S3_BUCKET` 为空时功能关闭，其余值（包括空凭证）不会被读取。
- `MANIFEST_S3_ACL` 未定义时默认 `public-read`，与服务端默认值一致；显式留空表示
  不发送 ACL 头、改由 bucket policy 提供公共读。MinIO 等 S3 兼容存储会拒绝
  `x-amz-acl`，AWS S3 的桶开启「阻止公共访问」后 `public-read` 也会失败，这两类
  存储必须显式留空。
- AK/SK 同时留空表示使用 SDK 默认凭证链（IRSA / 节点角色）；只填一个时
  `deploy.sh` 会在操作集群前报错。
- 使用 Helm values 管理部署时，需要把上述 ConfigMap/Secret 字段同步到 Helm，仓库示例清单不会自动生效。

**本地（`deploy/deploy.sh --mode=local --s3`）**

`--s3` 启动 docker-compose 中的 MinIO（API `9000`、Console `9001`），
`minio-init` 创建 `dataflux-manifests` 桶并设置匿名下载策略。Server 收到：

```text
DATAFLUX_MANIFEST_S3_ENDPOINT=http://127.0.0.1:9000
DATAFLUX_MANIFEST_S3_BUCKET=dataflux-manifests
DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL=http://127.0.0.1:9000/dataflux-manifests
DATAFLUX_MANIFEST_S3_ACL=            # MinIO 不支持对象 ACL
DATAFLUX_MANIFEST_S3_ACCESS_KEY=minioadmin
DATAFLUX_MANIFEST_S3_SECRET_KEY=minioadmin
```

已有外部 S3 时不要加 `--s3`，直接导出 `DATAFLUX_MANIFEST_S3_*` 后运行
`./deploy/local/up.sh`。详见 [`local-development.md`](local-development.md)。

## 10. 安全与错误处理

- 公开对象的访问风险按已确认方案接受。缓解：
  - key 含 128 位随机 token，不可枚举；
  - 使用独立前缀，bucket 不授予列目录权限；
  - 对象带 `Content-Disposition: attachment`；
  - 任务删除即删除对象；
  - bucket lifecycle 兜底。
- 公开 URL 不写入任务 JSON，避免列表接口、日志、SSE 事件泄漏。
- `manifest_download_error` 只保存固定用户文案；endpoint、bucket、S3 原始错误只进日志。
- S3 故障不影响导入；状态可见，需重新上传清单来完成归档。
- 重新上传失败时状态会变为 `failed`：旧对象仍保留，但不再作为该任务的下载入口
  （清单内容已被新上传替换），用户需要重新上传清单一次。
- 失败/中断的上传临时文件随即删除并清空 `manifest_upload_temp_path`：主备切换后该路径
  指向旧 Pod 的磁盘，无法用于重试，保留只会占满 Server 磁盘。未配置 S3 时导入结束后同样
  直接删除临时文件。
- 未配置 S3 时零行为变化。
- 不记录、不输出 AK/SK。

## 11. 测试

- `manifeststore`：
  - key/URL 生成、扩展名处理、前缀归一化；
  - 用 `httptest` 假 S3 断言 path-style URL、ACL、Content-Type/Content-Disposition 头。
- API（注入 fake store）：
  - 上传成功 → `ready`，任务照常导入；
  - 上传失败 → `failed`，任务不受影响；
  - 终态（ready/failed）后本地副本被删除、`manifest_upload_temp_path` 被清空；
  - 下载 `302` / `409` / `404`；
  - share token 可下载，无权限用户 404；
  - 删除任务触发 `Delete`；
  - 重新上传成功后切换 key 并删除旧 key；
  - 新旧上传串行化：新上传启动前旧协程已退出，旧协程不能覆盖新状态。
- Store（PG 测试）：新列读写；定向更新不会覆盖同行的其他字段。
- 前端：ready/uploading/failed 三态、failed 提示重新上传清单、分享链接带 `share`。
- 可选：本地 MinIO 手工验证 multipart（自动化测试使用假 S3）。

## 12. 实施顺序

1. 配置读取与校验、`internal/manifeststore` 包及单测。
2. 迁移 56、model/store 字段与定向更新。
3. 上传协程、注册表、删除/主备切换钩子。
4. 下载接口与 OpenAPI 描述。
5. 前端三态与 failed 提示。
6. 端到端验证（fake store + 可选 MinIO）。

## 13. 备选方案

- **导入完成后再上传**：实现简单，但 10 GiB 文件会让导入完成时间翻倍，S3 慢会拖住任务进入
  running，与「上传失败不影响导入」冲突。
- **Server 流式代理下载**：不引入 S3，但受 Pod 重启、多副本、本地清理影响，无法做到
  「任务在就能下载」；与已确认的 public-read 直链不符。
- **复用现有 remote 配置**：管理员可在 UI 维护，但 remote params 明文存 DB 且会下发给
  Agent，删/改 remote 会影响下载，控制面依赖数据面配置，不采用。