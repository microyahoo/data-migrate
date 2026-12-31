# MR !254 独立 rcd 端到端验收

重切提交后，基于 `development` 的 schema 58 验证了升级至 61、拒绝带未结清分配或绑定命令的降级，以及清理后的降级与重新升级。18 个真实 Agent/rcd 进程用例全部通过。跨区远端清单含十万个文件，强杀 Agent 并重启后接管同一个作业，20 个分片全部成功，逐文件内容一致，Worker 配额释放。

以下为 2026-11-25 的历史验收。验收关注 Agent 离线时原 rclone 作业的去向、重连是否重复派发、取消是否生效，以及 Server 何时释放 Worker 配额。

**故障恢复。** 16 个真实 Agent 与 rcd 进程场景全部通过。使用 PostgreSQL 16、发布版 rclone 1.74.4 和 TCP 控制连接。

- Copy 运行中杀掉 Agent，并模拟 SQLite 尚未记住 job ID。新 Agent 在握手前找到原作业，握手后 Server 看到运行状态，同一 attempt 和 job 最终成功。
- Move 在 Agent 离线时完成，重连后源文件已移走，目标内容正确。离线取消、取消期间切主、首次派发前先送达取消、未投递启动过期后的停止意图清理均通过。
- rcd 换代且复用旧 job ID 时，Agent 未误停新作业。新 SQLite 无法领取旧分配。
- Size 终态及其结果可恢复。清单 copyfile 在退出、切主及 rcd 换代时按原作业身份结清。包含 20 万行的采样命令在切主后返回正确行数、样本及完整清单内容。

**大清单与实际落盘。** 两个区域、两台 Worker，通过 HTTP API 创建任务。每份清单 5,400,000 字节，包含十万个不同的 13 字节文件，另外在源目录放入一个清单外文件。验收核对每份目标内容、文件数、字节数、成功分片数及两台 Worker 的活跃配额。

- 同区上传清单、同区读取远端清单、跨区读取远端清单经 SFTP 传输均通过。分别产生 20 个成功分片，任务报告 100,000 个文件及 1,300,000 字节，清单外文件留在源端。
- 在跨区读取远端清单的十万文件任务中，使用 API 默认的每 Worker 同时执行 1 个分片。Server 确认 job 22 运行后，测试向执行 Agent 发出 SIGKILL 并启动新进程。两次独立运行分别在 43.38 秒和 42.31 秒完成，第二次捕获的原作业为 job 736。终态回执与重启前的 attempt、分配版本、执行代次和 job ID 一致，重试次数为 0，分片占用已释放。全部 20 片经 SFTP 传输，逐文件比对通过。首次编写断言时读取了分片的诊断字段，现按终态回执核对作业身份。
- 极限并发采用测试客户端显式请求的每 Worker 上限 100,000。Server、两个 Agent、两个 rcd 与 sshd 共用 4 CPU / 4 GiB，PostgreSQL 单独运行。跨区上传清单时测试容器发生 OOM kill，随后原 rcd 端口拒绝连接。取证时 12 片已成功、8 片待核验。将上传清单的内联预算从 1 MiB 降至 4 KiB 后另一次 OOM 时，1,334 片中 846 片成功、8 片待核验、480 片待派发。这两次均未取得全量内容校验结果。
- 在合并基线 `f11a912` 上用旧版受监督 Agent 重跑跨区上传清单：相同的 100,000 个文件、20 片、并发设置和 4 GiB 容器限制。基线容器的 OOM kill 计数也从 0 升到 1。取得现场后主动结束基线测试。该现象在合并前已存在；本次没有测量新旧模式各自的最低可用内存。

部分文件已搬迁时取消 Move，分片按取消收尾并释放 Worker 配额。Move 返回失败时，分片走普通重试流程。

独立 rcd 作业结果丢失时，管理员使用 `POST /api/shards/{id}/resolve-rcd-assignment`，已通过路由及 IAM 管理员权限测试。前端测试用模拟 API 覆盖结果丢失和分配版本变更后重新核验。

**部署边界。** 裸机安装和旧 Worker 迁移通过脚本沙箱用例。进程测试以真实 rcd PID 模拟 systemd MainPID 查询，未覆盖生产 systemd 拉起、真实多机 NFS 或断电时磁盘持久性。SFTP 使用回环网络，不能据此估算跨机吞吐量。

在具有回环 SSH 的 Linux 测试环境中，将 `DATAFLUX_PG_DSN`、`DATAFLUX_TEST_PG_DSN` 指向可清空的一次性 PostgreSQL 16 测试库，将 `E2E_RCLONE_BINARY` 指向 rclone 1.74.4，然后运行以下命令。

```bash
make test-independent-rcd RCLONE="$E2E_RCLONE_BINARY"
export RUN_E2E=true E2E_INDEPENDENT_RCD=true RUN_MANIFEST_TRANSFER_SCALE=true
export E2E_INLINE_BATCH_BYTES=1048576
go test ./test/e2e -run '^TestE2ESuite$/^TestManifestTransferScaleRestart$' -count=1 -v -timeout 40m
go test ./test/e2e -run '^TestE2ESuite$/^TestManifestTransferScale(CrossRegion|RemoteList|RemoteListCrossRegion)?$' -count=1 -v -timeout 140m
E2E_INLINE_BATCH_BYTES=4096 go test ./test/e2e -run '^TestE2ESuite$/^TestManifestTransferScale$' -count=1 -v -timeout 40m
```
