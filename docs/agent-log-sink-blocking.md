# Agent 同步日志 sink 阻塞（2026-12-21 Worker 掉线根因）

- 记录日期：2026-12-21
- 状态：已在本分支修复（`internal/logging` 有界异步 sink）

## 背景

2026-12-21 prod 节点 `worker-node-09` 出现两次约 4–5 分钟的控制面卡顿
（心跳间隔 292s / 210s），Server 将 Worker 判为离线。

Worker 日志能直接看到同步日志写阻塞：

- `agent control stream watchdog triggered` 的 JSON 内部 `time` 为
  `15:06:14.404`，但 journald 直到 `15:10:06` 才收到该条日志（晚约 232s）；
  日志写返回后 `cancel()` 才执行。
- 该节点同期 `rclone rcd` 高负载、`sharedfs_ec` `_core_sync_loop` 出现秒级延迟，
  本机 I/O 抖动明显。

## 事故链路

1. 节点 iowait，journald 收日志变慢，Worker 的 stderr 写阻塞；
2. `internal/logging` 使用 `zapcore.Lock(zapcore.AddSync(os.Stderr))`，阻塞的
   write 一直占着 zap 的全局锁；
3. `sendLoop` 每次 `stream.Send` 成功后同步调用 `logSentEnvelope`（心跳会打
   `agent heartbeat sent` Info 日志），因此卡在日志写，后续所有控制面消息都发
   不出去；
4. `lastSend` 不再更新，watchdog 触发；但 watchdog 的 Warn 日志也在等同一把
   锁，直到日志恢复才 `cancel()` 并重连；
5. Server 收不到心跳，将 Worker 判为离线。

心跳读路径改 `readDB`、小时级清理移出心跳循环属于防御性加固，目前没有证据
表明 SQLite 写连接或清理在本次事故中卡住过。

## 修复

`internal/logging/logging.go` 在未显式配置 `Writer`（生产默认 stderr）时，使用
`asyncLogWriter`：

- `Write` 只把编码后的日志行复制进容量为 1024 的有界 channel，队列满时丢弃并
  在原子计数器里计数，不阻塞调用方；
- 独立 goroutine 从 queue 取出写入 stderr/journald；
- `Sync` 通过队列屏障等待此前已入队的日志写完，再调用底层 sink 的 `Sync`；
- `zapcore.Lock` 里只剩复制和入队，`sendLoop`、心跳、watchdog、`Run` 的重连
  都不会再被卡住的日志 sink 阻塞；
- 丢弃计数通过 `logging.DroppedLogLines()` 暴露：Agent 的本地 `/metrics`
  导出 `dataflux_agent_log_lines_dropped_total`，Server 的 observability registry
  导出 `dataflux_log_lines_dropped_total`。

回归测试：

- `TestAsyncLogWriterDoesNotBlockWhenSinkStalls`：sink 阻塞时 `Write` 立即返回，
  队列满后丢弃并计数；
- `TestAsyncLogWriterSyncFlushesQueuedLines`：`Sync` 会写出已入队日志；
- 显式传入自定义 `Writer` 的测试/嵌入场景保持同步写，不影响现有日志测试。

## 说明

Agent 继承的 fd 2 是阻塞模式，Go 无法对它设置写超时（`SetWriteDeadline` 会返回
`ErrNoDeadline`），所以只能从写入架构上解耦，不能靠给 stderr 写加超时。
日志 sink 持续阻塞时，超过队列容量的日志会被丢弃（由 writer 计数），以避免
控制面被日志拖死。队列按条数（1024 条）限制而不是按字节，后续不要再打超大
单行日志（历史上出现过 1.4MB 的 rclone params 日志），否则 sink 卡住时队列
内存占用会被单行大小放大。
