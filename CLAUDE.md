# DataFlux

数据同步控制面：Server（HTTP 8080 / Agent gRPC 9090 / metrics 9091）+ Agent（rclone 执行器）+ PostgreSQL + Redis。
代码约定：Go 1.25、rclone 1.74.4、前端 React（web/）、CLI（cmd/dmctl）。

## 环境速查

| 环境 | 控制台 / API | 说明 |
|---|---|---|
| local | `http://127.0.0.1:8080` | `./deploy/local/up.sh` 启动，IAM 关闭，匿名管理员 |

远程环境的地址与凭据由部署环境提供，不要写入仓库。

## 数据库

| 用途 | DSN | 备注 |
|---|---|---|
| 本地开发 | `postgres://dataflux:dataflux123@127.0.0.1:5432/dataflux?sslmode=disable` | Docker Compose；本机 psql 太旧时走 `docker exec dataflux-postgres psql ...` |
| 集成测试 | `postgresql://dataflux:dataflux123@localhost:5432/dataflux_server_test?sslmode=disable` | 设为 `DATAFLUX_TEST_PG_DSN` |

**安全红线**：PG 集成测试会 TRUNCATE 表，`DATAFLUX_TEST_PG_DSN` 绝不能指向正在运行的 Server 或生产库；
`.env`、任何真实密码和 token 都不得提交。

## 常用命令

```bash
./deploy/local/up.sh            # 起 PG + Redis + migrate + Server
./deploy/local/down.sh          # 停；日志在 /tmp/dataflux-local/
make fmt && make lint && make test
make check                      # lint + lint-logs + test
make proto-check                # 改 proto 后必须
make build                      # 重建前端并编译全部程序
DATAFLUX_TEST_PG_DSN=... make test-postgres
```

## 提交约定

分支名 `type/kebab-slug`，提交信息英文 conventional commits：`fix(agent): harden heartbeat reads`。
设计/实施/复盘文档用中文写在 `docs/*.md`。

**修根因，不打补丁、不做兜底方案**（不加 defensive fallback、兼容分支、临时特判）。
