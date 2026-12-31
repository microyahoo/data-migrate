# 工具下载加速配置

## 快速配置

为了加速 `make tools` 的执行速度，支持从内部 HTTP 服务器下载预编译的工具。

### 1. 准备工具文件（管理员操作一次）

```bash
# 在有外网的机器上执行
./scripts/prepare-tools-server.sh

# 将生成的文件上传到 HTTP 服务器
# 例如：scp tools-server-files/* user@server:/var/www/html/tools/
```

### 2. 配置服务器地址（开发者配置）

**推荐方式：设置环境变量**

```bash
# 在 ~/.bashrc 或 ~/.zshrc 中添加
export TOOLS_HTTP_SERVER=http://your-server.example.com/tools

# 或在项目根目录创建 .env 文件（需在 Makefile 中 include）
echo "TOOLS_HTTP_SERVER=http://your-server.example.com/tools" > .env
```

### 3. 使用

```bash
make tools        # 从 HTTP 服务器快速下载（1-5秒）
make rclone-tool  # 下载 rclone
```

## HTTP 服务器文件结构

服务器上应包含以下文件（使用 `prepare-tools-server.sh` 自动生成）：

```
http://your-server.example.com/tools/
├── buf-v1.47.2-linux-amd64
├── protoc-gen-go-v1.36.6-linux-amd64
├── protoc-gen-go-grpc-v1.5.1-linux-amd64
└── rclone-1.74.4-linux-amd64
```

## 前端 npm 依赖

`web/.npmrc` 使用公共 npm registry `https://registry.npmjs.org/`，并配置了连接重试参数，
避免繁忙构建节点上的临时断连导致 `npm ci` 失败。

如需切换到其他镜像，可用环境变量覆盖：

```bash
npm ci --registry=<registry-url>
NPM_CONFIG_REGISTRY=<registry-url> npm ci
```

## 故障排查

如果 HTTP 下载失败，Makefile 会自动回退到原有的 `go install` 方式，不会影响构建。

测试连接：
```bash
curl -I "$TOOLS_HTTP_SERVER/buf-v1.47.2-linux-amd64"
```

## 详细文档

完整文档请参考：[docs/tools-http-server.md](docs/tools-http-server.md)
