# 使用 HTTP 服务器加速工具下载

## 概述

为了避免每次 `make tools` 都从外网下载工具（buf, protoc-gen-go, protoc-gen-go-grpc, rclone），我们支持从内部 HTTP 服务器下载预编译的二进制文件。

## 工作原理

1. 使用脚本将所有工具预编译/下载到本地目录
2. 将这些文件上传到内部 HTTP 服务器
3. 配置 `TOOLS_HTTP_SERVER` 环境变量指向该服务器
4. `make tools` 会优先从 HTTP 服务器下载，失败时自动回退到原有方式

## 快速开始

### 1. 准备工具文件

在有外网访问的机器上运行：

```bash
# 准备所有工具（输出到 ./tools-server-files 目录）
./scripts/prepare-tools-server.sh

# 或指定输出目录
./scripts/prepare-tools-server.sh /path/to/output
```

生成的文件：
```
tools-server-files/
├── buf-v1.47.2-linux-amd64
├── protoc-gen-go-v1.36.6-linux-amd64
├── protoc-gen-go-grpc-v1.5.1-linux-amd64
└── rclone-1.74.4-linux-amd64
```

### 2. 上传到 HTTP 服务器

将 `tools-server-files/` 目录中的所有文件上传到你的 HTTP 服务器。

**目录结构示例：**
```
http://your-server.example.com/tools/
├── buf-v1.47.2-linux-amd64
├── protoc-gen-go-v1.36.6-linux-amd64
├── protoc-gen-go-grpc-v1.5.1-linux-amd64
└── rclone-1.74.4-linux-amd64
```

### 3. 配置 HTTP 服务器地址

**方法 1：环境变量（推荐）**
```bash
export TOOLS_HTTP_SERVER=http://your-server.example.com/tools
make tools
```

**方法 2：修改 Makefile**
```makefile
# 在 Makefile 中修改默认值
TOOLS_HTTP_SERVER ?= http://your-server.example.com/tools
```

**方法 3：Make 命令行参数**
```bash
make tools TOOLS_HTTP_SERVER=http://your-server.example.com/tools
```

### 4. 使用

```bash
make tools        # 从 HTTP 服务器快速下载
make rclone-tool  # 下载 rclone
```

## 更新工具版本

### 1. 修改 Makefile 中的版本号

```makefile
BUF_VERSION ?= v1.48.0  # 更新版本
PROTOC_GEN_GO_VERSION ?= v1.37.0
PROTOC_GEN_GO_GRPC_VERSION ?= v1.6.0
RCLONE_VERSION ?= 1.75.0
```

### 2. 重新准备工具

```bash
# 设置新版本
export BUF_VERSION=v1.48.0
export PROTOC_GEN_GO_VERSION=v1.37.0
export PROTOC_GEN_GO_GRPC_VERSION=v1.6.0
export RCLONE_VERSION=1.75.0

# 生成新版本的工具
./scripts/prepare-tools-server.sh ./tools-server-files-new
```

### 3. 上传新文件到 HTTP 服务器

```bash
scp tools-server-files-new/* user@your-server:/var/www/html/tools/
```

## 故障排查

### 下载失败

**症状：** `Failed to download from HTTP server, falling back to go install...`

**原因：**
1. HTTP 服务器不可访问
2. 文件路径不正确
3. 文件名不匹配

**解决方法：**
```bash
# 测试 HTTP 服务器连接
curl -I "$TOOLS_HTTP_SERVER/buf-v1.47.2-linux-amd64"

# 检查文件是否存在
curl -fsSL "$TOOLS_HTTP_SERVER/buf-v1.47.2-linux-amd64" -o /tmp/buf-test
file /tmp/buf-test

# 验证 TOOLS_HTTP_SERVER 变量
echo $TOOLS_HTTP_SERVER
```

### 文件权限错误

**症状：** `Permission denied` 或无法执行

**解决方法：**
```bash
# 确保服务器上的文件可读
chmod 644 /var/www/html/tools/*

# 确保本地下载后的文件可执行（Makefile 会自动处理）
ls -la .tools/
```

### 版本不匹配

**症状：** 工具运行失败或版本不正确

**解决方法：**
```bash
# 检查工具版本
.tools/buf --version
.tools/protoc-gen-go --version

# 清理并重新下载
rm -rf .tools/
make tools
```

### 支持多平台

修改 `prepare-tools-server.sh` 支持多平台：

```bash
PLATFORMS=("linux/amd64" "linux/arm64" "darwin/amd64" "darwin/arm64")

for platform in "${PLATFORMS[@]}"; do
    echo "Building for $platform..."
    PLATFORM="$platform" ./scripts/prepare-tools-server.sh "./tools-$platform"
done
```

## 常见问题

**Q: 是否需要将工具文件提交到 git？**  
A: 不需要。工具文件较大（~150MB），不建议提交到 git。使用 HTTP 服务器分发即可。

**Q: 可以使用对象存储（如 S3）吗？**  
A: 可以。只要提供 HTTP/HTTPS 访问即可，例如：
```bash
export TOOLS_HTTP_SERVER=https://your-bucket.s3.amazonaws.com/tools
```

**Q: 如何在离线环境使用？**  
A: 在有网络的机器上运行 `prepare-tools-server.sh`，然后将文件拷贝到离线环境的本地 HTTP 服务器。

**Q: 回退机制是否可靠？**  
A: 是的。如果 HTTP 下载失败，Makefile 会自动使用原有的 `go install` 方式，确保构建不会中断。
