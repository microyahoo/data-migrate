SHELL := /bin/bash

GO ?= go
DOCKER ?= docker
BUF ?= $(CURDIR)/.tools/buf
PROTO_TOOLS_DIR ?= $(CURDIR)/.tools
BUF_VERSION ?= v1.47.2
PROTOC_GEN_GO_VERSION ?= v1.36.6
PROTOC_GEN_GO_GRPC_VERSION ?= v1.5.1
GO_PACKAGES ?= ./...
BINARY ?= dataflux-server
IMAGE_PREFIX ?= ghcr.io/microyahoo/dataflux
SERVER_IMAGE_NAME ?= server
MIGRATE_IMAGE_NAME ?= migrate
AGENT_IMAGE_NAME ?= agent
PLATFORM ?= linux/amd64
RCLONE_VERSION ?= 1.74.4
RCLONE ?= $(PROTO_TOOLS_DIR)/rclone
# HTTP server for pre-compiled tools (override with your own server)
TOOLS_HTTP_SERVER ?=
# Compare proto changes against origin/development for breaking changes.
# Override with BUF_BREAKING_AGAINST=.git\#ref=<commit> for local use if needed.
# MR CI compares the MR head against its merge-base with development. A CI
# runner only has this ref while the merge-base is materialized by the MR,
# which is not guaranteed. Compare against the checked-out MR head and let
# buf discover the configured input's parent semantics instead.
BUF_BREAKING_AGAINST ?= .git
WEBFILE_NAMESPACE ?= dataflux-agent
DMCTL_WEBFILE_NAMESPACE ?= dmctl
GIT_VERSION := $(shell git describe --tags --exact-match HEAD 2>/dev/null || git rev-parse --short=12 HEAD 2>/dev/null)
DIRTY_SUFFIX := $(shell test -z "$$(git status --porcelain --untracked-files=normal 2>/dev/null)" || echo -dirty)
VERSION ?= $(GIT_VERSION)$(DIRTY_SUFFIX)
DMCTL_VERSION := $(patsubst dmctl-%,%,$(VERSION))
SERVER_IMAGE := $(IMAGE_PREFIX)/$(SERVER_IMAGE_NAME):$(VERSION)
MIGRATE_IMAGE := $(IMAGE_PREFIX)/$(MIGRATE_IMAGE_NAME):$(VERSION)
AGENT_IMAGE := $(IMAGE_PREFIX)/$(AGENT_IMAGE_NAME):$(VERSION)

.PHONY: help tools rclone-tool proto proto-lint proto-breaking proto-check \
	agent-control-unit agent-control-race agent-control-integration agent-control-check server-integration e2e-k8s-failover e2e-result-lost \
	fmt fmt-check lint lint-logs build build-server local local-down k8s frontend web-test web-build web-e2e agent agent-release agent-publish migrate \
	dmctl-build dmctl-test dmctl-package dmctl-verify-package dmctl-skill-test dmctl-publish \
	test test-postgres test-postgres-store test-postgres-report test-postgres-agent test-local-e2e test-clean \
	poc-rclone test-independent-rcd check check-version image image-server image-migrate image-agent \
	push-image push-image-server push-image-migrate push-image-agent \
	image-and-push image-and-push-server image-and-push-migrate image-and-push-agent \
	print-image print-image-server print-image-migrate print-image-agent

# Treat the extra goal in "make help build" as a topic. Keep all executable
# recipes out of this branch, including during parallel invocations.
override HELP_TOPIC := $(if $(filter help,$(MAKECMDGOALS)),$(filter-out help,$(MAKECMDGOALS)))
ifneq ($(HELP_TOPIC),)
ifneq ($(words $(HELP_TOPIC)),1)
$(error 请一次查询一个命令，例如 make help build)
endif
export HELP_TOPIC
help:
	@bash scripts/make-help.sh "$$HELP_TOPIC"
.PHONY: $(HELP_TOPIC)
$(HELP_TOPIC): help
	@:
else
help:
	@echo "DataFlux"
	@echo "  查看参数、默认值和示例：make help build  或  make help local"
	@echo "  支持的命令：build  build-server  frontend  agent  agent-release  agent-publish"
	@echo "              migrate  dmctl-build  local  local-down  k8s  image  test"
	@echo ""
	@echo "  make build        编译前端、Server、Agent、数据库工具和 dmctl"
	@echo "  make local        启动本地服务（MONITORING=0 关闭监控，AGENT=1 增加 Worker，S3=1 增加 MinIO）"
	@echo "  make local-down   停止本地服务并保留数据"
	@echo "  make k8s          按 deploy/.env 部署（BUILD=1 构建并推送镜像）"
	@echo ""
	@echo "make dmctl-build / dmctl-test / dmctl-package / dmctl-verify-package / dmctl-publish   Standalone HTTP client"
	@echo "make dmctl-skill-test   Validate local Skill commands against dmctl"
	@echo "make fmt            Format all Go packages"
	@echo "make fmt-check      Fail if any Go file would change under gofmt"
	@echo "make tools          Install pinned protobuf tools into .tools"
	@echo "make proto          Generate Agent protobuf and gRPC Go code"
	@echo "make proto-check    Lint proto and verify generated code is current"
	@echo "make proto-breaking Reject protocol breaks against origin/development"
	@echo "make agent-control-check Run the complete Agent control-plane gate"
	@echo "make server-integration Run the PostgreSQL-backed Server control-plane gate"
	@echo "make e2e-k8s-failover Destructively verify active/standby failover"
	@echo "make e2e-result-lost Process-level e2e for orphaned Agent results"
	@echo "make lint           Run Go static analysis"
	@echo "make lint-logs      Verify the unified logging entry points"
	@echo "make build-server   Build only the server with existing embedded assets"
	@echo "make frontend       Build the React frontend into cmd/server/static"
	@echo "make web-test       Run frontend unit tests (Vitest)"
	@echo "make web-build      Type-check and build the React frontend"
	@echo "make web-e2e        Run Playwright e2e (requires local backend stack)"
	@echo "make agent          Build the DataFlux worker Agent binary"
	@echo "make agent-release  Build the linux/amd64 bare-metal Agent bundle"
	@echo "make agent-publish  Build and publish the bare-metal Agent bundle to Webfile"
	@echo "make migrate        Build the PostgreSQL migration binary"
	@echo "make test           Run all Go tests"
	@echo "make test-postgres        Run Server and Agent PostgreSQL integration tests (requires DATAFLUX_TEST_PG_DSN)"
	@echo "make test-postgres-store  Run Server PostgreSQL integration tests (requires DATAFLUX_TEST_PG_DSN)"
	@echo "make test-postgres-agent  Run Agent PostgreSQL integration tests (requires DATAFLUX_TEST_PG_DSN)"
	@echo "make poc-rclone     Run the real-rclone shared rcd Job discovery PoC"
	@echo "make check          Run lint, logging gate, gofmt check and tests"
	@echo "make image                  Build all server, migrate and agent images"
	@echo "make push-image             Push all three already built images"
	@echo "make image-and-push         Build and push all three images"
	@echo "make image-<component>      Build only server, migrate or agent"
	@echo "make push-image-<component> Push only server, migrate or agent"
	@echo "make image-and-push-<component> Build and push one component"
	@echo "make print-image            Print all three resolved image names"
	@echo
	@echo "The image tag is the Git tag at HEAD, or the 12-character commit ID."
	@echo "A dirty working tree appends -dirty to the image tag."
	@echo "Override examples: VERSION=v1.2.3 PLATFORM=linux/arm64"

fmt:
	$(GO) fmt $(GO_PACKAGES)

# fmt-check covers exactly the packages make fmt rewrites (./... minus vendor).
fmt-check:
	@bad=$$(gofmt -l $$($(GO) list -f '{{.Dir}}' $(GO_PACKAGES))); \
	if [ -n "$$bad" ]; then echo "$$bad"; echo "gofmt required: run make fmt"; exit 1; fi

tools:
	@mkdir -p "$(PROTO_TOOLS_DIR)"
	@if [ -n "$(TOOLS_HTTP_SERVER)" ] && curl -fsSL "$(TOOLS_HTTP_SERVER)/buf-$(BUF_VERSION)-linux-amd64" -o "$(PROTO_TOOLS_DIR)/buf"; then \
		echo "Downloaded buf@$(BUF_VERSION) from $(TOOLS_HTTP_SERVER)"; \
		chmod +x "$(PROTO_TOOLS_DIR)/buf"; \
	else \
		echo "Installing buf@$(BUF_VERSION) with go install..."; \
		GOBIN="$(PROTO_TOOLS_DIR)" $(GO) install github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION); \
	fi
	@if [ -n "$(TOOLS_HTTP_SERVER)" ] && curl -fsSL "$(TOOLS_HTTP_SERVER)/protoc-gen-go-$(PROTOC_GEN_GO_VERSION)-linux-amd64" -o "$(PROTO_TOOLS_DIR)/protoc-gen-go"; then \
		echo "Downloaded protoc-gen-go@$(PROTOC_GEN_GO_VERSION) from $(TOOLS_HTTP_SERVER)"; \
		chmod +x "$(PROTO_TOOLS_DIR)/protoc-gen-go"; \
	else \
		echo "Installing protoc-gen-go@$(PROTOC_GEN_GO_VERSION) with go install..."; \
		GOBIN="$(PROTO_TOOLS_DIR)" $(GO) install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION); \
	fi
	@if [ -n "$(TOOLS_HTTP_SERVER)" ] && curl -fsSL "$(TOOLS_HTTP_SERVER)/protoc-gen-go-grpc-$(PROTOC_GEN_GO_GRPC_VERSION)-linux-amd64" -o "$(PROTO_TOOLS_DIR)/protoc-gen-go-grpc"; then \
		echo "Downloaded protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION) from $(TOOLS_HTTP_SERVER)"; \
		chmod +x "$(PROTO_TOOLS_DIR)/protoc-gen-go-grpc"; \
	else \
		echo "Installing protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION) with go install..."; \
		GOBIN="$(PROTO_TOOLS_DIR)" $(GO) install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION); \
	fi

rclone-tool:
	@mkdir -p "$(PROTO_TOOLS_DIR)"
	@if [ -n "$(TOOLS_HTTP_SERVER)" ] && curl -fsSL "$(TOOLS_HTTP_SERVER)/rclone-$(RCLONE_VERSION)-linux-amd64" -o "$(RCLONE)"; then \
		echo "Downloaded rclone@$(RCLONE_VERSION) from $(TOOLS_HTTP_SERVER)"; \
		chmod +x "$(RCLONE)"; \
	else \
		echo "Installing rclone@$(RCLONE_VERSION) with install script..."; \
		RCLONE_VERSION="$(RCLONE_VERSION)" RCLONE_OUTPUT="$(RCLONE)" ./deploy/ci/install-rclone.sh; \
	fi

proto:
	PATH="$(PROTO_TOOLS_DIR):$$PATH" "$(BUF)" generate

proto-lint:
	"$(BUF)" lint

proto-breaking:
	"$(BUF)" breaking --against "$(BUF_BREAKING_AGAINST)"

proto-check: proto-lint proto
	git diff --exit-code -- gen/dataflux/agent/v1

lint:
	$(GO) vet $(GO_PACKAGES)

lint-logs:
	@echo "==> checking logging entry points"
	@bad=$$(grep -rn --include='*.go' --exclude-dir=vendor --exclude-dir=node_modules --exclude-dir=tmp '"log"' . | grep -v '/internal/logging/' || true); \
	if [ -n "$$bad" ]; then echo "$$bad"; echo "stdlib log import is only allowed in internal/logging"; exit 1; fi
	@bad=$$(grep -rn --include='*.go' --exclude='*_test.go' --exclude-dir=vendor --exclude-dir=tmp 'logf(' internal cmd || true); \
	if [ -n "$$bad" ]; then echo "$$bad"; echo "custom logf callbacks are forbidden"; exit 1; fi
	@bad=$$(grep -rn --include='*.go' --exclude='*_test.go' --exclude-dir=vendor --exclude-dir=tmp '\blog\.\(Printf\|Println\|Print\|Fatal\|Fatalf\)' internal cmd || true); \
	if [ -n "$$bad" ]; then echo "$$bad"; echo "use internal/logging instead of stdlib log"; exit 1; fi

# Build the server only after Vite has finished writing the embedded files,
# even when the caller runs make -j.
build: frontend agent migrate dmctl-build
	$(MAKE) build-server
	@echo "Built $(BINARY), dataflux-agent, dataflux-db, dist/dmctl/local/dmctl"

build-server:
	$(GO) build -trimpath -ldflags="-s -w" -o "$(BINARY)" ./cmd/server

web-test:
	cd web && npm ci && npm run test

web-build:
	cd web && npm ci && npm run build

# 最终切换阶段：将 React 产物写入 Go embed 目录后编译 server。
frontend:
	cd web && npm ci && npm run build:embed

# 本地前端 e2e（需已运行 Go server + PostgreSQL/Redis + worker，见 deploy/local/up.sh）。
# CI 里由专门的 job 先启动服务再调用。
web-e2e:
	cd web && DATAFLUX_E2E_BACKEND=1 npx playwright test

local:
	GRPC_BIND_IP="$${GRPC_BIND_IP:-0.0.0.0}" ./deploy/local/up.sh --addr="$${BIND_IP:-0.0.0.0}" $(if $(filter 1 true,$(AGENT)),--agent) $(if $(filter 1 true,$(S3)),--s3)

local-down:
	./deploy/local/down.sh

k8s:
	./deploy/deploy.sh --mode=k8s $(if $(filter 1 true,$(BUILD)),--build)

agent:
	$(GO) build -trimpath -ldflags="-s -w -X main.buildVersion=$(VERSION)" -o dataflux-agent ./cmd/agent

dmctl-build:
	GO="$(GO)" VERSION="$(DMCTL_VERSION)" bash scripts/dmctl/build.sh local

dmctl-test:
	$(GO) test ./cmd/dmctl ./internal/dmctl/... ./scripts/dmctl

dmctl-package:
	GO="$(GO)" VERSION="$(DMCTL_VERSION)" bash scripts/dmctl/build.sh package

dmctl-verify-package:
	VERSION="$(DMCTL_VERSION)" bash scripts/dmctl/verify.sh

dmctl-skill-test:
	DMCTL_SKILL_DIR="$(CURDIR)/skill" $(GO) test ./internal/dmctl -run '^Test(SkillContract|DocumentedCommandValidation|DocumentedManifestExamplesAgainstAPI|SkillSyncCreationExamplesAgainstAPI|TaskCreateInlinePathLimit)$$' -count=1

dmctl-publish:
	GO="$(GO)" DMCTL_WEBFILE_NAMESPACE="$(DMCTL_WEBFILE_NAMESPACE)" VERSION="$(DMCTL_VERSION)" bash scripts/dmctl/publish.sh

agent-release:
	VERSION="$(VERSION)" DATAFLUX_RCLONE_VERSION="$(RCLONE_VERSION)" ./deploy/baremetal/package-agent.sh

agent-publish:
	VERSION="$(VERSION)" DATAFLUX_RCLONE_VERSION="$(RCLONE_VERSION)" WEBFILE_NAMESPACE="$(WEBFILE_NAMESPACE)" ./deploy/baremetal/publish-agent.sh

migrate:
	$(GO) build -trimpath -ldflags="-s -w" -o dataflux-db ./cmd/migrate

test:
	$(GO) test $(GO_PACKAGES)

# E2E 测试（需要本地 PostgreSQL，见 docker-compose.yml）
# 默认 go test ./... 会跳过该套件，这里通过 RUN_E2E=true 显式开启。
test-local-e2e:
	@echo "Running local E2E tests..."
	RUN_E2E=true $(GO) test -v -timeout 30m ./test/e2e/...

# 孤儿结果 e2e：真实 Server/Agent 进程复现"命令行已被删除、Agent 仍持有未 ACK 结果"。
# 默认断言修复后的行为；--ref 指向旧 commit 可复现修复前的永久重连。
e2e-result-lost:
	./test/e2e/result_lost_e2e.sh $(E2E_RESULT_LOST_ARGS)

# 清理测试环境残留（KEEP_E2E_TEMP=true 跑过的用例会留下这些目录）
test-clean:
	@echo "Cleaning test artifacts..."
	rm -rf /tmp/dataflux-test-* /tmp/e2e-mnt-* /tmp/e2e-mp-*

# 运行 PostgreSQL 集成测试，并在失败时打印可诊断的摘要。
# go test 的完整输出会写进日志文件并在失败时回放，因为 CI 平台经常把作业
# 日志尾部截断，只留下若干 "--- FAIL: 名字 (0.00s)" 而看不到具体原因。
TEST_PG_LOG ?= /tmp/dataflux-test-postgres.log

test-postgres-store:
	@test -n "$(DATAFLUX_TEST_PG_DSN)" || (echo "DATAFLUX_TEST_PG_DSN is required" >&2; exit 1)
	@set -o pipefail; \
	DATAFLUX_TEST_PG_DSN="$(DATAFLUX_TEST_PG_DSN)" $(GO) test -p 1 ./migrations ./internal/store ./internal/scheduler ./internal/api ./internal/agentserver \
		-run 'TestPostgres|TestServer|Postgres$$' -count=1 -v 2>&1 | tee "$(TEST_PG_LOG)"; \
	status=$$?; \
	if [ $$status -ne 0 ]; then \
		$(MAKE) --no-print-directory test-postgres-report LOG="$(TEST_PG_LOG)"; \
	fi; \
	exit $$status

test-postgres-agent:
	@test -n "$(DATAFLUX_TEST_PG_DSN)" || (echo "DATAFLUX_TEST_PG_DSN is required" >&2; exit 1)
	@set -o pipefail; \
	DATAFLUX_TEST_PG_DSN="$(DATAFLUX_TEST_PG_DSN)" $(GO) test -p 1 ./internal/agent \
		-run TestPostgres -count=1 -v 2>&1 | tee "$(TEST_PG_LOG)"; \
	status=$$?; \
	if [ $$status -ne 0 ]; then \
		$(MAKE) --no-print-directory test-postgres-report LOG="$(TEST_PG_LOG)"; \
	fi; \
	exit $$status

# test-postgres-report 打印集成测试失败摘要。两个 postgres 目标共用，保证失败时
# CI 日志里既有用例名也有断言消息，而不只是 "--- FAIL: 名字"。
test-postgres-report:
	@echo ""; \
	echo "==================== 失败摘要 ===================="; \
	echo "失败用例："; \
	grep -E '^\s*--- FAIL' "$(LOG)" || echo "  （未匹配到 --- FAIL，可能是编译错误或测试二进制崩溃）"; \
	echo ""; \
	echo "失败原因（编译错误 / 断言消息 / panic / 超时）："; \
	grep -nE '^\s*[#!] |^[a-zA-Z0-9_/.$]+\.go:[0-9]+:[0-9]+:|^\s+[a-zA-Z0-9_]+\.go:[0-9]+:|panic:|test timed out|fatal error:' "$(LOG)" | head -40 || true; \
	echo ""; \
	echo "完整日志：$(LOG)"; \
	echo "本地查看失败上下文：grep -n -A 20 -- '--- FAIL' $(LOG)"; \
	echo "=================================================="

test-postgres: test-postgres-store test-postgres-agent

# Real Agent/rcd processes and a disposable PostgreSQL database.
test-independent-rcd:
	@test -n "$(DATAFLUX_TEST_PG_DSN)" && test -x "$(RCLONE)" || (echo "Set DATAFLUX_TEST_PG_DSN and install the release rclone with make rclone-tool" >&2; exit 1)
	@set -e; dir=$$(mktemp -d); trap 'rm -rf "$$dir"' EXIT; \
	$(GO) build -o "$$dir/agent" ./cmd/agent; \
	DATAFLUX_TEST_AGENT_BINARY="$$dir/agent" RCLONE_BINARY="$(abspath $(RCLONE))" DATAFLUX_TEST_PG_DSN="$(DATAFLUX_TEST_PG_DSN)" \
		$(GO) test -count=1 -v ./cmd/agent -run '^TestIndependentRCDProcessRestart$$'

poc-rclone: rclone-tool
	PATH="$(PROTO_TOOLS_DIR):$$PATH" DATAFLUX_RCLONE_POC=1 $(GO) test ./internal/agent/rcloneclient -run 'Test(SharedRCDJobGroup|S3AndSFTPRemoteProvisioning)PoC' -count=1 -v

agent-control-unit:
	env -u DATAFLUX_TEST_PG_DSN $(GO) test -count=1 ./internal/agentcontract ./internal/agentstate ./internal/faultinject ./internal/agent ./internal/agentserver ./internal/leader ./internal/scheduler ./internal/api ./internal/store

# 控制面并发回归：-race 跑 Agent/Server，并把看门狗、阻塞写、重连等时序
# 敏感的用例重复跑，避免偶发的死锁或误判被一次绿跑掩盖。
agent-control-race:
	$(GO) test -race -count=1 ./internal/agent ./internal/agentserver
	$(GO) test -race -count=10 -run 'TestWatchdog|TestManifestShardBatcher|TestEnqueueAck|TestConnectHandlerReturns|TestResultStreamHandlerReturns|TestConnectReturnsSendError|TestClientReconnectsAfterWatchdogStall' ./internal/agent ./internal/agentserver

agent-control-integration: test-postgres-agent poc-rclone
	$(MAKE) --no-print-directory test-independent-rcd
	VERSION=agent-control-install-test ./deploy/baremetal/test-install.sh

agent-control-check: proto-check proto-breaking agent-control-unit agent-control-integration

server-integration: test-postgres-store

e2e-k8s-failover:
	./test/e2e/k8s_agent_failover.sh

check: lint lint-logs fmt-check test

check-version:
	@if [[ -z "$(VERSION)" ]]; then \
		echo "error: cannot resolve a Git tag or commit ID; pass VERSION explicitly" >&2; \
		exit 1; \
	fi

image: image-server image-migrate image-agent

image-server: check-version check
	$(DOCKER) build --pull --platform "$(PLATFORM)" --target server --build-arg VERSION="$(VERSION)" --tag "$(SERVER_IMAGE)" .

image-migrate: check-version check
	$(DOCKER) build --pull --platform "$(PLATFORM)" --target migrate --build-arg VERSION="$(VERSION)" --tag "$(MIGRATE_IMAGE)" .

image-agent: check-version check
	$(DOCKER) build --pull --platform "$(PLATFORM)" --target agent --build-arg VERSION="$(VERSION)" --tag "$(AGENT_IMAGE)" .

push-image: push-image-server push-image-migrate push-image-agent

push-image-server: check-version
	$(DOCKER) push "$(SERVER_IMAGE)"

push-image-migrate: check-version
	$(DOCKER) push "$(MIGRATE_IMAGE)"

push-image-agent: check-version
	$(DOCKER) push "$(AGENT_IMAGE)"

image-and-push: image
	$(DOCKER) push "$(SERVER_IMAGE)"
	$(DOCKER) push "$(MIGRATE_IMAGE)"
	$(DOCKER) push "$(AGENT_IMAGE)"

image-and-push-server: image-server
	$(DOCKER) push "$(SERVER_IMAGE)"

image-and-push-migrate: image-migrate
	$(DOCKER) push "$(MIGRATE_IMAGE)"

image-and-push-agent: image-agent
	$(DOCKER) push "$(AGENT_IMAGE)"

print-image: check-version
	@echo "server:  $(SERVER_IMAGE)"
	@echo "migrate: $(MIGRATE_IMAGE)"
	@echo "agent:   $(AGENT_IMAGE)"

print-image-server: check-version
	@echo "$(SERVER_IMAGE)"

print-image-migrate: check-version
	@echo "$(MIGRATE_IMAGE)"

print-image-agent: check-version
	@echo "$(AGENT_IMAGE)"

endif
