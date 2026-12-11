# light-sandbox 常用命令
ROOT := $(abspath $(dir $(lastword $(MAKEFILE_LIST))))
GOPROXY ?= https://goproxy.cn,direct
export GOPROXY
export PATH := $(HOME)/.goctl/cache:$(shell go env GOPATH)/bin:$(PATH)

GOCTL ?= $(shell go env GOPATH)/bin/goctl
BIN := $(ROOT)/bin/light-sandbox

DOCKER_REG ?= registry.cn-beijing.aliyuncs.com/jiangbytecr
IMAGE_SANDBOX ?= $(DOCKER_REG)/light-sandbox
IMAGE_TAG ?= latest

.PHONY: help tidy build test test-security test-security-verbose test-e2e \
	run gen-api gen-rpc check-cgroup docker-build docker-push

help: ## 显示可用目标
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n\nTargets:\n"} \
		/^[a-zA-Z0-9_-]+:.*?##/ { printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

tidy: ## go mod tidy
	cd $(ROOT) && go mod tidy

build: ## 编译 bin/light-sandbox（安全测试依赖此二进制做引导）
	cd $(ROOT) && mkdir -p bin && go build -o $(BIN) .

test: ## 普通单测
	cd $(ROOT) && go test ./common/... ./pkg/... ./internal/...

test-security: build ## 安全回归（需 Linux + 可写 cgroup）
	cd $(ROOT) && LIGHT_SANDBOX_BIN=$(BIN) go test ./test/security/ -count=1 -timeout 120s

test-security-verbose: build ## 安全回归（详细输出）
	cd $(ROOT) && LIGHT_SANDBOX_BIN=$(BIN) go test ./test/security/ -count=1 -timeout 120s -v

test-e2e: build ## 真实 HTTP/gRPC + 多语言 + 多测场景联调（可与 security 并行）
	cd $(ROOT) && LIGHT_SANDBOX_BIN=$(BIN) go test ./test/security/ ./test/integration/ -count=1 -timeout 400s -v

run: build ## 启动服务（etc/sandbox.yaml）
	cd $(ROOT) && $(BIN) -f etc/sandbox.yaml

gen-api: ## goctl 重新生成 HTTP API
	cd $(ROOT) && $(GOCTL) api go -api desc/sandbox.api -dir . --style go_zero

gen-rpc: ## 重新生成 gRPC pb
	cd $(ROOT) && protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative pb/sandbox.proto

check-cgroup: ## 检查本机 cgroup 是否可用
	bash $(ROOT)/deploy/scripts/check_cgroup.sh

docker-build: ## 构建 light-sandbox 镜像（同时打具体版本与 latest）
	cd $(ROOT) && docker build --provenance=false --sbom=false \
		-t light-sandbox:local \
		-t $(IMAGE_SANDBOX):$(IMAGE_TAG) \
		-t $(IMAGE_SANDBOX):latest .

docker-push: ## 推送 light-sandbox 镜像（具体版本 + latest）
	docker push $(IMAGE_SANDBOX):$(IMAGE_TAG)
	docker push $(IMAGE_SANDBOX):latest
