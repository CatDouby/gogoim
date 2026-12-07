# gogoim 常用命令
#
# Windows 上如未安装 make，可直接执行对应 go 命令，或使用 scripts/acceptance.ps1。

GO      ?= go
BIN     ?= app
GOCTL   ?= goctl
PROTOC  ?= protoc
RACE_TO ?= 300s
TEST_TO ?= 180s

# 沙箱环境需要把构建缓存放到仓库内，且依赖已全部在本地缓存中。
export GOCACHE ?= $(CURDIR)/.gocache
export GOFLAGS ?= -mod=mod
export GOPROXY ?= off
export GOSUMDB ?= off

.PHONY: all build test race vet fmt fmt-fix lint-comments sql keys gen acceptance up down clean help

all: build

## build: 编译单二进制 app（含 user/im/gateway 三个服务）
build:
	$(GO) build -o $(BIN) ./cmd/app

## test: 运行全部单元测试 + 进程内 e2e
test:
	$(GO) test ./... -timeout $(TEST_TO)

## race: 竞态检测（需要 CGO 与 gcc）
race:
	$(GO) test -race ./... -timeout $(RACE_TO)

## vet: 静态检查
vet:
	$(GO) vet ./...

## fmt: 检查格式（有输出即不通过）
fmt:
	gofmt -l .

## fmt-fix: 自动格式化
fmt-fix:
	gofmt -w cmd internal app test tools

## lint-comments: 检查手写函数注释
lint-comments:
	$(GO) run ./tools/commentlint

## sql: 同步内嵌 schema 到 deploy/sql/001_init.sql
sql:
	cp internal/store/pg/schema.sql deploy/sql/001_init.sql

## keys: 生成 JWT RS256 开发密钥对
keys:
	$(GO) run ./cmd/app util genkey -o deploy/keys

## acceptance: 运行验收脚本（Windows PowerShell）
acceptance:
	powershell -NoProfile -ExecutionPolicy Bypass -File scripts/acceptance.ps1

## up: 通过 docker compose 启动 PG + Redis + 三服务两网关
up:
	docker compose up -d --build

## down: 停止并清理 compose 环境（含数据卷）
down:
	docker compose down -v

## gen: 用 goctl 重新生成 api/rpc 脚手架
# 注意：会覆盖 app 下的生成物；本项目对 config/svc/handler/logic 做了手写改造，
# 生成后需要按 README 的"代码生成"章节重新合并，并删除生成的 main 与 etc 目录。
gen:
	$(GOCTL) rpc protoc app/user/rpc/user.proto --go_out=. --go-grpc_out=. --zrpc_out=app/user/rpc --style=go_zero
	$(GOCTL) rpc protoc app/im/rpc/im.proto --go_out=. --go-grpc_out=. --zrpc_out=app/im/rpc --style=go_zero
	$(GOCTL) rpc protoc app/gateway/rpc/gateway.proto --go_out=. --go-grpc_out=. --zrpc_out=app/gateway/rpc --style=go_zero
	$(GOCTL) api go -api app/user/api/user.api -dir app/user/api --style=go_zero
	$(GOCTL) api go -api app/im/api/im.api -dir app/im/api --style=go_zero
	$(GOCTL) api go -api app/gateway/api/gateway.api -dir app/gateway/api --style=go_zero
	@echo "生成完成：请删除 app/*/api/<svc>.go、app/*/rpc/<svc>.go、app/*/etc 并合并 internal 改造"

## clean: 清理编译产物与本地缓存
clean:
	rm -rf $(BIN) $(BIN).exe .gocache run logs

## help: 列出可用目标
help:
	@grep -E '^## ' Makefile | sed 's/## //'
