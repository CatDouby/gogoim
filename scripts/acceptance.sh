# gogoim 验收脚本（bash）
#
# 用法：
#   ./scripts/acceptance.sh              # 离线构建 + 测试 + 注释检查
#   ALLOW_NETWORK=1 ./scripts/acceptance.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

export GOFLAGS="${GOFLAGS:--mod=mod}"
export GOCACHE="${GOCACHE:-$ROOT/.gocache}"
if [ "${ALLOW_NETWORK:-0}" != "1" ]; then
    export GOPROXY=off
    export GOSUMDB=off
fi
mkdir -p "$GOCACHE"

echo "==> gofmt 检查"
UNFORMATTED="$(gofmt -l cmd internal app test tools)"
if [ -n "$UNFORMATTED" ]; then
    echo "未格式化文件："
    echo "$UNFORMATTED"
    exit 1
fi

echo "==> go vet ./..."
go vet ./...

echo "==> go build ./..."
go build ./...

echo "==> go test ./..."
go test ./... -timeout 180s

echo "==> go test -race ./..."
go test -race ./... -timeout 300s

echo "==> 函数注释检查"
go run ./tools/commentlint

echo ""
echo "验收通过 ✅"
