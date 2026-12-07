# gogoim 镜像：多阶段构建，最终只包含静态编译的 app 与配置/密钥/演示页。
FROM golang:1.24-alpine AS build

WORKDIR /src
# 先复制 go.mod/go.sum 以利用依赖缓存（构建机需要能访问 Go 模块代理）。
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/app ./cmd/app

FROM alpine:3.20

WORKDIR /app
# wget 用于 compose healthcheck。
RUN apk add --no-cache ca-certificates wget && adduser -D -u 10001 gogoim
COPY --from=build /out/app /app/app
COPY imconfig.yml imconfig.dev.yml ./
COPY deploy ./deploy
COPY demo ./demo
RUN mkdir -p /app/run && chown -R gogoim:gogoim /app
USER gogoim

EXPOSE 8080 8081 8082 8083 9300 9301 9302

ENTRYPOINT ["/app/app"]
