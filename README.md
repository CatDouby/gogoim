# gogoim

基于 **Go + Go-Zero** 的 IM 服务端：user / im / gateway 三个基础服务（均提供 zrpc 与 HTTP api），
WebSocket JSON 协议，支持文本、图片、语音、文件消息（对象存储 OSS/MinIO），私聊、群聊（读扩散）、
幂等去重、离线拉取、多端登录互斥、踢下线/禁用、在线状态、路由表 TTL 续期、优雅关闭，
以及单二进制多服务的命令行与演示页面。

## 架构

```
                 ┌──────────────┐   REST    ┌────────────────────────────┐
   demo/浏览器 ──┤              ├──────────▶│ user 服务 (api :8081)       │
                 │              │           │  · 用户/好友/群/群成员       │
   客户端 ───────┤  gateway     │  zrpc     │  · 登录/刷新 JWT(RS256)      │
                 │  ws :8080    │◀─────────▶│  · 设备会话、踢人/禁用       │
                 │  api :8083   │           └──────────────┬─────────────┘
                 │  rpc :9300   │                          │ PostgreSQL
                 └──────┬───────┘           ┌──────────────▼─────────────┐
                        │  zrpc Push        │ im 服务 (api :8082)        │
                        └──────────────────▶│  · 幂等落库（唯一索引事务）   │
                                            │  · 私聊分片队列/每群队列     │
                                            │  · 消费者读扩散 + 分批扇出   │
                                            │  · 媒体上传/签名 URL         │
                                            │  · 历史消息拉取              │
                                            └──────────────┬─────────────┘
                                                           │ Redis / MinIO
                                    路由表 im:rt:{uid} / 设备会话 / 在线 / 队列
                                    对象存储：im/<uid>/<yyyy>/<mm>/<uuid>.<ext>
```

消息流（私聊/群聊统一）：

1. 客户端经 WebSocket 发 `msg`（带 `refId`），gateway 验签 + `AuthCheck` 后**立即回 receipt ACK**；
2. gateway 异步调用 im `Push`（有界队列 + 超时 + go-zero 熔断，慢 im 不会拖垮连接）；
3. im 在**单个事务**内做幂等登记 + 消息落库（群聊只存一份），然后入队：
   - 私聊：`hash(receiverUID) % privateShards` 分片队列；
   - 群聊：每个群一个队列，按 `groupMemberBatchNum` 分批扇出；
4. 消费者查 Redis 路由表，按网关 rpc 地址**点对点**调用 gateway `Push`；
5. gateway 把业务结果推回发送方连接：成功 `ack`，失败 `error`，群聊部分失败带 `failed` 列表；
6. 离线用户不推送，重连后调用历史接口按游标拉取。

媒体消息（图片/语音/文件）额外一步：客户端先把文件上传到 im 的 `/v1/media/upload`（服务端代理写入
MinIO/S3，只持久化对象 key），发送消息时 `data` 携带媒体 JSON；服务端在投递与历史接口中重新生成带有效期
的签名 URL（详见 [图片/语音/文件消息](#图片语音文件消息对象存储)）。

## 快速开始（本地 dev）

前置：
- Go 1.24+
- **Redis**（必需：路由表/设备会话/在线状态）
- **MinIO**（可选：仅图片/语音/文件消息需要；未启动时文本与群聊仍可用）
  - 默认连接 `http://127.0.0.1:7000`，账号见 `imconfig.dev.yml` 的 `oss` 段落
  - 启动示例：`minio server D:\data\minio --address :7000 --console-address :7001`
- PostgreSQL / etcd 仅在 `imconfig.yml`（生产形态）下需要，dev 配置使用内存存储 + 静态 endpoints

```bash
# 1. 编译（生成单二进制 app）
go build -o app ./cmd/app

# 2. 启动三个服务（开发配置：内存存储 + 静态 RPC endpoints，无需 PostgreSQL/etcd）
./app -c imconfig.dev.yml service start user
./app -c imconfig.dev.yml service start im
./app -c imconfig.dev.yml service start gateway

# 3. 创建用户并推送
./app -c imconfig.dev.yml user add -u user1 -p 123456
./app -c imconfig.dev.yml user add -u user2 -p 123456
./app -c imconfig.dev.yml push -f push.json   # {"from":"system","to":"u_xxx","data":"hello"}

# 4. 打开演示页（同源由 user API 提供）
#    http://127.0.0.1:8081/demo
#    WebSocket: ws://127.0.0.1:8080/ws  管理密钥: dev-admin-key
#    演示页支持"选择文件 → 上传 → 自动填充媒体消息 → 发送"

# 5. 停止
./app -c imconfig.dev.yml service stop gateway
./app -c imconfig.dev.yml service stop im
./app -c imconfig.dev.yml service stop user
```

Windows 可一键：

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/dev.ps1 start     # 需要时自动拉起本机 redis-server（MinIO 需自行启动）
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/dev.ps1 status
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/dev.ps1 stop
```

> `imconfig.dev.yml` 使用 `postgres.driver=memory`，数据仅存在进程内存中，重启即清空，
> 仅用于本地演示/联调；生产请使用 `imconfig.yml`（PostgreSQL + etcd + MinIO）。

## 外部依赖基础服务

生产形态（`imconfig.yml`）依赖以下外部基础服务；dev 形态只强制依赖 Redis（媒体功能额外依赖 MinIO）。
端口/账号以实际配置为准：

| 服务 | 默认地址 | 用途 | 对应配置 | 初始化/验证 |
| --- | --- | --- | --- | --- |
| **PostgreSQL** | `localhost:5432` | 用户、好友、群、群成员、消息、幂等记录 | `postgres.dsn` / `driver=postgres` | `psql -f deploy/sql/001_init.sql`（或启动时 `autoMigrate`）；`psql "$DSN" -c '\dt'` |
| **Redis** | `127.0.0.1:6379` | 路由表 `im:rt:{uid}`、设备会话 `im:dev:*`、在线状态、可选 Stream 队列 | `redis.host/port/pass/db/type` | `redis-cli ping` 返回 PONG |
| **etcd** | `127.0.0.1:12379`（按本机修正） | zrpc 服务发现（生产形态）；也可用 `endpoints` 直连替代 | 根 `etcd` + 各 RPC 段落 `etcd.key` | `etcdctl --endpoints=127.0.0.1:12379 endpoint health` |
| **MinIO / S3** | `http://127.0.0.1:7000` | 图片/语音/文件消息的对象存储（服务端代理上传、签名 URL 下载） | `oss.endpoint` / `oss.bucket` / `oss.accessKey` / `oss.secretKey` | `curl http://127.0.0.1:7000/minio/health/live` 返回 200；桶 `gogoim` 由服务端首次上传时自动创建 |

### PostgreSQL

- **版本**：建议 12+（`BIGSERIAL`、`TIMESTAMPTZ`、幂等 `ON CONFLICT`、部分索引）。
- **初始化**：
  - 方式一（推荐）：`psql "postgres://user:pass@host:5432/db?sslmode=disable" -f deploy/sql/001_init.sql`
  - 方式二：保持 `postgres.autoMigrate: true`，服务启动时执行内嵌幂等建表脚本（含 `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`，可升级旧库）
- **修改 DSN 后自检**：`go test ./internal/store/pg -run TestIntegrationPostgres -v`（需 `GOGOIM_PG_DSN`），或启动 user/im 观察日志无连接错误。
- **表结构与字段说明**：见 [docs/database.md](docs/database.md)。

### Redis

- **版本**：5.0+（路由/会话/在线状态为基础命令；使用 `im.groupMsgDriver=redis` 时需要 Streams/消费组，5.0 可用，重认领使用 `XPENDING`/`XCLAIM`）。
- **数据库选择**：`redis.db` 仅单机模式生效；集群模式填 `type: cluster`（当前实现使用单种子地址做拓扑发现）。
- **验证**：`redis-cli -h 127.0.0.1 -p 6379 ping`。
- **注意**：设备会话被清空会导致旧 token 需要重新登录（属预期行为）。

### etcd

- 生产形态推荐 etcd 做 zrpc 服务发现；**也可以完全不使用 etcd**：给各 RPC 段落配置 `endpoints`（如 compose 配置）即可直连。
- 根 `etcd.hosts` 会被各 RPC 段落按 go-zero 的 `inherit` 规则继承；单独配置某段落 `etcd.hosts` 可覆盖。
- 修改地址后自检：各服务启动日志无 etcd 连接错误，且 `app ... service start` 能注册成功。

### MinIO / 对象存储（OSS）

- **驱动**：`oss.driver: minio`（默认，S3 兼容）或 `memory`（仅测试/无对象存储环境，进程内存存储）。
- **配置项**（`imconfig*.yml` 的 `oss` 段落）：

  | 配置 | 默认值 | 说明 |
  | --- | --- | --- |
  | `driver` | `minio` | `minio` / `memory` |
  | `endpoint` | 无（必填） | 服务端访问地址，如 `http://127.0.0.1:7000` |
  | `publicEndpoint` | 空 | 客户端访问地址（容器部署填宿主/公网地址），只用于生成签名 URL |
  | `bucket` | `gogoim` | 对象桶，`autoCreateBucket=true` 时首次上传自动创建 |
  | `accessKey` / `secretKey` | 无（必填） | MinIO/S3 凭证（仅服务端持有，不下发给客户端） |
  | `region` | `us-east-1` | S3 地域；设置后生成签名 URL 不再探测 bucket 地域（MinIO 默认即可） |
  | `presignExpire` | `3600` | 签名 URL 有效期（秒） |
  | `maxUploadBytes` | `20971520` | 单文件上传上限（字节，默认 20MB） |
  | `validateKey` | `false` | 发送消息时是否 `Stat` 校验对象存在 |
  | `keyPrefix` | `im` | 客户端发送消息时允许引用的对象 key 前缀 |

- **验证**：`curl -f http://127.0.0.1:7000/minio/health/live`；上传一次文件后可在 MinIO 控制台看到 `gogoim/im/<uid>/...` 对象。
- **容器方式**：`docker compose up -d` 已内置 MinIO（`9000` API / `9001` 控制台），im 配置通过 `oss.publicEndpoint` 生成宿主机可访问的 URL。

## 生产部署（PostgreSQL + Redis + etcd + MinIO）

1. 初始化数据库：`psql -f deploy/sql/001_init.sql`（或依赖服务启动时的幂等自动迁移；旧库会自动补列）；
2. 准备 Redis、etcd、MinIO（或兼容 S3 的对象存储）；
3. 修改 `imconfig.yml`（DSN、Redis、etcd、`oss` 的 endpoint/凭证、adminKey，**替换 deploy/keys 下的开发密钥**）；
4. 分别启动：`app -c imconfig.yml service start user|im|gateway`（可起多个 gateway 实例）。
   - user/gateway 服务不初始化对象存储，只有 im 服务需要可达的 MinIO；
   - MinIO 桶不存在且 `oss.autoCreateBucket=true` 时，首次上传自动创建。

容器方式（PG + Redis + MinIO + user/im + 两个 gateway 实例，静态 endpoints 无需 etcd）：

```bash
docker compose up -d --build
# user API:        http://127.0.0.1:8081
# 演示页:          http://127.0.0.1:8081/demo
# gateway-1 ws:    ws://127.0.0.1:8080/ws
# gateway-2 ws:    ws://127.0.0.1:8090/ws
# MinIO API:       http://127.0.0.1:9000（控制台 http://127.0.0.1:9001，账号 gogoim/gogoim123456）
```

## 命令行

```
app [-c path] service start <im|gateway|user>   前台运行，写 run/<service>.pid
app [-c path] service stop  <im|gateway|user>   停止该服务所有本地实例
app [-c path] user add -u <name> -p <pass> [--phone --email --uid]
app [-c path] user del -u <name|uid>
app [-c path] push '<json>'                      推送消息（管理身份）
app [-c path] push -f push.json                  Windows 下用文件避免引号转义问题
app [-c path] push -                               从标准输入读取 JSON
app [-c path] util genkey [-o deploy/keys] [-f]  生成 JWT RS256 开发密钥
```

- 默认配置文件 `imconfig.yml`；缺失时提示 `缺少配置文件 <path>，请使用 -c/--config 指定配置文件`。
- `service stop` 语义：停止该服务的**全部本地实例**（`run/<service>.pid` 支持多行多实例）。
- 优雅关闭：unix 发送 SIGTERM；Windows 无跨进程信号，改为写 `run/<service>.stop` 哨兵文件，
  服务检测后拒绝新任务、完成在途任务再退出；超时才会强杀（Windows 用 TerminateProcess）。

## 配置说明

`imconfig.yml` 在 go-zero 配置基础上扩展，关键段落：

| 段落 | 说明 |
| --- | --- |
| `log` | go-zero logx 配置（console/file、json/plain） |
| `redis` | 路由表、设备会话、在线状态、可选的 Stream 队列 |
| `postgres` | `driver=postgres` 使用 PG（需 dsn）；`driver=memory` 使用内存（仅 dev） |
| `gateway` | WS 监听/控制面 API/心跳/帧上限/路由 TTL 与续期/广告地址 |
| `user` | `api`（CLI 调用的地址）与 `listenOn`（HTTP 监听） |
| `im` | 分片数、群成员上限、扇出批大小、队列驱动、同步等待投递结果的时长 |
| `userRpc`/`imRpc`/`gatewayRpc` | `listenOn`；`endpoints` 直连（无 etcd）或 `etcd` 发现（可 inherit 根 etcd） |
| `auth` | `privateKeyFile`/`publicKeyFile`（RS256）或 `accessSecret`（HS256 回退）、`accessExpire` |
| `refreshSecret`/`refreshExpire` | refresh token 配置（默认 2 天） |
| `adminKey` | 管理接口与 CLI 使用，生产必须替换 |
| `lifecycle.shutdownTimeout` | 优雅关闭总超时（秒） |
| `oss` | 对象存储（图片/语音/文件）：driver/endpoint/bucket/凭证/签名有效期/上传上限/key 前缀；user/gateway 不需要 |

`gateway.advertiseWs`/`advertiseRpc`：写入路由表的可达地址，多实例/容器部署必须显式配置
（compose 中填 `gateway-1:9300` 这类容器名），否则 im 无法回推。

## 协议

WebSocket 统一 Envelope：`{type,id,from,to,msgType,data,ts,code,msg,refId}`；
两层 ACK（receipt `msg:"rx"` → 业务 `msg:"ok"`/`error`）；心跳 ping/pong；presence；
幂等键 `(from, refId)`；conv_id 为 `p:<uid1>:<uid2>` / `g:<gid>`。

完整协议与错误码表见 [docs/protocol.md](docs/protocol.md)；表结构与存储说明见
[docs/database.md](docs/database.md)。

## 图片/语音/文件消息（对象存储）

### 数据格式

- `msgType`：`1` 文本、`2` 图片、`3` 语音、`4` 文件。
- 文本消息：`data` 直接是文本。
- 媒体消息：`data` 是媒体 JSON：

  ```json
  {"key":"im/u_abc/2026/12/<uuid>.png","url":"<带有效期的签名URL>","name":"a.png","size":12345,"mime":"image/png"}
  ```

  - `key`：对象存储 key（由上传接口生成，发送时只允许引用 `oss.keyPrefix` 前缀）；
  - `url`：服务端在投递/历史接口中按 key 重新生成，客户端无需长期保存；
  - 也允许发送外部链接（`data` 直接是 `https://...` 或 `{"url":"https://..."}`），此时不经过本服务存储。

### 上传流程

```bash
# 1) 上传文件（需要用户 access token 或管理密钥），返回 key/url/name/size/mime/msgType
curl -X POST http://127.0.0.1:8082/v1/media/upload \
  -H "Authorization: Bearer <ACCESS_TOKEN>" \
  -F "file=@./demo.png"

# 2) 发送 WebSocket 消息：type=msg, to=<uid|gid>, msgType=2,
#    data={"key":"<上一步 key>","name":"demo.png","size":123,"mime":"image/png"}, refId=<唯一请求ID>

# 3) 如需刷新历史消息中的链接：
curl "http://127.0.0.1:8082/v1/media/url?key=<URL编码后的key>" \
  -H "Authorization: Bearer <ACCESS_TOKEN>"
```

- 上传统一由 im 服务代理（客户端不接触 MinIO 凭证），单文件上限 `oss.maxUploadBytes`（默认 20MB）；
- 对象 key 形如 `im/<uid>/<yyyy>/<mm>/<uuid><ext>`，文件名会去掉路径与控制字符；
- 服务端只持久化 key 与 name/size/mime，消息投递与历史拉取时生成新鲜签名 URL（`oss.presignExpire` 秒有效）；
- 图片/语音/文件在数据库 `messages` 表对应 `media_key/media_name/media_size/media_mime` 列（见 [docs/database.md](docs/database.md)）；
- 失败语义：对象存储不可用返回错误码 `2004`；媒体参数非法（格式/前缀/超大）返回 `1015`；
- 演示页支持"选择文件 → 上传 → 自动填充消息 → 发送"，可直接验证整条链路。

## 测试与验收

```bash
# 全部单元测试 + 进程内 e2e（无需外部依赖：miniredis + 内存存储 + 内存对象存储）
go test ./...

# 竞态检测
go test -race ./...

# 真实 PostgreSQL 集成测试（含媒体列迁移）
export GOGOIM_PG_DSN="postgres://user:pass@localhost:5432/gogoim?sslmode=disable"
go test ./internal/store/pg -run TestIntegrationPostgres -v

# 验收脚本：gofmt/vet/build/test/race/注释检查
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/acceptance.ps1
# 额外启动本地 dev 服务并跑真实进程系统测试（需要 Redis；检测到 MinIO 时自动追加媒体链路）
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/acceptance.ps1 -Demo
```

- 进程内 e2e（`test/e2e`）：启动真实 user/im/gateway 服务器（随机端口、miniredis、内存存储、内存 OSS），
  覆盖两用户私聊、重复 reqid 幂等、群聊、**图片上传/媒体消息/历史 URL**、系统推送、踢下线、在线状态与关闭。
- 真实进程冒烟（`test/e2e/system_test.go`）：对 `app service start` 启动的服务跑同一套 WebSocket 流程，
  由 `GOGOIM_SYSTEM=1` 触发；检测到 MinIO 时设置 `GOGOIM_SYSTEM_MEDIA=1`，追加"上传 → 签名 URL 直接下载 → 媒体消息 → 历史"验证。
- 存储：`store/mem` 与 `store/pg` 行为单测；PG 使用 `sqlmock` 校验 SQL；真实 PG 集成测试由
  `GOGOIM_PG_DSN` 触发（已验证媒体列对旧库的幂等补列）。
- 对象存储：`internal/oss` 覆盖内存驱动、minio 客户端构造与离线签名 URL；`internal/media` 覆盖解析、
  上传、key 校验与 URL 生成。
- 函数注释检查：`go run ./tools/commentlint`（生成代码与测试除外）。

## 设计说明

### 幂等
`idempotency` 表主键 `(sender_id, reqid)` + 单事务写消息；重复请求返回首次 `msgId` 且不重复投递。

### 读扩散与队列
- 群消息只存一份；在线成员分批推送（`groupMemberBatchNum`），离线成员重连拉取。
- 私聊按 `hash(receiverUID)%privateShards`（默认 16）分片，同一接收人的消息固定在同一分片。
- 队列驱动：`memory`（默认，切片+容量上限，满丢最旧）、`redis`（Stream + 消费组 + XACK，
  兼容 Redis 5，重投递用 XPENDING/XCLAIM）、`kafka`（接口预留，当前明确返回不支持）。

### 路由表与多网关
Redis Hash `im:rt:{uid}`：field=connectionId，value={ws,rpc,device,ts}，TTL 45s；
gateway 每 15s 批量续期；连接断开立即删路由；网关停机时清理本实例全部路由。
im 依据路由表里的 gateway rpc 地址按地址建直连客户端推送（不广播）。

### 多端登录
`im:dev:{uid}:{device}` 保存当前 access/refresh jti；登录覆盖并主动踢掉同设备旧连接，旧 token 立即失效。
refresh token 同样绑定设备会话：被踢下线、禁用或被新登录顶替后，**refresh token 立即失效**（无法绕过踢人），
刷新成功时 access/refresh token 一起轮换。

### 并发与稳定性
- 所有长期协程经 `internal/safego` 启动，panic 会被捕获并记录堆栈，不会拖垮进程；
- 锁粒度：gateway 连接表级 RWMutex、每连接写锁；im waiter 短临界区互斥锁、队列按 key 独立锁；
- gateway 调用 im 走有界队列 + 超时 + go-zero 熔断；关闭时先拒绝新任务，再等待在途任务。

### 优雅关闭
`runner` 统一处理 SIGTERM/SIGINT/哨兵文件：按逆序停止组件（api → rpc → 引擎/WS），
总超时 `lifecycle.shutdownTimeout` 后可强制退出；退出时清理 PID 记录。

## 代码生成

项目使用 goctl 1.8.5 生成 api/rpc 脚手架（proto/api 文件在 `app/*/rpc/*.proto`、`app/*/api/*.api`）：

```bash
goctl rpc protoc app/user/rpc/user.proto --go_out=. --go-grpc_out=. --zrpc_out=app/user/rpc --style=go_zero
goctl api go -api app/user/api/user.api -dir app/user/api --style=go_zero
# im / gateway 同理，见 Makefile 的 gen 目标
```

生成后本项目做了如下**人工改造**（重新生成时需要重新合并）：

1. 删除生成的 `app/*/api/<svc>.go`、`app/*/rpc/<svc>.go` 与 `etc/*.yaml`（统一入口为 `cmd/app` 与 `imconfig.yml`）；
2. 将 `api/internal`、`rpc/internal` 上移为 `app/<svc>/internal/{api,rpc}`，以便 `app/<svc>/boot` 合法引用
   （Go internal 可见性规则），并由 `internal/boot` 提供公共装配工具；
3. `config`/`svc`/`handler`/`logic`/`server` 改为手写实现：config 复用全局配置类型，logic 聚合为单一 Service；
4. `app/user/rpc/pb` 增加 `IsGroupMember` RPC（im 校验群权限用）；
   生成命令：`protoc -I app/user/rpc --go_out=app/user/rpc/pb --go_opt=paths=source_relative --go-grpc_out=app/user/rpc/pb --go-grpc_opt=paths=source_relative app/user/rpc/user.proto`；
5. `app/im/internal/api` 的媒体接口（`/v1/media/upload`、`/v1/media/url`）为手工补充：
   `im.api` 已登记路由与类型，但 `types.go`/`logic`/`handler` 需保留手写实现（goctl 重新生成后会覆盖）。

## 已知限制

- `imconfig.dev.yml` 的内存存储为单实例语义，重启丢数据；
- 群/私聊队列的 Redis Stream 与 Kafka 驱动为可替换实现：Redis 驱动代码完整（含消费组/ACK/重认领），
  kafka 仅预留接口并明确报错；多 im 实例消费群队列目前依赖队列 key 的本地注册表（单实例完整可用）；
- 媒体文件通过 im 服务代理上传（单文件默认上限 20MB，整文件读入内存后写入对象存储）；如需超大文件，
  建议扩展为客户端直传（预签名 PUT）或分片上传；
- 媒体下载链接为签名 URL（默认 1 小时有效），过期后可用 `/v1/media/url` 刷新；持久化保存 URL 会失效；
- 媒体消息的外部 URL 模式不做可达性校验，仅用于接入第三方存储；
- 好友关系为直接添加（无好友申请/审批流）；
- 离线补偿为"重连后拉取"，网关不做自动补推；
- 演示页提供微信风格会话区（自己的消息浅绿、图片按 150×200 限宽高展示、文件可下载）与独立滚动的控制台日志，未实现联系人列表/消息搜索等完整聊天 UI；
- `deploy/keys` 内为开发密钥，生产必须重新生成并妥善保管。

## 依赖与离线构建

依赖版本固定在 `go.mod`（go-zero 1.8.5、gorilla/websocket 1.5.x、go-redis v9.11.0、
pgx v5.7.4、golang-jwt/v5 5.3.1、cobra 1.10.2、minio-go/v7 v7.0.69、x/crypto 0.43.0 等）。
在无外网环境使用以下环境变量即可构建/测试（依赖需已存在于本机 module cache）：

```bash
GOPROXY=off GOSUMDB=off GOFLAGS=-mod=mod GOCACHE=$PWD/.gocache go test ./...
```
