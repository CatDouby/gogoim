# gogoim 协议说明

本文档描述 WebSocket 与 HTTP API 的协议细节。字段名遵循"短名"原则，减少带宽占用。

## 1. 统一 Envelope（WebSocket）

```json
{
  "type": "msg",
  "id": "b3f0...",
  "from": "u_xxx",
  "to": "u_yyy",
  "msgType": 1,
  "data": "hello",
  "ts": 1730000000,
  "code": 0,
  "msg": "",
  "refId": "client-req-1"
}
```

| 字段 | 说明 |
| --- | --- |
| `type` | `msg` / `ack` / `error` / `ping` / `pong` / `presence`（扩展：`auth` 用于首帧鉴权） |
| `id` | 服务端消息 ID（客户端上行可忽略，由服务端生成） |
| `from` | 发送人 UID；**客户端上行时会被服务端覆盖** |
| `to` | 接收人 UID 或群组 GID |
| `msgType` | 1 文本 / 2 图片 / 3 语音 / 4 文件 |
| `data` | 文本内容；媒体消息为媒体 JSON（见第 5 节）；群聊部分失败时此处为失败列表 JSON |
| `ts` | 秒级时间戳；**客户端上行时会被服务端覆盖** |
| `code` | 业务错误码，0 表示成功 |
| `msg` | 错误文案或 ACK 阶段标记（`rx` = 已接收，`ok` = 业务成功） |
| `refId` | 客户端请求 ID（即 reqid，幂等键的一半）；上行 `msg` 必填，≤64 字符 |

## 2. 鉴权

两种方式，优先使用握手头：

1. **Sec-WebSocket-Protocol**：客户端提供 `["im.v1", "<access token>"]`，服务端回选 `im.v1`。
2. **首帧鉴权**（扩展）：未在头中携带 token 时，服务端在 `wsAuthTimeout`（默认 5s）内等待首帧：
   ```json
   {"type":"auth","data":"<access token>"}
   ```

token 为 RS256 签名（开发密钥在 `deploy/keys/`），gateway 只持有公钥验签。验签通过后 gateway 还会调用
user 服务的 `AuthCheck`，校验：用户存在、未禁用、设备 jti 与 Redis 中 `im:dev:{uid}:{device}` 一致。

**同类型端点只允许一个登录**：登录会覆盖该设备的 access/refresh jti，旧 token 的 jti 不再匹配；登录流程还会主动踢掉同设备旧连接。

**refresh token 绑定设备会话**：`POST /v1/refresh` 会校验 refresh token 的 jti 是否等于
Redis `im:dev:{uid}:{device}` 中保存的 refresh jti；被踢下线、被新登录顶替或禁用的会话，
refresh token 会立即失效。刷新成功后 access/refresh token 都会轮换，旧 refresh token 不可重复使用。

## 3. 上行消息与两层 ACK

客户端发送：

```json
{"type":"msg","to":"u_yyy","msgType":1,"data":"hello","refId":"req-1"}
```

服务端处理顺序：

1. 立即回 **receipt ACK**（表示"服务端已接收"，避免客户端超时重发）：
   ```json
   {"type":"ack","refId":"req-1","code":0,"msg":"rx","ts":1730000000}
   ```
2. 异步调用 im 服务，完成落库/入队（可选等待投递结果）后回 **业务结果**：
   - 成功：`{"type":"ack","refId":"req-1","code":0,"msg":"ok","data":"<msgId>"}`
   - 失败：`{"type":"error","refId":"req-1","code":1005,"msg":"用户不存在"}`
   - 群聊部分成员失败：`code=2001`，`data` 为
     ```json
     {"failed":[{"uid":"u_x","reason":"网关不可达"}],"msgId":"<msgId>"}
     ```

> 客户端应把缺少 `refId` 的 ack/error 视为连接级错误。

## 4. 幂等

- 幂等键：`(from, refId)`。
- 存储：PostgreSQL `idempotency` 表主键 + 单事务（`INSERT ... ON CONFLICT DO NOTHING` 后落 `messages`）。
- 语义：重复请求**不重复落库、不重复投递**，返回首次请求的 `msgId`（`duplicate=true`）。
- 若首次请求仍在投递中（`pending=true`），客户端可用历史接口确认最终结果。

## 5. 媒体消息（图片/语音/文件）

### 5.1 数据格式

`msgType=2/3/4` 时 `data` 为媒体 JSON：

```json
{
  "key": "im/u_xxx/2026/12/<uuid>.png",
  "url": "http://127.0.0.1:7000/gogoim/im/u_xxx/...&X-Amz-Signature=...",
  "name": "a.png",
  "size": 12345,
  "mime": "image/png"
}
```

| 字段 | 说明 |
| --- | --- |
| `key` | 对象存储 key（上传接口生成）；服务端只允许 `oss.keyPrefix` 前缀 |
| `url` | 带有效期的签名 URL；由服务端在投递/历史接口中生成，客户端无需长期保存 |
| `name` | 原始文件名（服务端已清理路径/控制字符） |
| `size` | 字节数 |
| `mime` | MIME 类型 |

也支持**外部 URL**：`data` 可直接是 `https://...` 字符串，或 `{"url":"https://..."}`，此时不经过本服务存储，
服务端不做可达性校验。

### 5.2 上传文件

```
POST /v1/media/upload
Authorization: Bearer <access token>   （或 X-Admin-Key: <adminKey>）
Content-Type: multipart/form-data

字段：file=<文件内容>
```

响应：

```json
{
  "key": "im/u_xxx/2026/12/<uuid>.png",
  "url": "http://127.0.0.1:7000/gogoim/im/u_xxx/...",
  "name": "a.png",
  "mime": "image/png",
  "size": 12345,
  "msgType": 2,
  "expireAt": 1730003600
}
```

- `msgType` 由 MIME 推断：`image/*` → 2，`audio/*` → 3，其它 → 4；
- 单文件大小受 `oss.maxUploadBytes` 限制（默认 20MB）；
- 用户上传的对象 key 归属当前用户（`im/<uid>/...`）；管理密钥上传归属 `system`。

### 5.3 发送与读取

```json
{"type":"msg","to":"u_yyy","msgType":2,
 "data":"{\"key\":\"im/u_xxx/2026/12/abc.png\",\"name\":\"a.png\",\"size\":123,\"mime\":\"image/png\"}",
 "refId":"req-img-1"}
```

- 群聊/私聊投递消息时，服务端会把 `data` 中的 `url` 替换为**新鲜签名 URL**；
- 历史接口 `GET /v1/messages/history` 返回的媒体消息同样带新鲜签名 URL；
- URL 过期后可刷新（需登录）：

```
GET /v1/media/url?key=<urlencode(key)>
Authorization: Bearer <access token>
→ {"key":"...","url":"...","expireAt":1730003600}
```

### 5.4 失败码

- `1015`：媒体参数非法（非 JSON/非 URL、key 不在允许前缀、对象不存在、超过大小上限等）；
- `2004`：对象存储不可用（上传失败、签名失败，HTTP 502）。

## 6. 心跳与超时

- 服务端每 `gateway.wsPingInterval`（默认 25s）发送 WebSocket Ping 控制帧。
- 客户端在 `gateway.wsPongTimeout`（默认 60s）内无任何读活动则由服务端断开。
- 应用层心跳：客户端可发送 `{"type":"ping"}`，服务端回 `{"type":"pong","ts":...}`。
- 帧大小限制：`gateway.wsMaxMessageBytes`（默认 32KB）。
- 连续 3 个非法帧将断开连接（code 1001）。

## 7. 在线状态（presence）

好友上线/下线时，gateway 向在线好友推送：

```json
{"type":"presence","from":"u_a","to":"u_b","data":"1","ts":1730000000}
```

`data` 为 `"1"` 上线、`"0"` 下线。该通知为 best-effort（单次最多推送 200 个好友），
权威在线状态可通过 `GET /v1/presence?uid=`（gateway 控制面，需管理密钥）查询。

## 8. 会话 ID 与历史拉取

会话 ID（conv_id）约定：

- 私聊：`p:<uid1>:<uid2>`（UID 字典序排序，双方一致）
- 群聊：`g:<gid>`

离线补偿采用"重连后拉取"：

```
GET /v1/messages/history?peer=u_yyy&after=0&limit=50
GET /v1/messages/history?group=g_zzz&after=100&limit=50
GET /v1/messages/history?conv=p:u_a:u_b&after=0&limit=50
```

请求头 `Authorization: Bearer <access token>`。返回按 `messages.id` 升序，客户端保存最大 id 作为下次的 `after`。

## 9. HTTP API 摘要

### user 服务（默认 :8081）

| 方法 | 路径 | 鉴权 | 说明 |
| --- | --- | --- | --- |
| GET | `/healthz` | - | 健康检查 |
| POST | `/v1/login` | - | 登录，返回 access/refresh token 与用户信息 |
| POST | `/v1/refresh` | - | 用 refresh token 换新 token |
| POST | `/v1/users` | Admin | 创建用户 |
| DELETE | `/v1/users/:uid` | Admin | 删除用户（可传 UID 或用户名） |
| GET | `/v1/users/self` | JWT | 当前用户信息 |
| GET | `/v1/users/:uid` | JWT | 查询用户（可传 UID 或用户名） |
| GET | `/v1/users` | Admin | 用户列表（keyword/offset/limit） |
| POST | `/v1/users/:uid/kick` | Admin | 踢下线 |
| POST | `/v1/users/:uid/disable` | Admin | 禁用并踢下线 |
| POST | `/v1/users/:uid/enable` | Admin | 启用 |
| GET | `/v1/friends` | JWT | 好友列表 |
| POST | `/v1/friends/:uid` | JWT | 添加好友（双向） |
| DELETE | `/v1/friends/:uid` | JWT | 删除好友 |
| POST | `/v1/groups` | JWT | 创建群（`{name, members}`） |
| GET | `/v1/groups` | JWT | 我加入的群 |
| GET | `/v1/groups/:gid` | JWT | 群信息 |
| POST | `/v1/groups/:gid/join` | JWT | 加入群 |
| POST | `/v1/groups/:gid/quit` | JWT | 退出群 |
| GET | `/v1/groups/:gid/members` | JWT | 成员分页 |
| GET | `/demo` | - | 演示页面（demo/index.html） |

### im 服务（默认 :8082）

| 方法 | 路径 | 鉴权 | 说明 |
| --- | --- | --- | --- |
| GET | `/healthz` | - | 健康检查 |
| POST | `/v1/messages/push` | Admin 或 JWT | 推送消息（管理方 from 可指定，普通用户 from 强制为自身） |
| GET | `/v1/messages/history` | JWT | 历史消息拉取（媒体消息返回新鲜签名 URL） |
| POST | `/v1/media/upload` | JWT 或 Admin | 上传媒体文件（multipart/form-data，字段名 file） |
| GET | `/v1/media/url?key=` | JWT 或 Admin | 刷新媒体签名 URL |

### gateway 控制面（默认 :8083，WebSocket 在 :8080/ws）

| 方法 | 路径 | 鉴权 | 说明 |
| --- | --- | --- | --- |
| GET | `/healthz` | - | 健康检查 |
| GET | `/v1/presence?uid=` | Admin | 在线状态与本网关连接数 |

鉴权头：`Authorization: Bearer <access token>`；管理接口：`X-Admin-Key: <adminKey>`。

## 10. 错误码表

| code | 含义 | HTTP |
| --- | --- | --- |
| 0 | 成功 | 200 |
| 1001 | 参数错误 | 400 |
| 1002 | 未认证（缺少/非法 token） | 401 |
| 1003 | token 已过期 | 401 |
| 1004 | 无权限 | 403 |
| 1005 | 用户不存在 | 404 |
| 1006 | 用户名已存在 | 409 |
| 1007 | 用户已禁用 | 403 |
| 1008 | 用户名或密码错误 | 401 |
| 1009 | 群组不存在 | 404 |
| 1010 | 群组人数已达上限 | 409 |
| 1011 | 不是群成员 | 403 |
| 1012 | 好友关系已存在 | 409 |
| 1013 | 好友关系不存在 | 404 |
| 1014 | 同类型端点会话已被顶替 | 401 |
| 1015 | 媒体消息参数非法（data/key/大小/类型） | 400 |
| 1101 | 被服务端踢下线 | 403 |
| 1102 | 鉴权超时 | 401 |
| 1103 | 消息体超过限制 | 400 |
| 1104 | 不支持的消息类型 | 400 |
| 2001 | 投递部分失败 | 500 |
| 2002 | 接收方不在线（仅语义提示，离线消息可拉取） | - |
| 2003 | 服务繁忙（队列满/熔断） | 429 |
| 2004 | 对象存储不可用（上传/签名失败） | 502 |
| 5000 | 内部错误 | 500 |

HTTP 错误响应体统一为：

```json
{"code": 1006, "msg": "用户名已存在"}
```
