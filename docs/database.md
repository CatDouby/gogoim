# gogoim 数据模型与存储说明

## 1. 存储选型

| 数据 | 存储 | 说明 |
| --- | --- | --- |
| 用户、好友、群、群成员、消息、幂等 | PostgreSQL | 生产默认；`internal/store/pg` |
| 路由表、设备会话、在线状态 | Redis | `im:rt:{uid}`（Hash，TTL 续期）、`im:dev:{uid}:{device}` |
| 群/私聊消息队列 | 内存 slice 或 Redis Stream | 由 `im.groupMsgDriver` 选择 |
| 图片/语音/文件对象 | MinIO / S3（OSS） | 由 `oss.driver` 选择；消息表只保存 `media_key` 等元数据 |

`postgres.driver=memory` 时会使用 `internal/store/mem`（单实例、重启丢数据），仅用于
本地演示与单元测试。

> 为什么不用 go-zero 的 `sqlx`：其批量插入与 `?` 占位符面向 MySQL，PostgreSQL 需要 `$n`。
> 因此本项目使用 `database/sql` + `pgx/v5/stdlib`，SQL 显式书写，便于用 `sqlmock` 单测。

## 2. 表结构

完整 SQL 见 `deploy/sql/001_init.sql`（与 `internal/store/pg/schema.sql` 内容一致，
`go test ./internal/store/pg` 会校验两者是否同步）。

### users

| 列 | 类型 | 说明 |
| --- | --- | --- |
| uid | TEXT PK | 全局唯一 UID，格式 `u_<32hex>` |
| name | TEXT UNIQUE | 用户名 |
| pass_hash | TEXT | bcrypt 哈希（禁止明文） |
| phone / email / avatar | TEXT | 基础资料 |
| status | SMALLINT | 0 正常 / 1 禁用 |
| online | SMALLINT | 0 离线 / 1 在线（由路由表重算后落库） |
| created_at / updated_at | TIMESTAMPTZ | 创建/更新时间 |
| last_login_at | TIMESTAMPTZ NULL | 最后登录时间 |

### friendships

| 列 | 说明 |
| --- | --- |
| user_id / friend_id | 双向保存（A→B 与 B→A 各一行），主键 `(user_id, friend_id)` |
| status | 1 表示有效 |
| created_at / updated_at | 时间字段 |

### groups / group_members

- `groups`：`gid`（`g_<32hex>`）、`name`、`owner_uid`、`member_max`、`member_count`。
- `group_members`：主键 `(group_id, uid)`，`role`（1 群主），索引 `uid`。
- 入群使用 `SELECT ... FOR UPDATE` 锁群行后校验人数，避免并发超员。

### messages（消息只存一份）

| 列 | 说明 |
| --- | --- |
| id | BIGSERIAL，历史拉取游标（全局单调） |
| msg_id | 服务端消息 ID（UUID），唯一 |
| conv_id | `p:<uid1>:<uid2>` 或 `g:<gid>` |
| sender_id | 发送人 UID（系统消息为 `system`） |
| receiver_id | 私聊接收人（群聊为空串） |
| group_id | 群 ID（私聊为空串） |
| msg_type | 1 文本 / 2 图片 / 3 语音 / 4 文件 |
| data | 文本消息内容；媒体消息为外部 URL（使用本服务对象存储时为空串，URL 由 key 动态签名） |
| media_key | 对象存储 key（`im/<uid>/<yyyy>/<mm>/<uuid><ext>`；文本/外部 URL 为空串） |
| media_name | 原始文件名（已清理路径与控制字符） |
| media_size | 文件字节数 |
| media_mime | MIME 类型（如 `image/png`、`application/pdf`） |
| created_at / updated_at | 时间字段 |

索引：`(conv_id, id)` 支撑会话内游标拉取；`(sender_id, created_at DESC)` 支撑按发送人排查；
`(media_key) WHERE media_key <> ''` 支撑按对象 key 排查媒体消息。

媒体消息的 URL 不落库：投递与历史拉取时由 im 服务按 `media_key` 生成带有效期的签名 URL
（`oss.presignExpire`），避免 URL 过期导致历史消息失效。外部 URL 模式则把 URL 存在 `data` 列。

常用查询示例：

```sql
-- 会话最近 50 条消息（游标方式）
SELECT id, msg_id, sender_id, msg_type, data, media_key, media_name, media_size, media_mime, created_at
FROM messages WHERE conv_id = 'p:u_a:u_b' AND id > 0 ORDER BY id LIMIT 50;

-- 某用户的图片消息
SELECT msg_id, media_key, media_size, created_at FROM messages
WHERE sender_id = 'u_xxx' AND msg_type = 2 ORDER BY id DESC LIMIT 20;

-- 幂等去重效果：同一 (sender_id, reqid) 只会有一条消息
SELECT i.sender_id, i.reqid, i.msg_id, i.status, m.conv_id
FROM idempotency i LEFT JOIN messages m ON m.msg_id = i.msg_id
WHERE i.sender_id = 'u_xxx' ORDER BY i.created_at DESC LIMIT 20;
```

### idempotency

主键 `(sender_id, reqid)`，`msg_id` 为首次成功生成的消息 ID，`status` 记录投递状态，
`result` 保存失败列表摘要。`Begin` 在**同一个事务**内完成"登记幂等键 + 写消息"，
因此重复请求不会再写消息。

## 3. 时间字段约定

- 数据库统一 `created_at` / `updated_at` / `last_login_at`；
- Go 结构体统一 `CreatedAt` / `UpdatedAt` / `LastLoginAt`；
- JSON 输出统一为秒级 int64。

## 4. 迁移

- 服务启动时若 `postgres.autoMigrate=true`，会执行内嵌 `schema.sql`（全部语句幂等）。
- 容器部署时 `docker-compose.yml` 还会把 `deploy/sql/001_init.sql` 挂载到 PostgreSQL 的
  `docker-entrypoint-initdb.d`，首次启动自动建表。
- 修改表结构时：先改 `internal/store/pg/schema.sql`，执行 `make sql` 同步部署副本，
  再运行 `go test ./internal/store/pg` 确认一致。

### 媒体字段升级（旧库）

`messages` 的媒体列通过幂等 `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` 提供，**旧库无需手工迁移**：
设置 `postgres.autoMigrate=true` 启动 user/im 即自动补列。也可手工执行：

```sql
ALTER TABLE messages ADD COLUMN IF NOT EXISTS media_key  TEXT   NOT NULL DEFAULT '';
ALTER TABLE messages ADD COLUMN IF NOT EXISTS media_name TEXT   NOT NULL DEFAULT '';
ALTER TABLE messages ADD COLUMN IF NOT EXISTS media_size BIGINT NOT NULL DEFAULT 0;
ALTER TABLE messages ADD COLUMN IF NOT EXISTS media_mime TEXT   NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS idx_messages_media ON messages (media_key) WHERE media_key <> '';
```

验证列已存在：

```sql
SELECT column_name, data_type, column_default
FROM information_schema.columns
WHERE table_name = 'messages' ORDER BY ordinal_position;
```

## 5. 连接与初始化（PostgreSQL）

```bash
# 生产/本地通用初始化（幂等，可重复执行）
psql "postgres://postgres:123456@localhost:5432/postgres?sslmode=disable" -f deploy/sql/001_init.sql

# 检查表是否创建
psql "postgres://postgres:123456@localhost:5432/postgres?sslmode=disable" -c '\dt'
```

配置对应 `imconfig.yml`：

```yaml
postgres:
  dsn: "postgres://user:pass@host:5432/db?sslmode=disable"
  driver: postgres
  maxOpen: 20
  maxIdle: 10
  connMaxLifetime: 3600
  autoMigrate: true
```

> `driver=memory` 为单实例内存存储（dev/测试），重启丢数据且不支持跨进程共享。

## 6. 真实 PostgreSQL 集成测试

默认测试使用 `sqlmock` 校验 SQL 形状；如需对真实 PG 跑核心流程（含媒体列写入/读取）：

```bash
$env:GOGOIM_PG_DSN = "postgres://postgres:123456@localhost:5432/postgres?sslmode=disable"
go test ./internal/store/pg -run TestIntegrationPostgres -v
```
