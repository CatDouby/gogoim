-- gogoim PostgreSQL 建表脚本（幂等：服务启动时可重复执行）。
-- 与 internal/store/pg/schema.sql 内容保持一致，deploy/sql/001_init.sql 为部署副本。

CREATE TABLE IF NOT EXISTS users (
    uid           TEXT PRIMARY KEY,
    name          TEXT NOT NULL UNIQUE,
    pass_hash     TEXT NOT NULL,
    phone         TEXT NOT NULL DEFAULT '',
    email         TEXT NOT NULL DEFAULT '',
    avatar        TEXT NOT NULL DEFAULT '',
    status        SMALLINT NOT NULL DEFAULT 0, -- 0 正常 1 禁用
    online        SMALLINT NOT NULL DEFAULT 0, -- 0 离线 1 在线
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_login_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS friendships (
    user_id    TEXT NOT NULL REFERENCES users (uid) ON DELETE CASCADE,
    friend_id  TEXT NOT NULL REFERENCES users (uid) ON DELETE CASCADE,
    status     SMALLINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, friend_id)
);

CREATE INDEX IF NOT EXISTS idx_friendships_friend ON friendships (friend_id);

CREATE TABLE IF NOT EXISTS groups (
    gid          TEXT PRIMARY KEY,
    name         TEXT NOT NULL,
    owner_uid    TEXT NOT NULL,
    member_max   INT NOT NULL DEFAULT 2000,
    member_count INT NOT NULL DEFAULT 0,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS group_members (
    group_id   TEXT NOT NULL REFERENCES groups (gid) ON DELETE CASCADE,
    uid        TEXT NOT NULL REFERENCES users (uid) ON DELETE CASCADE,
    role       SMALLINT NOT NULL DEFAULT 0, -- 0 普通成员 1 群主
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (group_id, uid)
);

CREATE INDEX IF NOT EXISTS idx_group_members_uid ON group_members (uid);

CREATE TABLE IF NOT EXISTS messages (
    id          BIGSERIAL PRIMARY KEY,
    msg_id      TEXT NOT NULL UNIQUE,
    conv_id     TEXT NOT NULL,
    sender_id   TEXT NOT NULL,
    receiver_id TEXT NOT NULL DEFAULT '',
    group_id    TEXT NOT NULL DEFAULT '',
    msg_type    SMALLINT NOT NULL,
    data        TEXT NOT NULL,
    media_key   TEXT NOT NULL DEFAULT '', -- 对象存储 key（图片/语音/文件消息）
    media_name  TEXT NOT NULL DEFAULT '', -- 原始文件名
    media_size  BIGINT NOT NULL DEFAULT 0, -- 字节数
    media_mime  TEXT NOT NULL DEFAULT '', -- MIME 类型
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 兼容已存在的数据库：幂等补列（重复执行安全）。
ALTER TABLE messages ADD COLUMN IF NOT EXISTS media_key TEXT NOT NULL DEFAULT '';
ALTER TABLE messages ADD COLUMN IF NOT EXISTS media_name TEXT NOT NULL DEFAULT '';
ALTER TABLE messages ADD COLUMN IF NOT EXISTS media_size BIGINT NOT NULL DEFAULT 0;
ALTER TABLE messages ADD COLUMN IF NOT EXISTS media_mime TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS idx_messages_conv ON messages (conv_id, id);
CREATE INDEX IF NOT EXISTS idx_messages_sender ON messages (sender_id, created_at DESC);
-- 仅索引媒体消息（文本消息 media_key 为空串）。
CREATE INDEX IF NOT EXISTS idx_messages_media ON messages (media_key) WHERE media_key <> '';

CREATE TABLE IF NOT EXISTS idempotency (
    sender_id  TEXT NOT NULL,
    reqid      TEXT NOT NULL,
    msg_id     TEXT NOT NULL,
    status     SMALLINT NOT NULL DEFAULT 0, -- 0 accepted 1 delivered 2 failed
    result     TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (sender_id, reqid)
);
