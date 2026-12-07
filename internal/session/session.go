// Package session 维护"用户 + 端类型 -> 当前有效 JWT 凭证"的登录会话。
//
// 语义：同类型端点只允许一个登录。登录时覆盖该设备的 access/refresh jti，旧 token 的 jti
// 在 AuthCheck（连接鉴权）与 Refresh（刷新令牌）时不再匹配，从而立即失效；
// 同时登录流程会主动踢掉旧连接。
//
// 存储：Redis 单 key 字符串，值为 "<accessJti>|<refreshJti>"，
// key 为 im:dev:{uid}:{device}，TTL 与 refresh token 一致；踢下线/禁用会删除该 key。
//
// 并发控制：本包无进程内锁，依赖 Redis 单命令原子性。
package session

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// KeyPrefix 是设备会话 key 前缀。
const KeyPrefix = "im:dev:"

// jtiSep 是 access/refresh jti 的分隔符。
const jtiSep = "|"

// Key 返回设备会话的 Redis key。
func Key(uid, device string) string {
	return KeyPrefix + uid + ":" + device
}

// Store 是设备会话存储。
type Store struct {
	cli redis.UniversalClient
}

// New 创建会话存储。
func New(cli redis.UniversalClient) *Store {
	return &Store{cli: cli}
}

// Set 写入（覆盖）设备当前的 access/refresh jti，并设置 TTL。
func (s *Store) Set(ctx context.Context, uid, device, accessJTI, refreshJTI string, ttlSeconds int64) error {
	value := accessJTI + jtiSep + refreshJTI
	return s.cli.Set(ctx, Key(uid, device), value, time.Duration(ttlSeconds)*time.Second).Err()
}

// Get 读取设备当前的 access/refresh jti；不存在时返回两个空串，不视为错误。
func (s *Store) Get(ctx context.Context, uid, device string) (accessJTI, refreshJTI string, err error) {
	val, err := s.cli.Get(ctx, Key(uid, device)).Result()
	if errors.Is(err, redis.Nil) {
		return "", "", nil
	}
	if err != nil {
		return "", "", err
	}
	parts := strings.SplitN(val, jtiSep, 2)
	if len(parts) == 1 {
		// 兼容早期只存 access jti 的会话值。
		return parts[0], "", nil
	}
	return parts[0], parts[1], nil
}

// Delete 删除设备会话。
func (s *Store) Delete(ctx context.Context, uid, device string) error {
	return s.cli.Del(ctx, Key(uid, device)).Err()
}

// DeleteAll 删除用户的全部设备会话（踢下线/禁用时调用，使旧 token 立即失效）。
//
// 实现使用 SCAN 增量遍历，避免 KEYS 阻塞 Redis；单次 SCAN 数量固定为 100。
func (s *Store) DeleteAll(ctx context.Context, uid string) error {
	pattern := KeyPrefix + uid + ":*"
	var cursor uint64
	for {
		keys, next, err := s.cli.Scan(ctx, cursor, pattern, 100).Result()
		if err != nil {
			return err
		}
		if len(keys) > 0 {
			if err := s.cli.Del(ctx, keys...).Err(); err != nil {
				return err
			}
		}
		cursor = next
		if cursor == 0 {
			return nil
		}
	}
}
