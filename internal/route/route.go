// Package route 维护"用户 UID -> 连接"的路由表。
//
// 存储选型：Redis Hash，key 为 im:rt:{uid}，field 为 connectionId，value 为连接元信息 JSON。
// 由于一个用户可能多端多连接，哈希天然支持；网关存活期间周期性续期 TTL，
// 网关宕机时最长 routeTTL 秒后僵尸路由自动过期。
//
// 并发控制：本包不持进程内锁（Store 只读配置）；所有并发正确性由 Redis 单命令/管道保证。
package route

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/redis/go-redis/v9"
)

// KeyPrefix 是路由表 key 前缀。
const KeyPrefix = "im:rt:"

// Key 返回用户路由表的 Redis key。
func Key(uid string) string {
	return KeyPrefix + uid
}

// Conn 是一条连接的路由信息。
type Conn struct {
	UID       string `json:"uid"` // 用户 UID
	ConnID    string `json:"cid"` // 连接 ID（device:uuid），同设备唯一
	Device    string `json:"dev"` // 端类型
	WsAddr    string `json:"ws"`  // 对外 WebSocket 地址（用于展示）
	RpcAddr   string `json:"rpc"` // 所在网关的 zrpc 地址（im 推送用）
	UpdatedAt int64  `json:"ts"`  // 最后续期时间（unix 秒）
}

// Store 是 Redis 路由表。
type Store struct {
	cli redis.UniversalClient
	ttl time.Duration
}

// New 创建路由表；ttl 为路由存活时间。
func New(cli redis.UniversalClient, ttl time.Duration) *Store {
	return &Store{cli: cli, ttl: ttl}
}

// TTL 返回路由存活时间。
func (s *Store) TTL() time.Duration { return s.ttl }

// encode 序列化连接信息。
func encode(c Conn) (string, error) {
	raw, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// Register 注册（或覆盖）一条连接路由并刷新 TTL。
func (s *Store) Register(ctx context.Context, c Conn) error {
	if c.UID == "" || c.ConnID == "" {
		return fmt.Errorf("路由缺少 uid 或 connId")
	}
	c.UpdatedAt = time.Now().Unix()
	value, err := encode(c)
	if err != nil {
		return err
	}
	pipe := s.cli.Pipeline()
	pipe.HSet(ctx, Key(c.UID), c.ConnID, value)
	pipe.Expire(ctx, Key(c.UID), s.ttl)
	_, err = pipe.Exec(ctx)
	return err
}

// Renew 批量续期本实例持有的连接，防止僵尸路由被误删。
func (s *Store) Renew(ctx context.Context, conns []Conn) error {
	if len(conns) == 0 {
		return nil
	}
	ts := time.Now().Unix()
	pipe := s.cli.Pipeline()
	uids := make(map[string]struct{}, len(conns))
	for _, c := range conns {
		c.UpdatedAt = ts
		value, err := encode(c)
		if err != nil {
			return err
		}
		pipe.HSet(ctx, Key(c.UID), c.ConnID, value)
		uids[c.UID] = struct{}{}
	}
	for uid := range uids {
		pipe.Expire(ctx, Key(uid), s.ttl)
	}
	_, err := pipe.Exec(ctx)
	return err
}

// Delete 删除单条连接路由；该用户已无连接时删除整个 key。
func (s *Store) Delete(ctx context.Context, uid, connID string) error {
	key := Key(uid)
	if err := s.cli.HDel(ctx, key, connID).Err(); err != nil {
		return err
	}
	n, err := s.cli.HLen(ctx, key).Result()
	if err != nil {
		return err
	}
	if n == 0 {
		return s.cli.Del(ctx, key).Err()
	}
	return nil
}

// DeleteAll 删除本实例的全部连接路由（网关优雅停机时调用）。
func (s *Store) DeleteAll(ctx context.Context, conns []Conn) error {
	if len(conns) == 0 {
		return nil
	}
	byUID := make(map[string][]string)
	for _, c := range conns {
		byUID[c.UID] = append(byUID[c.UID], c.ConnID)
	}
	pipe := s.cli.Pipeline()
	for uid, connIDs := range byUID {
		key := Key(uid)
		pipe.HDel(ctx, key, connIDs...)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return err
	}
	// 清理已经空的 key（容忍并发下删除失败，TTL 也会兜底）。
	for uid := range byUID {
		key := Key(uid)
		n, err := s.cli.HLen(ctx, key).Result()
		if err != nil {
			return err
		}
		if n == 0 {
			if err := s.cli.Del(ctx, key).Err(); err != nil {
				return err
			}
		}
	}
	return nil
}

// List 返回用户的全部连接，按 ConnID 排序保证确定性。
func (s *Store) List(ctx context.Context, uid string) ([]Conn, error) {
	values, err := s.cli.HGetAll(ctx, Key(uid)).Result()
	if err != nil {
		return nil, err
	}
	out := make([]Conn, 0, len(values))
	for _, value := range values {
		var c Conn
		if err := json.Unmarshal([]byte(value), &c); err != nil {
			// 单条脏数据不应影响整体推送，跳过即可（TTL 会最终清理）。
			continue
		}
		if c.UID == "" {
			c.UID = uid
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ConnID < out[j].ConnID })
	return out, nil
}

// ListByDevice 返回用户在某个端类型上的全部连接（同类型端点登录互斥使用）。
func (s *Store) ListByDevice(ctx context.Context, uid, device string) ([]Conn, error) {
	all, err := s.List(ctx, uid)
	if err != nil {
		return nil, err
	}
	out := make([]Conn, 0, 1)
	for _, c := range all {
		if c.Device == device {
			out = append(out, c)
		}
	}
	return out, nil
}

// Online 批量查询在线状态（路由表非空即在线）。
func (s *Store) Online(ctx context.Context, uids []string) (map[string]bool, error) {
	out := make(map[string]bool, len(uids))
	if len(uids) == 0 {
		return out, nil
	}
	pipe := s.cli.Pipeline()
	cmds := make(map[string]*redis.IntCmd, len(uids))
	for _, uid := range uids {
		cmds[uid] = pipe.HLen(ctx, Key(uid))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	for uid, cmd := range cmds {
		out[uid] = cmd.Val() > 0
	}
	return out, nil
}
