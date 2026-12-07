// Package session 的单元测试：设备会话（access/refresh jti）写入、读取、删除与批量清理。
package session

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// newStore 创建基于 miniredis 的会话存储。
func newStore(t *testing.T) *Store {
	t.Helper()
	mr := miniredis.RunT(t)
	cli := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = cli.Close() })
	return New(cli)
}

// TestSetGetDelete 校验 access/refresh jti 的读写、覆盖与删除。
func TestSetGetDelete(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	if access, refresh, err := s.Get(ctx, "u_1", "web"); err != nil || access != "" || refresh != "" {
		t.Fatalf("不存在应返回空串: %v %q %q", err, access, refresh)
	}
	if err := s.Set(ctx, "u_1", "web", "access-1", "refresh-1", 60); err != nil {
		t.Fatalf("写入失败: %v", err)
	}
	if access, refresh, _ := s.Get(ctx, "u_1", "web"); access != "access-1" || refresh != "refresh-1" {
		t.Fatalf("读取不符: %s %s", access, refresh)
	}
	// 覆盖写入（同端再次登录）
	if err := s.Set(ctx, "u_1", "web", "access-2", "refresh-2", 60); err != nil {
		t.Fatalf("覆盖写入失败: %v", err)
	}
	if access, refresh, _ := s.Get(ctx, "u_1", "web"); access != "access-2" || refresh != "refresh-2" {
		t.Fatalf("覆盖后读取不符: %s %s", access, refresh)
	}
	if err := s.Delete(ctx, "u_1", "web"); err != nil {
		t.Fatalf("删除失败: %v", err)
	}
	if access, _, _ := s.Get(ctx, "u_1", "web"); access != "" {
		t.Fatalf("删除后应为空: %s", access)
	}
}

// TestDeleteAll 校验按 UID 前缀清理全部设备会话。
func TestDeleteAll(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	for _, device := range []string{"web", "app"} {
		if err := s.Set(ctx, "u_1", device, "a-"+device, "r-"+device, 60); err != nil {
			t.Fatalf("写入失败: %v", err)
		}
	}
	if err := s.Set(ctx, "u_2", "web", "a2", "r2", 60); err != nil {
		t.Fatalf("写入失败: %v", err)
	}
	if err := s.DeleteAll(ctx, "u_1"); err != nil {
		t.Fatalf("批量删除失败: %v", err)
	}
	for _, device := range []string{"web", "app"} {
		if access, _, _ := s.Get(ctx, "u_1", device); access != "" {
			t.Fatalf("u_1/%s 应被清理: %s", device, access)
		}
	}
	if access, _, _ := s.Get(ctx, "u_2", "web"); access != "a2" {
		t.Fatalf("其它用户会话不应被清理: %s", access)
	}
}

// TestTTL 校验会话 TTL 生效。
func TestTTL(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	cli := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = cli.Close() })
	s := New(cli)
	if err := s.Set(ctx, "u_1", "web", "a", "r", 30); err != nil {
		t.Fatalf("写入失败: %v", err)
	}
	if ttl := mr.TTL(Key("u_1", "web")); ttl <= 0 || ttl > 30*time.Second {
		t.Fatalf("TTL 不符: %v", ttl)
	}
}
