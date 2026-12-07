// Package route 的单元测试：使用 miniredis 验证路由注册、续期、删除与查询。
package route

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// newTestStore 启动 miniredis 并返回路由表 Store 与客户端。
func newTestStore(t *testing.T, ttl time.Duration) (*Store, *miniredis.Miniredis, redis.UniversalClient) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("启动 miniredis 失败: %v", err)
	}
	t.Cleanup(mr.Close)
	cli := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = cli.Close() })
	return New(cli, ttl), mr, cli
}

// TestRegisterListAndTTL 校验注册、查询与 TTL 设置。
func TestRegisterListAndTTL(t *testing.T) {
	ctx := context.Background()
	s, mr, _ := newTestStore(t, 45*time.Second)
	c := Conn{UID: "u_1", ConnID: "web:1", Device: "web", WsAddr: "ws1", RpcAddr: "rpc1"}
	if err := s.Register(ctx, c); err != nil {
		t.Fatalf("注册失败: %v", err)
	}
	if ttl := mr.TTL(Key("u_1")); ttl != 45*time.Second {
		t.Fatalf("TTL 不符: %v", ttl)
	}
	list, err := s.List(ctx, "u_1")
	if err != nil || len(list) != 1 || list[0].ConnID != "web:1" {
		t.Fatalf("查询路由失败: %v %+v", err, list)
	}
	if list[0].UpdatedAt == 0 {
		t.Fatal("应记录续期时间")
	}
}

// TestMultiConnAndDelete 校验多连接、单条删除与 key 清理。
func TestMultiConnAndDelete(t *testing.T) {
	ctx := context.Background()
	s, _, _ := newTestStore(t, time.Minute)
	for _, id := range []string{"web:1", "app:2"} {
		if err := s.Register(ctx, Conn{UID: "u_1", ConnID: id, Device: id[:3], WsAddr: "ws", RpcAddr: "rpc"}); err != nil {
			t.Fatal(err)
		}
	}
	list, _ := s.List(ctx, "u_1")
	if len(list) != 2 || list[0].ConnID != "app:2" {
		t.Fatalf("路由应按 ConnID 排序: %+v", list)
	}
	if err := s.Delete(ctx, "u_1", "web:1"); err != nil {
		t.Fatalf("删除单条失败: %v", err)
	}
	if list, _ := s.List(ctx, "u_1"); len(list) != 1 {
		t.Fatalf("剩余连接数应为 1: %+v", list)
	}
	if err := s.Delete(ctx, "u_1", "app:2"); err != nil {
		t.Fatalf("删除最后一条失败: %v", err)
	}
	if _, err := s.List(ctx, "u_1"); err != nil {
		t.Fatalf("查询空路由不应报错: %v", err)
	}
}

// TestRenewAndExpire 校验续期会延长 TTL，过期后路由消失。
func TestRenewAndExpire(t *testing.T) {
	ctx := context.Background()
	s, mr, _ := newTestStore(t, 10*time.Second)
	c := Conn{UID: "u_1", ConnID: "web:1", Device: "web"}
	if err := s.Register(ctx, c); err != nil {
		t.Fatal(err)
	}
	mr.FastForward(8 * time.Second)
	if err := s.Renew(ctx, []Conn{c}); err != nil {
		t.Fatalf("续期失败: %v", err)
	}
	mr.FastForward(8 * time.Second)
	if list, _ := s.List(ctx, "u_1"); len(list) != 1 {
		t.Fatalf("续期后应仍存在: %+v", list)
	}
	mr.FastForward(11 * time.Second)
	if list, _ := s.List(ctx, "u_1"); len(list) != 0 {
		t.Fatalf("过期后应清空: %+v", list)
	}
}

// TestDeleteAll 校验网关停机时批量清理路由。
func TestDeleteAll(t *testing.T) {
	ctx := context.Background()
	s, _, cli := newTestStore(t, time.Minute)
	conns := []Conn{
		{UID: "u_1", ConnID: "web:1", Device: "web"},
		{UID: "u_1", ConnID: "app:1", Device: "app"},
		{UID: "u_2", ConnID: "web:2", Device: "web"},
	}
	for _, c := range conns {
		if err := s.Register(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.DeleteAll(ctx, conns); err != nil {
		t.Fatalf("批量删除失败: %v", err)
	}
	for _, uid := range []string{"u_1", "u_2"} {
		n, err := cli.Exists(ctx, Key(uid)).Result()
		if err != nil || n != 0 {
			t.Fatalf("key %s 应被删除: %v %d", Key(uid), err, n)
		}
	}
}

// TestListByDeviceAndOnline 校验按设备查询与批量在线状态。
func TestListByDeviceAndOnline(t *testing.T) {
	ctx := context.Background()
	s, _, _ := newTestStore(t, time.Minute)
	conns := []Conn{
		{UID: "u_1", ConnID: "web:1", Device: "web"},
		{UID: "u_1", ConnID: "app:1", Device: "app"},
		{UID: "u_2", ConnID: "web:2", Device: "web"},
	}
	for _, c := range conns {
		if err := s.Register(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	webs, err := s.ListByDevice(ctx, "u_1", "web")
	if err != nil || len(webs) != 1 || webs[0].ConnID != "web:1" {
		t.Fatalf("按设备查询失败: %v %+v", err, webs)
	}
	online, err := s.Online(ctx, []string{"u_1", "u_2", "u_3"})
	if err != nil {
		t.Fatalf("在线查询失败: %v", err)
	}
	if !online["u_1"] || !online["u_2"] || online["u_3"] {
		t.Fatalf("在线状态不符: %+v", online)
	}
}
