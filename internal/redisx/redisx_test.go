// Package redisx 的单元测试：使用 miniredis 验证客户端创建与连通性检查。
package redisx

import (
	"context"
	"strconv"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"gogoim/internal/config"
)

// portOf 把 miniredis 的字符串端口转为 int。
func portOf(t *testing.T, mr *miniredis.Miniredis) int {
	t.Helper()
	port, err := strconv.Atoi(mr.Port())
	if err != nil {
		t.Fatalf("解析 miniredis 端口失败: %v", err)
	}
	return port
}

// TestNewNodeAndPing 校验单机客户端创建与 Ping。
func TestNewNodeAndPing(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("启动 miniredis 失败: %v", err)
	}
	defer mr.Close()
	host, port := mr.Host(), portOf(t, mr)
	cli, err := New(config.RedisConf{Host: host, Port: port, DB: 0, Type: "node", PoolSize: 2})
	if err != nil {
		t.Fatalf("创建客户端失败: %v", err)
	}
	defer cli.Close()
	if err := Ping(context.Background(), cli); err != nil {
		t.Fatalf("Ping 失败: %v", err)
	}
}

// TestNewClusterType 校验 cluster 配置返回集群客户端。
func TestNewClusterType(t *testing.T) {
	cli, err := New(config.RedisConf{Host: "127.0.0.1", Port: 6379, Type: "cluster", PoolSize: 1})
	if err != nil {
		t.Fatalf("创建集群客户端失败: %v", err)
	}
	defer cli.Close()
	if _, ok := cli.(*redis.ClusterClient); !ok {
		t.Fatalf("期望 *redis.ClusterClient，实际 %T", cli)
	}
}

// TestPingFailures 校验 nil 客户端与不可用 Redis 的错误。
func TestPingFailures(t *testing.T) {
	if err := Ping(context.Background(), nil); err == nil {
		t.Fatal("nil 客户端应报错")
	}
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("启动 miniredis 失败: %v", err)
	}
	host, port := mr.Host(), portOf(t, mr)
	mr.Close()
	cli, err := New(config.RedisConf{Host: host, Port: port, Type: "node", PoolSize: 1})
	if err != nil {
		t.Fatalf("创建客户端失败: %v", err)
	}
	defer cli.Close()
	if err := Ping(context.Background(), cli); err == nil {
		t.Fatal("Redis 已关闭，Ping 应报错")
	}
}
