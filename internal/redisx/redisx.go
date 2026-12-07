// Package redisx 负责依据配置创建 Redis 客户端并做连通性检查。
package redisx

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"

	"gogoim/internal/config"
)

// Client 是 Redis 客户端接口别名（单机与集群共用）。
type Client = redis.UniversalClient

// New 依据配置创建 Redis 客户端；type=cluster 时返回集群客户端，否则返回单机客户端。
//
// 说明：集群模式只支持一个种子地址即可完成拓扑发现，多个种子可在 config.RedisConf.Addr 之外扩展。
func New(c config.RedisConf) (Client, error) {
	if c.IsCluster() {
		return redis.NewClusterClient(&redis.ClusterOptions{
			Addrs:    []string{c.Addr()},
			Password: c.Pass,
			PoolSize: c.PoolSize,
		}), nil
	}
	return redis.NewClient(&redis.Options{
		Addr:     c.Addr(),
		Password: c.Pass,
		DB:       c.DB,
		PoolSize: c.PoolSize,
	}), nil
}

// Ping 校验 Redis 连通性，启动阶段调用以便快速失败。
func Ping(ctx context.Context, cli redis.UniversalClient) error {
	if cli == nil {
		return fmt.Errorf("redis 客户端为空")
	}
	if err := cli.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("连接 Redis 失败: %w", err)
	}
	return nil
}
