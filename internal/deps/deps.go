// Package deps 汇总单个服务进程所需的公共依赖（存储、Redis、JWT、路由表、会话、网关客户端）。
//
// 设计目的：user/im/gateway 三个服务以及各自的 api/rpc 层共享同一份进程级依赖，
// 避免重复建连；同时把"依赖从哪来"集中到一处，便于 boot 层装配与单元测试替换。
package deps

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/zeromicro/go-zero/core/logx"

	"gogoim/internal/config"
	"gogoim/internal/gatewayrpc"
	"gogoim/internal/queue"
	"gogoim/internal/redisx"
	"gogoim/internal/route"
	"gogoim/internal/session"
	"gogoim/internal/store"
	"gogoim/internal/store/mem"
	"gogoim/internal/store/pg"
	"gogoim/internal/xjwt"
)

// Deps 是进程级公共依赖。
type Deps struct {
	Config   *config.Config
	Store    store.Store
	Redis    redisx.Client
	JWT      *xjwt.Manager
	Routes   *route.Store
	Sessions *session.Store
	Gateway  *gatewayrpc.Client
}

// New 依据配置初始化全部公共依赖；任一步失败立即返回错误（启动快速失败）。
func New(ctx context.Context, cfg *config.Config) (*Deps, error) {
	logx.MustSetup(cfg.Log)

	st, err := newStore(ctx, cfg)
	if err != nil {
		return nil, err
	}
	cli, err := redisx.New(cfg.Redis)
	if err != nil {
		_ = st.Close()
		return nil, err
	}
	if err := redisx.Ping(ctx, cli); err != nil {
		_ = cli.Close()
		_ = st.Close()
		return nil, err
	}
	jwtManager, err := xjwt.New(
		cfg.Auth.AccessSecret,
		cfg.Auth.PrivateKeyFile,
		cfg.Auth.PublicKeyFile,
		time.Duration(cfg.Auth.AccessExpire)*time.Second,
		time.Duration(cfg.RefreshExpire)*time.Second,
	)
	if err != nil {
		_ = cli.Close()
		_ = st.Close()
		return nil, err
	}
	rpcTimeout := time.Duration(cfg.Gateway.ImTimeout) * time.Millisecond
	if rpcTimeout <= 0 {
		rpcTimeout = 2 * time.Second
	}
	return &Deps{
		Config:   cfg,
		Store:    st,
		Redis:    cli,
		JWT:      jwtManager,
		Routes:   route.New(cli, time.Duration(cfg.Gateway.RouteTTL)*time.Second),
		Sessions: session.New(cli),
		Gateway:  gatewayrpc.New(rpcTimeout),
	}, nil
}

// newStore 依据配置创建存储实现并执行迁移。
func newStore(ctx context.Context, cfg *config.Config) (store.Store, error) {
	switch cfg.Postgres.Driver {
	case "memory":
		logx.Error("!Warning!  使用内存存储（dev 模式，单实例、重启丢数据）") // 没有警告级日志，使用 error 提醒
		return mem.New(), nil
	case "postgres":
		st, err := pg.New(cfg.Postgres)
		if err != nil {
			return nil, err
		}
		if cfg.Postgres.AutoMigrate {
			if err := st.Migrate(ctx); err != nil {
				_ = st.Close()
				return nil, fmt.Errorf("数据库迁移失败: %w", err)
			}
		}
		return st, nil
	default:
		return nil, fmt.Errorf("未知存储驱动: %s", cfg.Postgres.Driver)
	}
}

// NewQueue 依据驱动创建队列实例。
//
// consumer 建议使用 "<服务>-<hostname>-<pid>"，Redis Stream 驱动用它标记消费者，
// 崩溃后可通过 XPENDING/XCLAIM 重新认领未确认消息。
func (d *Deps) NewQueue(driver string, maxPerKey int, group, consumer string) (queue.Queue, error) {
	if driver == queue.DriverRedis && d.Redis == nil {
		return nil, fmt.Errorf("缺少 Redis 客户端")
	}
	return queue.New(queue.Options{
		Driver:         driver,
		MaxPerKey:      maxPerKey,
		Redis:          d.Redis,
		StreamGroup:    group,
		StreamConsumer: consumer,
		ClaimMinIdle:   30 * time.Second,
	})
}

// ConsumerName 返回当前进程的消费者名。
func ConsumerName(service string) string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "localhost"
	}
	return fmt.Sprintf("%s-%s-%d", service, host, os.Getpid())
}

// Close 释放公共依赖。
func (d *Deps) Close() {
	if d.Gateway != nil {
		d.Gateway.Close()
	}
	if d.Redis != nil {
		_ = d.Redis.Close()
	}
	if d.Store != nil {
		_ = d.Store.Close()
	}
}
