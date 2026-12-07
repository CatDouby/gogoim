// Package boot 装配 im 服务进程：消息引擎 + im rpc + im api。
package boot

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"

	"gogoim/app/im/internal/api/handler"
	imapisvc "gogoim/app/im/internal/api/svc"
	"gogoim/app/im/internal/engine"
	imserver "gogoim/app/im/internal/rpc/server"
	imsvc "gogoim/app/im/internal/rpc/svc"
	impb "gogoim/app/im/rpc/pb"
	userclient "gogoim/app/user/rpc/user"
	coreboot "gogoim/internal/boot"
	"gogoim/internal/config"
	"gogoim/internal/deps"
	"gogoim/internal/media"
	"gogoim/internal/oss"
	"gogoim/internal/rpcx"
	"gogoim/internal/runner"
)

// App 是 im 服务进程。
type App struct {
	Deps    *deps.Deps
	Comps   []runner.Component
	closers []func()
}

// New 装配 im 服务。
func New(ctx context.Context, cfg *config.Config) (*App, error) {
	d, err := coreboot.NewDeps(ctx, cfg)
	if err != nil {
		return nil, err
	}
	app := &App{Deps: d}
	app.closers = append(app.closers, d.Close)

	// 引擎需要 user rpc 查询群成员分页（读扩散分批扇出）。
	userCli, err := rpcx.NewClient(cfg.RPCClient(cfg.UserRpc, 3*time.Second))
	if err != nil {
		app.Close()
		return nil, fmt.Errorf("创建 user rpc 客户端失败: %w", err)
	}
	app.closers = append(app.closers, func() { _ = userCli.Conn().Close() })

	// 对象存储与媒体服务（图片/语音/文件消息）：仅 im 服务需要，fail fast 报错便于排查。
	ossCfg := cfg.OSSConfig()
	storage, err := oss.New(ossCfg)
	if err != nil {
		app.Close()
		return nil, fmt.Errorf("初始化对象存储失败: %w", err)
	}
	app.closers = append(app.closers, func() { _ = storage.Close() })
	mediaSvc := media.New(storage, ossCfg)

	// 队列：群消息按群一个队列，私聊按接收人 UID 哈希分片。
	consumer := deps.ConsumerName("im")
	groupQueue, err := d.NewQueue(cfg.Im.GroupMsgDriver, cfg.Im.GroupMsgMax, "imworkers", consumer+"-group")
	if err != nil {
		app.Close()
		return nil, fmt.Errorf("创建群消息队列失败: %w", err)
	}
	shardQueue, err := d.NewQueue(cfg.Im.ShardQueueDriver(), cfg.Im.GroupMsgMax, "imworkers", consumer+"-shard")
	if err != nil {
		_ = groupQueue.Close()
		app.Close()
		return nil, fmt.Errorf("创建私聊队列失败: %w", err)
	}
	eng := engine.New(cfg, d.Store, d.Routes, userclient.NewUser(userCli), d.Gateway, mediaSvc, groupQueue, shardQueue)
	engineCtx, engineCancel := context.WithCancel(context.Background())
	if err := eng.Start(engineCtx); err != nil {
		engineCancel()
		_ = groupQueue.Close()
		_ = shardQueue.Close()
		app.Close()
		return nil, fmt.Errorf("启动消息引擎失败: %w", err)
	}

	// 引擎组件：Start 阻塞到停止；Stop 先停消费者再关队列。
	engineStop := make(chan struct{})
	var stopOnce sync.Once
	app.closers = append(app.closers, func() {
		stopOnce.Do(func() { close(engineStop) })
		engineCancel()
	})
	app.Comps = append(app.Comps, coreboot.NewComponent("im-engine", func() error {
		<-engineStop
		return nil
	}, func() error {
		stopOnce.Do(func() { close(engineStop) })
		return eng.Stop()
	}))

	// 1) im rpc server
	rpcConf, err := cfg.RPC(cfg.ImRpc, "im-rpc")
	if err != nil {
		app.Close()
		return nil, err
	}
	rpcSvcCtx := imsvc.NewServiceContext(d, eng)
	rpcSrv := zrpc.MustNewServer(rpcConf, func(gs *grpc.Server) {
		impb.RegisterImServer(gs, imserver.NewImServer(rpcSvcCtx))
	})
	app.Comps = append(app.Comps, coreboot.NewComponent("im-rpc:"+rpcConf.ListenOn,
		func() error { rpcSrv.Start(); return nil }, func() error { rpcSrv.Stop(); return nil }))

	// 2) im api server
	apiSvcCtx := imapisvc.NewServiceContext(d, eng, mediaSvc)
	apiSrv, err := coreboot.RestServer(cfg, cfg.Im.ListenOn, "im-api")
	if err != nil {
		app.Close()
		return nil, err
	}
	handler.Register(apiSrv, apiSvcCtx)
	app.Comps = append(app.Comps, coreboot.NewComponent("im-api:"+cfg.Im.ListenOn,
		func() error { apiSrv.Start(); return nil }, func() error { apiSrv.Stop(); return nil }))
	return app, nil
}

// Run 运行服务直到收到停止指令，并在退出前释放资源。
func (a *App) Run(ctx context.Context, params runner.Params) error {
	err := runner.Run(ctx, a.Comps, params)
	a.Close()
	return err
}

// Close 释放服务资源（幂等）。
func (a *App) Close() {
	for i := len(a.closers) - 1; i >= 0; i-- {
		a.closers[i]()
	}
	a.closers = nil
}
