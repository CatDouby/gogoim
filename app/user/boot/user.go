// Package boot 装配 user 服务进程：user rpc + user api。
package boot

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"

	"github.com/zeromicro/go-zero/zrpc"
	userhandler "gogoim/app/user/internal/api/handler"
	userapisvc "gogoim/app/user/internal/api/svc"
	userserver "gogoim/app/user/internal/rpc/server"
	usersvc "gogoim/app/user/internal/rpc/svc"
	userpb "gogoim/app/user/rpc/pb"
	userclient "gogoim/app/user/rpc/user"
	coreboot "gogoim/internal/boot"
	"gogoim/internal/config"
	"gogoim/internal/deps"
	"gogoim/internal/runner"
)

// App 是 user 服务进程。
type App struct {
	Deps    *deps.Deps
	Comps   []runner.Component
	closers []func()
}

// New 装配 user 服务：zrpc server（业务）+ rest api server（HTTP）。
func New(ctx context.Context, cfg *config.Config) (*App, error) {
	d, err := coreboot.NewDeps(ctx, cfg)
	if err != nil {
		return nil, err
	}
	app := &App{Deps: d}
	app.closers = append(app.closers, d.Close)

	// 1) user rpc server
	rpcConf, err := cfg.RPC(cfg.UserRpc, "user-rpc")
	if err != nil {
		app.Close()
		return nil, err
	}
	rpcSvcCtx := usersvc.NewServiceContext(d)
	rpcSrv := zrpc.MustNewServer(rpcConf, func(gs *grpc.Server) {
		userpb.RegisterUserServer(gs, userserver.NewUserServer(rpcSvcCtx))
	})
	app.Comps = append(app.Comps, coreboot.NewComponent("user-rpc:"+rpcConf.ListenOn, func() error { rpcSrv.Start(); return nil }, func() error { rpcSrv.Stop(); return nil }))

	// 2) api 层通过 rpc 客户端访问同进程 rpc server（保持 go-zero 分层）
	rpcCli, err := coreboot.RPCClientTo(cfg, cfg.UserRpc, 3*time.Second)
	if err != nil {
		app.Close()
		return nil, fmt.Errorf("创建 user rpc 客户端失败: %w", err)
	}
	app.closers = append(app.closers, func() { _ = rpcCli.Conn().Close() })

	apiSvcCtx := userapisvc.NewServiceContext(d, userclient.NewUser(rpcCli))
	apiSrv, err := coreboot.RestServer(cfg, cfg.User.ListenOn, "user-api")
	if err != nil {
		app.Close()
		return nil, err
	}
	userhandler.Register(apiSrv, apiSvcCtx)
	app.Comps = append(app.Comps, coreboot.NewComponent("user-api:"+cfg.User.ListenOn, func() error { apiSrv.Start(); return nil }, func() error { apiSrv.Stop(); return nil }))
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
