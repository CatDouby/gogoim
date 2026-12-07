// Package boot 装配 gateway 服务进程：gateway rpc + WebSocket 服务器 + 控制面 API。
package boot

import (
	"context"
	"fmt"
	"time"

	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"

	gatewayhandler "gogoim/app/gateway/internal/api/handler"
	gatewayapisvc "gogoim/app/gateway/internal/api/svc"
	gatewayserver "gogoim/app/gateway/internal/rpc/server"
	gatewaysvc "gogoim/app/gateway/internal/rpc/svc"
	"gogoim/app/gateway/internal/ws"
	gatewaypb "gogoim/app/gateway/rpc/pb"
	imclient "gogoim/app/im/rpc/im"
	userclient "gogoim/app/user/rpc/user"
	coreboot "gogoim/internal/boot"
	"gogoim/internal/config"
	"gogoim/internal/deps"
	"gogoim/internal/rpcx"
	"gogoim/internal/runner"
)

// App 是 gateway 服务进程。
type App struct {
	Deps    *deps.Deps
	Comps   []runner.Component
	closers []func()
}

// New 装配 gateway 服务。
func New(ctx context.Context, cfg *config.Config) (*App, error) {
	d, err := coreboot.NewDeps(ctx, cfg)
	if err != nil {
		return nil, err
	}
	app := &App{Deps: d}
	app.closers = append(app.closers, d.Close)

	// 依赖的 user / im rpc 客户端（保留配置中的 endpoints/etcd 语义，NonBlock 便于先启动）。
	userCli, err := rpcx.NewClient(cfg.RPCClient(cfg.UserRpc, 3*time.Second))
	if err != nil {
		app.Close()
		return nil, fmt.Errorf("创建 user rpc 客户端失败: %w", err)
	}
	app.closers = append(app.closers, func() { _ = userCli.Conn().Close() })
	imCli, err := rpcx.NewClient(cfg.RPCClient(cfg.ImRpc, 2*time.Second))
	if err != nil {
		app.Close()
		return nil, fmt.Errorf("创建 im rpc 客户端失败: %w", err)
	}
	app.closers = append(app.closers, func() { _ = imCli.Conn().Close() })

	advertiseRpc := cfg.Gateway.AdvertiseRpc
	if advertiseRpc == "" {
		advertiseRpc, err = cfg.DialAddr(cfg.GatewayRpc.ListenOn)
		if err != nil {
			app.Close()
			return nil, fmt.Errorf("gateway.advertiseRpc 缺失且无法从 gatewayRpc.listenOn 推导: %w", err)
		}
	}
	advertiseWs := cfg.Gateway.AdvertiseWs
	if advertiseWs == "" {
		dial, dialErr := cfg.DialAddr(cfg.Gateway.WsListenOn)
		if dialErr != nil {
			app.Close()
			return nil, dialErr
		}
		advertiseWs = "ws://" + dial + cfg.Gateway.WsPath
	}

	gwServer := ws.New(ws.Config{
		ListenOn:        cfg.Gateway.WsListenOn,
		Path:            cfg.Gateway.WsPath,
		AdvertiseWs:     advertiseWs,
		AdvertiseRpc:    advertiseRpc,
		PingInterval:    time.Duration(cfg.Gateway.WsPingInterval) * time.Second,
		PongTimeout:     time.Duration(cfg.Gateway.WsPongTimeout) * time.Second,
		AuthTimeout:     time.Duration(cfg.Gateway.WsAuthTimeout) * time.Second,
		MaxMessageBytes: cfg.Gateway.WsMaxMessageBytes,
		SendQueue:       cfg.Gateway.WsSendQueue,
		Inflight:        cfg.Gateway.WsInflight,
		Workers:         cfg.Gateway.ImWorkers,
		ImTimeout:       time.Duration(cfg.Gateway.ImTimeout) * time.Millisecond,
		RouteRenew:      time.Duration(cfg.Gateway.RouteRenew) * time.Second,
	}, ws.Deps{
		JWT:     d.JWT,
		Routes:  d.Routes,
		User:    userclient.NewUser(userCli),
		Im:      imclient.NewIm(imCli),
		Gateway: d.Gateway,
	})
	// 连接注册表由 ws 服务器持有，rpc/api 层复用同一实例（不能各自 new，否则踢人/推送查不到连接）。
	registry := gwServer.Registry()

	// 1) gateway rpc server
	rpcConf, err := cfg.RPC(cfg.GatewayRpc, "gateway-rpc")
	if err != nil {
		app.Close()
		return nil, err
	}
	rpcSvcCtx := gatewaysvc.NewServiceContext(d, registry)
	rpcSrv := zrpc.MustNewServer(rpcConf, func(gs *grpc.Server) {
		gatewaypb.RegisterGatewayServer(gs, gatewayserver.NewGatewayServer(rpcSvcCtx))
	})
	app.Comps = append(app.Comps, coreboot.NewComponent("gateway-rpc:"+rpcConf.ListenOn, func() error { rpcSrv.Start(); return nil }, func() error { rpcSrv.Stop(); return nil }))

	// 2) WebSocket 服务器
	app.Comps = append(app.Comps, coreboot.NewComponent("gateway-ws:"+cfg.Gateway.WsListenOn, gwServer.Start, gwServer.Stop))

	// 3) 控制面 API
	apiSvcCtx := gatewayapisvc.NewServiceContext(d, registry)
	apiSrv, err := coreboot.RestServer(cfg, cfg.Gateway.APIListenOn, "gateway-api")
	if err != nil {
		app.Close()
		return nil, err
	}
	gatewayhandler.Register(apiSrv, apiSvcCtx)
	app.Comps = append(app.Comps, coreboot.NewComponent("gateway-api:"+cfg.Gateway.APIListenOn, func() error { apiSrv.Start(); return nil }, func() error { apiSrv.Stop(); return nil }))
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
