// Package boot 提供三个服务共用的装配工具（HTTP 错误格式、组件适配、rest/zrpc 构造）。
//
// 各服务的具体装配代码放在 app/<service>/boot 包中，以便合法引用该服务自己的
// internal 包（Go 的 internal 可见性规则要求导入方在同一 internal 根的父目录下）。
package boot

import (
	"context"
	"fmt"
	"time"

	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/httpx"
	"github.com/zeromicro/go-zero/zrpc"

	"gogoim/internal/config"
	"gogoim/internal/deps"
	"gogoim/internal/errs"
	"gogoim/internal/rpcx"
	"gogoim/internal/runner"
)

// SetupHTTPErrorHandler 设置统一的 HTTP 错误响应格式：{"code":<int>,"msg":"..."}。
//
// 该设置是进程级全局配置，服务启动时调用一次；测试中也可调用以保证行为一致。
func SetupHTTPErrorHandler() {
	httpx.SetErrorHandler(func(err error) (int, any) {
		e := errs.FromGRPC(err)
		return errs.HTTPStatus(e.Code), map[string]any{
			"code": int(e.Code),
			"msg":  e.Msg,
		}
	})
}

// component 把"阻塞启动 + 停止"的函数对适配为 runner.Component。
type component struct {
	name  string
	start func() error
	stop  func() error
}

// Name 返回组件名。
func (c *component) Name() string { return c.name }

// Start 启动组件并阻塞。
func (c *component) Start() error {
	return c.start()
}

// Stop 停止组件。
func (c *component) Stop() error {
	if c.stop != nil {
		return c.stop()
	}
	return nil
}

// NewComponent 创建 runner 组件。
func NewComponent(name string, start func() error, stop func() error) runner.Component {
	return &component{name: name, start: start, stop: stop}
}

// NewDeps 初始化公共依赖并包装错误信息。
func NewDeps(ctx context.Context, cfg *config.Config) (*deps.Deps, error) {
	d, err := deps.New(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("初始化依赖失败: %w", err)
	}
	return d, nil
}

// RPCClientTo 创建指向指定 RPC 段落监听地址的 zrpc 客户端（进程内自调用）。
func RPCClientTo(cfg *config.Config, section config.RPCConf, timeout time.Duration) (zrpc.Client, error) {
	dialAddr, err := cfg.DialAddr(section.ListenOn)
	if err != nil {
		return nil, err
	}
	direct := section
	direct.Endpoints = []string{dialAddr}
	return rpcx.NewClient(cfg.RPCClient(direct, timeout))
}

// RestServer 依据监听地址创建 go-zero rest server，并启用 CORS（演示页跨源调用）。
func RestServer(cfg *config.Config, listenOn, name string) (*rest.Server, error) {
	restConf, err := cfg.RestConf(listenOn, name)
	if err != nil {
		return nil, fmt.Errorf("构造 %s 配置失败: %w", name, err)
	}
	return rest.MustNewServer(restConf, rest.WithCors("*")), nil
}
