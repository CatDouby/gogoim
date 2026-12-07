// Package rpcx 统一创建 zrpc 客户端，并默认开启 WaitForReady。
//
// 原因：服务启动顺序不确定（例如 gateway 先启动、im 后启动；api 层通过 rpc 调用同进程
// 但稍后才监听的 rpc server）。zrpc 默认 NonBlock 客户端在连接就绪前调用会立即返回
// Unavailable；开启 grpc.WaitForReady(true) 后，调用会等待连接建立直到上下文超时，
// 从而避免"启动瞬间的第一个请求失败"。
package rpcx

import (
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
)

// dialOptions 是所有客户端共用的 gRPC 拨号选项。
func clientOptions() []zrpc.ClientOption {
	return []zrpc.ClientOption{
		zrpc.WithDialOption(grpc.WithDefaultCallOptions(grpc.WaitForReady(true))),
	}
}

// NewClient 创建 zrpc 客户端（带 WaitForReady）。
func NewClient(conf zrpc.RpcClientConf) (zrpc.Client, error) {
	return zrpc.NewClient(conf, clientOptions()...)
}

// MustNewClient 创建 zrpc 客户端，失败直接 panic（启动期使用，属于不可恢复错误）。
func MustNewClient(conf zrpc.RpcClientConf) zrpc.Client {
	return zrpc.MustNewClient(conf, clientOptions()...)
}
