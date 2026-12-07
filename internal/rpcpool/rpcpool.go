// Package rpcpool 按地址缓存 zrpc 直连客户端。
//
// 用途：im 服务需要按路由表里的 gateway rpc 地址点对点推送，user 服务需要按路由表
// 地址踢人。地址集合有界（网关实例数），因此这里只做缓存不做淘汰。
//
// 并发控制：mu 为池级互斥锁，仅在首次建立某地址客户端时短暂持锁；已存在时用只读快路径。
package rpcpool

import (
	"fmt"
	"sync"
	"time"

	"github.com/zeromicro/go-zero/zrpc"

	"gogoim/internal/rpcx"
)

// Pool 是按地址缓存 zrpc 客户端的连接池。
type Pool struct {
	mu      sync.Mutex
	clients map[string]zrpc.Client
	timeout time.Duration
}

// New 创建连接池；timeout 为单次调用超时。
func New(timeout time.Duration) *Pool {
	return &Pool{clients: make(map[string]zrpc.Client), timeout: timeout}
}

// Get 返回指定地址的客户端，不存在时创建（直连模式，不依赖 etcd）。
func (p *Pool) Get(addr string) (zrpc.Client, error) {
	if addr == "" {
		return nil, fmt.Errorf("rpc 地址为空")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if cli, ok := p.clients[addr]; ok {
		return cli, nil
	}
	timeout := p.timeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	cli, err := rpcx.NewClient(zrpc.RpcClientConf{
		Endpoints: []string{addr},
		NonBlock:  true,
		Timeout:   timeout.Milliseconds(),
	})
	if err != nil {
		return nil, fmt.Errorf("创建到 %s 的 rpc 客户端失败: %w", addr, err)
	}
	p.clients[addr] = cli
	return cli, nil
}

// Close 关闭所有缓存客户端。
func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for addr, cli := range p.clients {
		_ = cli.Conn().Close()
		delete(p.clients, addr)
	}
}
