// Package gatewayrpc 封装对 gateway zrpc 服务的点对点调用。
//
// 调用方（im 推送、user 踢人）从 Redis 路由表拿到目标网关的 rpc 地址后，通过本包
// 按地址建立/复用直连客户端。超时由 rpcpool 的客户端配置保证。
package gatewayrpc

import (
	"context"
	"fmt"
	"time"

	gatewayclient "gogoim/app/gateway/rpc/gateway"
	gatewaypb "gogoim/app/gateway/rpc/pb"
	"gogoim/internal/rpcpool"
)

// Client 是 gateway rpc 客户端集合。
type Client struct {
	pool *rpcpool.Pool
}

// New 创建 gateway rpc 客户端；timeout 为单次调用超时。
func New(timeout time.Duration) *Client {
	return &Client{pool: rpcpool.New(timeout)}
}

// Close 释放缓存的连接。
func (c *Client) Close() { c.pool.Close() }

// Push 向指定网关批量推送已序列化的 Envelope。
func (c *Client) Push(ctx context.Context, addr string, payload []byte, targets []*gatewaypb.Target, excludeConnID string) (*gatewaypb.PushResp, error) {
	cli, err := c.pool.Get(addr)
	if err != nil {
		return nil, err
	}
	resp, err := gatewayclient.NewGateway(cli).Push(ctx, &gatewaypb.PushReq{
		Targets:       targets,
		Payload:       payload,
		ExcludeConnId: excludeConnID,
	})
	if err != nil {
		return nil, fmt.Errorf("调用网关 %s 推送失败: %w", addr, err)
	}
	return resp, nil
}

// Kick 通知指定网关踢掉用户连接。
func (c *Client) Kick(ctx context.Context, addr, uid string, connIDs []string, reason string, code int32) (*gatewaypb.KickResp, error) {
	cli, err := c.pool.Get(addr)
	if err != nil {
		return nil, err
	}
	resp, err := gatewayclient.NewGateway(cli).Kick(ctx, &gatewaypb.KickReq{
		Uid:     uid,
		ConnIds: connIDs,
		Reason:  reason,
		Code:    code,
	})
	if err != nil {
		return nil, fmt.Errorf("调用网关 %s 踢人失败: %w", addr, err)
	}
	return resp, nil
}
