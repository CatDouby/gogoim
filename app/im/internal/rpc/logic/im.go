// Package logic 实现 im 的 RPC 业务逻辑：消息发送与历史拉取。
package logic

import (
	"context"

	"gogoim/app/im/internal/engine"
	"gogoim/app/im/internal/rpc/svc"
	impb "gogoim/app/im/rpc/pb"
	"gogoim/internal/errs"
)

// Service 是 im RPC 业务逻辑。
type Service struct {
	engine *engine.Engine
}

// New 创建 im RPC 业务逻辑。
func New(svcCtx *svc.ServiceContext) *Service {
	return &Service{engine: svcCtx.Engine}
}

// Push 发送消息；重复的 (from, reqId) 返回首次结果，不重复投递。
func (s *Service) Push(ctx context.Context, in *impb.PushReq) (*impb.PushResp, error) {
	resp, err := s.engine.Push(ctx, in)
	if err != nil {
		return nil, errs.ToGRPC(err)
	}
	return resp, nil
}

// Pull 拉取历史消息（离线补偿）。
func (s *Service) Pull(ctx context.Context, in *impb.PullReq) (*impb.PullResp, error) {
	resp, err := s.engine.Pull(ctx, in)
	if err != nil {
		return nil, errs.ToGRPC(err)
	}
	return resp, nil
}
