// Package server 把 gRPC 请求转交给 im 业务逻辑。
package server

import (
	"context"

	"gogoim/app/im/internal/rpc/logic"
	"gogoim/app/im/internal/rpc/svc"
	impb "gogoim/app/im/rpc/pb"
)

// ImServer 实现 pb.ImServer。
type ImServer struct {
	impb.UnimplementedImServer
	svcCtx *svc.ServiceContext
	logic  *logic.Service
}

// NewImServer 创建 ImServer。
func NewImServer(svcCtx *svc.ServiceContext) *ImServer {
	return &ImServer{svcCtx: svcCtx, logic: logic.New(svcCtx)}
}

// Push 发送消息。
func (s *ImServer) Push(ctx context.Context, in *impb.PushReq) (*impb.PushResp, error) {
	return s.logic.Push(ctx, in)
}

// Pull 拉取历史消息。
func (s *ImServer) Pull(ctx context.Context, in *impb.PullReq) (*impb.PullResp, error) {
	return s.logic.Pull(ctx, in)
}
