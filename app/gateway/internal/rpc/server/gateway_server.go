// Package server 把 gRPC 请求转交给 gateway 业务逻辑。
package server

import (
	"context"

	gatewaylogic "gogoim/app/gateway/internal/rpc/logic"
	"gogoim/app/gateway/internal/rpc/svc"
	gatewaypb "gogoim/app/gateway/rpc/pb"
)

// GatewayServer 实现 pb.GatewayServer。
type GatewayServer struct {
	gatewaypb.UnimplementedGatewayServer
	svcCtx *svc.ServiceContext
	logic  *gatewaylogic.Service
}

// NewGatewayServer 创建 GatewayServer。
func NewGatewayServer(svcCtx *svc.ServiceContext) *GatewayServer {
	return &GatewayServer{svcCtx: svcCtx, logic: gatewaylogic.New(svcCtx)}
}

// Push 批量推送。
func (s *GatewayServer) Push(ctx context.Context, in *gatewaypb.PushReq) (*gatewaypb.PushResp, error) {
	return s.logic.Push(ctx, in)
}

// Kick 踢下线。
func (s *GatewayServer) Kick(ctx context.Context, in *gatewaypb.KickReq) (*gatewaypb.KickResp, error) {
	return s.logic.Kick(ctx, in)
}
