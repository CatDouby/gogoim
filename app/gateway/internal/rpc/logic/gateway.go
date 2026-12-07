// 本文件实现 gateway 的 RPC 服务：批量推送与踢下线。
package gatewaylogic

import (
	"context"

	"gogoim/app/gateway/internal/rpc/svc"
	"gogoim/app/gateway/internal/ws"
	gatewaypb "gogoim/app/gateway/rpc/pb"
	"gogoim/internal/config"
	"gogoim/internal/errs"
)

// Service 是 gateway RPC 业务逻辑。
type Service struct {
	cfg      *config.Config
	registry *ws.Registry
}

// New 创建 gateway RPC 业务逻辑。
func New(svcCtx *svc.ServiceContext) *Service {
	return &Service{cfg: svcCtx.Deps.Config, registry: svcCtx.Registry}
}

// Push 把已序列化的 Envelope 批量写入本地连接。
//
// 说明：payload 由 im 服务序列化，gateway 只做透传，避免与 im 的 proto 耦合。
func (s *Service) Push(ctx context.Context, in *gatewaypb.PushReq) (*gatewaypb.PushResp, error) {
	if len(in.GetPayload()) == 0 {
		return nil, errs.ToGRPC(errs.New(errs.ErrInvalidParam, "payload 不能为空"))
	}
	resp := &gatewaypb.PushResp{}
	for _, target := range in.GetTargets() {
		if target.GetConnId() == in.GetExcludeConnId() {
			continue
		}
		conn, ok := s.registry.Get(target.GetConnId())
		if !ok || (target.GetUid() != "" && conn.UID() != target.GetUid()) {
			resp.Failed = append(resp.Failed, &gatewaypb.FailedTarget{
				Uid: target.GetUid(), ConnId: target.GetConnId(), Reason: "连接不存在",
			})
			continue
		}
		if err := conn.EnqueueRaw(in.GetPayload()); err != nil {
			resp.Failed = append(resp.Failed, &gatewaypb.FailedTarget{
				Uid: target.GetUid(), ConnId: target.GetConnId(), Reason: err.Error(),
			})
			continue
		}
		resp.Delivered++
	}
	return resp, nil
}

// Kick 踢掉指定连接（connIds 为空表示该用户全部连接）。
func (s *Service) Kick(ctx context.Context, in *gatewaypb.KickReq) (*gatewaypb.KickResp, error) {
	if in.GetUid() == "" {
		return nil, errs.ToGRPC(errs.New(errs.ErrInvalidParam, "uid 不能为空"))
	}
	code := errs.Code(in.GetCode())
	if code == 0 {
		code = errs.ErrKicked
	}
	reason := in.GetReason()
	if reason == "" {
		reason = errs.Message(code)
	}
	count := s.registry.Kick(in.GetUid(), in.GetConnIds(), code, reason)
	return &gatewaypb.KickResp{Count: count}, nil
}
