// Package logic 实现 gateway 的控制面 API：健康检查与在线状态查询。
package logic

import (
	"crypto/subtle"
	"net/http"
	"time"

	"github.com/zeromicro/go-zero/rest/httpx"

	"gogoim/app/gateway/internal/api/svc"
	"gogoim/app/gateway/internal/api/types"
	"gogoim/app/gateway/internal/ws"
	"gogoim/internal/config"
	"gogoim/internal/errs"
	"gogoim/internal/route"
)

// Service 是 gateway API 业务门面。
type Service struct {
	cfg      *config.Config
	registry *ws.Registry
	routes   *route.Store
	start    time.Time
}

// New 创建 API 服务实例。
func New(svcCtx *svc.ServiceContext) *Service {
	return &Service{
		cfg:      svcCtx.Deps.Config,
		registry: svcCtx.Registry,
		routes:   svcCtx.Deps.Routes,
		start:    time.Now(),
	}
}

// requireAdmin 校验管理密钥。
func (s *Service) requireAdmin(w http.ResponseWriter, r *http.Request) bool {
	got := r.Header.Get("X-Admin-Key")
	if got == "" || subtle.ConstantTimeCompare([]byte(got), []byte(s.cfg.AdminKey)) != 1 {
		httpx.ErrorCtx(r.Context(), w, errs.New(errs.ErrForbidden, "管理密钥无效"))
		return false
	}
	return true
}

// Health 返回健康检查结果。
func (s *Service) Health(w http.ResponseWriter, r *http.Request) {
	httpx.OkJsonCtx(r.Context(), w, types.HealthResp{
		Status:  "ok",
		Service: "gateway-api",
		Uptime:  int64(time.Since(s.start).Seconds()),
	})
}

// Presence 返回用户的在线状态与本网关连接数（管理接口）。
func (s *Service) Presence(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	var req types.PresenceReq
	if err := httpx.Parse(r, &req); err != nil {
		httpx.ErrorCtx(r.Context(), w, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	if req.Uid == "" {
		httpx.ErrorCtx(r.Context(), w, errs.New(errs.ErrInvalidParam, "uid 不能为空"))
		return
	}
	onlineMap, err := s.routes.Online(r.Context(), []string{req.Uid})
	if err != nil {
		httpx.ErrorCtx(r.Context(), w, errs.New(errs.ErrInternal, "查询在线状态失败"))
		return
	}
	httpx.OkJsonCtx(r.Context(), w, types.PresenceResp{
		Uid:    req.Uid,
		Online: onlineMap[req.Uid],
		Conns:  int32(s.registry.CountOfUser(req.Uid)),
	})
}
