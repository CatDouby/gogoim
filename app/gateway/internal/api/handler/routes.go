// Package handler 注册 gateway 控制面 API 路由。
package handler

import (
	"net/http"

	"github.com/zeromicro/go-zero/rest"

	"gogoim/app/gateway/internal/api/logic"
	"gogoim/app/gateway/internal/api/svc"
)

// Register 把 gateway API 路由挂载到 go-zero rest server。
func Register(server *rest.Server, svcCtx *svc.ServiceContext) {
	s := logic.New(svcCtx)
	server.AddRoutes([]rest.Route{
		{Method: http.MethodGet, Path: "/healthz", Handler: s.Health},
		{Method: http.MethodGet, Path: "/v1/presence", Handler: s.Presence},
	})
}
