// Package handler 注册 im API 路由。
package handler

import (
	"net/http"

	"github.com/zeromicro/go-zero/rest"

	"gogoim/app/im/internal/api/logic"
	"gogoim/app/im/internal/api/svc"
)

// Register 把 im API 路由挂载到 go-zero rest server。
func Register(server *rest.Server, svcCtx *svc.ServiceContext) {
	s := logic.New(svcCtx)
	server.AddRoutes([]rest.Route{
		{Method: http.MethodGet, Path: "/healthz", Handler: s.Health},
		{Method: http.MethodPost, Path: "/v1/messages/push", Handler: s.Push},
		{Method: http.MethodGet, Path: "/v1/messages/history", Handler: s.History},
		{Method: http.MethodPost, Path: "/v1/media/upload", Handler: s.UploadMedia},
		{Method: http.MethodGet, Path: "/v1/media/url", Handler: s.MediaURL},
	})
}
