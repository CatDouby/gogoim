// Package handler 注册 user API 的全部路由。
package handler

import (
	"net/http"

	"github.com/zeromicro/go-zero/rest"

	"gogoim/app/user/internal/api/logic"
	"gogoim/app/user/internal/api/svc"
)

// Register 把 user API 路由挂载到 go-zero rest server。
//
// 路由顺序说明：/v1/users/self 必须先于 /v1/users/:uid 注册，避免被参数路由匹配。
func Register(server *rest.Server, svcCtx *svc.ServiceContext) {
	s := logic.New(svcCtx)
	routes := []rest.Route{
		{Method: http.MethodGet, Path: "/healthz", Handler: s.Health},
		{Method: http.MethodGet, Path: "/demo", Handler: s.Demo},

		{Method: http.MethodPost, Path: "/v1/login", Handler: s.Login},
		{Method: http.MethodPost, Path: "/v1/refresh", Handler: s.Refresh},

		{Method: http.MethodPost, Path: "/v1/users", Handler: s.CreateUser},
		{Method: http.MethodDelete, Path: "/v1/users/:uid", Handler: s.DeleteUser},
		{Method: http.MethodGet, Path: "/v1/users/self", Handler: s.GetSelf},
		{Method: http.MethodGet, Path: "/v1/users/:uid", Handler: s.GetUser},
		{Method: http.MethodGet, Path: "/v1/users", Handler: s.ListUsers},
		{Method: http.MethodPost, Path: "/v1/users/:uid/kick", Handler: s.KickUser},
		{Method: http.MethodPost, Path: "/v1/users/:uid/disable", Handler: s.DisableUser},
		{Method: http.MethodPost, Path: "/v1/users/:uid/enable", Handler: s.EnableUser},

		{Method: http.MethodGet, Path: "/v1/friends", Handler: s.ListFriends},
		{Method: http.MethodPost, Path: "/v1/friends/:uid", Handler: s.AddFriend},
		{Method: http.MethodDelete, Path: "/v1/friends/:uid", Handler: s.RemoveFriend},

		{Method: http.MethodPost, Path: "/v1/groups", Handler: s.CreateGroup},
		{Method: http.MethodGet, Path: "/v1/groups", Handler: s.ListGroups},
		{Method: http.MethodGet, Path: "/v1/groups/:gid", Handler: s.GetGroup},
		{Method: http.MethodPost, Path: "/v1/groups/:gid/join", Handler: s.JoinGroup},
		{Method: http.MethodPost, Path: "/v1/groups/:gid/quit", Handler: s.QuitGroup},
		{Method: http.MethodGet, Path: "/v1/groups/:gid/members", Handler: s.ListGroupMembers},
	}
	server.AddRoutes(routes)
}
