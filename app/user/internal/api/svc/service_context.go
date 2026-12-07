// Package svc 维护 user api 服务的运行时依赖。
package svc

import (
	userclient "gogoim/app/user/rpc/user"
	"gogoim/internal/deps"
)

// ServiceContext 是 user api 的服务上下文。
type ServiceContext struct {
	// Deps 是进程级公共依赖（配置、JWT 等）。
	Deps *deps.Deps
	// UserRpc 是 user rpc 客户端（api 层通过 rpc 访问业务逻辑，保持 go-zero 分层）。
	UserRpc userclient.User
}

// NewServiceContext 创建服务上下文。
func NewServiceContext(d *deps.Deps, userRpc userclient.User) *ServiceContext {
	return &ServiceContext{Deps: d, UserRpc: userRpc}
}
