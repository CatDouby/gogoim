// Package svc 维护 gateway rpc 服务的运行时依赖。
package svc

import (
	"gogoim/app/gateway/internal/ws"
	"gogoim/internal/deps"
)

// ServiceContext 是 gateway rpc 的服务上下文。
type ServiceContext struct {
	// Deps 是进程级公共依赖。
	Deps *deps.Deps
	// Registry 是 WebSocket 连接注册表（与 ws 服务器共享同一实例）。
	Registry *ws.Registry
}

// NewServiceContext 创建服务上下文。
func NewServiceContext(d *deps.Deps, registry *ws.Registry) *ServiceContext {
	return &ServiceContext{Deps: d, Registry: registry}
}
