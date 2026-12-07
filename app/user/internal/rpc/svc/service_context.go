// Package svc 维护 user rpc 服务的运行时依赖。
package svc

import "gogoim/internal/deps"

// ServiceContext 是 user rpc 的服务上下文。
type ServiceContext struct {
	// Deps 是进程级公共依赖（存储、Redis、JWT、路由表、网关客户端）。
	Deps *deps.Deps
}

// NewServiceContext 创建服务上下文。
func NewServiceContext(d *deps.Deps) *ServiceContext {
	return &ServiceContext{Deps: d}
}
