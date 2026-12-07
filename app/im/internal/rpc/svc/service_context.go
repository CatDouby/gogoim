// Package svc 维护 im rpc 服务的运行时依赖。
package svc

import (
	"gogoim/app/im/internal/engine"
	"gogoim/internal/deps"
)

// ServiceContext 是 im rpc 的服务上下文。
type ServiceContext struct {
	// Deps 是进程级公共依赖。
	Deps *deps.Deps
	// Engine 是消息引擎（rpc 与 worker 共享同一实例）。
	Engine *engine.Engine
}

// NewServiceContext 创建服务上下文。
func NewServiceContext(d *deps.Deps, eng *engine.Engine) *ServiceContext {
	return &ServiceContext{Deps: d, Engine: eng}
}
