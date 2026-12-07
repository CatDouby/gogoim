// Package svc 维护 im api 服务的运行时依赖。
package svc

import (
	"gogoim/app/im/internal/engine"
	"gogoim/internal/deps"
	"gogoim/internal/media"
)

// ServiceContext 是 im api 的服务上下文。
type ServiceContext struct {
	// Deps 是进程级公共依赖（含 JWT 管理器）。
	Deps *deps.Deps
	// Engine 是消息引擎（与 rpc/worker 共享同一实例）。
	Engine *engine.Engine
	// Media 是媒体服务（上传代理、签名 URL）。
	Media *media.Service
}

// NewServiceContext 创建服务上下文。
func NewServiceContext(d *deps.Deps, eng *engine.Engine, mediaSvc *media.Service) *ServiceContext {
	return &ServiceContext{Deps: d, Engine: eng, Media: mediaSvc}
}
