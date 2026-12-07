// Package config 在本服务内复用全局配置类型。
//
// goctl 生成的 internal/config 只包含本服务的 rest.RestConf；为了三个服务共享
// 同一份 imconfig.yml，这里用类型别名指向 internal/config。服务监听端口由
// boot 层依据配置构造 rest.RestConf，不依赖 goctl 的默认结构。
package config

import shared "gogoim/internal/config"

// Config 是共享配置类型别名。
type Config = shared.Config
