// Package config 在 user api 内复用全局配置类型（见 internal/config）。
package config

import shared "gogoim/internal/config"

// Config 是共享配置类型别名。
type Config = shared.Config
