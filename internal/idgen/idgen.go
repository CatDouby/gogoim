// Package idgen 生成全局唯一的业务 ID。
//
// 规则（需求约定）：用户 UID 以 u_ 开头，群组 GID 以 g_ 开头；连接 ID 需编码端类型，
// 形如 web:uuid，便于"同类型端点只允许一个登录"的判断。
package idgen

import (
	"strings"

	"github.com/google/uuid"
)

// hex32 返回去掉连字符的 UUID（32 位十六进制）。
func hex32() string {
	return strings.ReplaceAll(uuid.NewString(), "-", "")
}

// UserID 生成用户 UID，形如 u_<32hex>。
func UserID() string {
	return "u_" + hex32()
}

// GroupID 生成群组 GID，形如 g_<32hex>。
func GroupID() string {
	return "g_" + hex32()
}

// MessageID 生成消息 ID（UUID 字符串）。
func MessageID() string {
	return uuid.NewString()
}

// ConnID 生成连接 ID，形如 <device>:<uuid>；device 为空时使用 web。
func ConnID(device string) string {
	if device == "" {
		device = "web"
	}
	return device + ":" + uuid.NewString()
}

// DeviceOf 从连接 ID 中解析端类型，解析失败返回空串。
func DeviceOf(connID string) string {
	idx := strings.Index(connID, ":")
	if idx <= 0 {
		return ""
	}
	return connID[:idx]
}
