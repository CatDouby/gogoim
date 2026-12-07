// Package conv 定义会话 ID（conv_id）的编码规则。
//
// 私聊会话：p:<uid1>:<uid2>（UID 字典序排序，保证双方计算一致）；
// 群聊会话：g:<gid>。
// UID/GID 中不含冒号，因此可以用冒号安全切分。
package conv

import "strings"

const (
	privatePrefix = "p:"
	groupPrefix   = "g:"
)

// Private 返回私聊会话 ID。
func Private(a, b string) string {
	if a > b {
		a, b = b, a
	}
	return privatePrefix + a + ":" + b
}

// Group 返回群聊会话 ID。
func Group(gid string) string {
	return groupPrefix + gid
}

// IsGroup 判断会话是否为群聊。
func IsGroup(convID string) bool {
	return strings.HasPrefix(convID, groupPrefix)
}

// GroupID 从群会话 ID 中取出 gid。
func GroupID(convID string) (string, bool) {
	if !IsGroup(convID) {
		return "", false
	}
	return strings.TrimPrefix(convID, groupPrefix), true
}

// Peers 从私聊会话 ID 中取出双方 UID。
func Peers(convID string) (a, b string, ok bool) {
	if !strings.HasPrefix(convID, privatePrefix) {
		return "", "", false
	}
	rest := strings.TrimPrefix(convID, privatePrefix)
	parts := strings.SplitN(rest, ":", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", false
	}
	return parts[0], parts[1], true
}
