// Package idgen 的单元测试：ID 前缀与格式。
package idgen

import "testing"

// TestUserID 校验用户 UID 前缀与长度。
func TestUserID(t *testing.T) {
	uid := UserID()
	if len(uid) != 34 || uid[:2] != "u_" {
		t.Fatalf("用户 UID 格式不符: %s", uid)
	}
	if uid == UserID() {
		t.Fatal("UID 应唯一")
	}
}

// TestGroupID 校验群组 GID 前缀。
func TestGroupID(t *testing.T) {
	gid := GroupID()
	if len(gid) != 34 || gid[:2] != "g_" {
		t.Fatalf("群组 GID 格式不符: %s", gid)
	}
}

// TestConnID 校验连接 ID 与端类型解析。
func TestConnID(t *testing.T) {
	id := ConnID("app")
	if DeviceOf(id) != "app" {
		t.Fatalf("端类型解析失败: %s", id)
	}
	if DeviceOf(ConnID("")) != "web" {
		t.Fatal("空端类型应默认 web")
	}
	if DeviceOf("nodash") != "" {
		t.Fatal("非法连接 ID 应返回空端类型")
	}
}

// TestMessageID 校验消息 ID 非空且唯一。
func TestMessageID(t *testing.T) {
	a, b := MessageID(), MessageID()
	if a == "" || a == b {
		t.Fatalf("消息 ID 应唯一: %s %s", a, b)
	}
}
