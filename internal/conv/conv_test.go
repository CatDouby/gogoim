// Package conv 的单元测试：会话 ID 编解码与排序稳定性。
package conv

import "testing"

// TestPrivate 校验私聊会话与参数顺序无关。
func TestPrivate(t *testing.T) {
	got := Private("u_b", "u_a")
	if got != "p:u_a:u_b" {
		t.Fatalf("私聊会话不符: %s", got)
	}
	if Private("u_a", "u_b") != got {
		t.Fatal("私聊会话ID应与参数顺序无关")
	}
	a, b, ok := Peers(got)
	if !ok || a != "u_a" || b != "u_b" {
		t.Fatalf("解析私聊会话失败: %s %s %v", a, b, ok)
	}
}

// TestGroup 校验群会话与解析。
func TestGroup(t *testing.T) {
	if Group("g_1") != "g:g_1" || !IsGroup("g:g_1") || IsGroup("p:u_a:u_b") {
		t.Fatal("群会话判定不符")
	}
	if gid, ok := GroupID("g:g_1"); !ok || gid != "g_1" {
		t.Fatalf("解析群ID失败: %s %v", gid, ok)
	}
	if _, ok := GroupID("p:u_a:u_b"); ok {
		t.Fatal("私聊会话不应解析出群ID")
	}
}

// TestInvalid 校验非法输入。
func TestInvalid(t *testing.T) {
	for _, bad := range []string{"", "p:", "p:only", "x:u_a:u_b"} {
		if _, _, ok := Peers(bad); ok {
			t.Fatalf("%q 不应解析成功", bad)
		}
	}
}
