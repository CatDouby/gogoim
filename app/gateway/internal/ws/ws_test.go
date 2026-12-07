// gateway ws 包的单元测试：握手 token 解析与连接注册表基础行为。
package ws

import (
	"net/http"
	"testing"
)

// TestTokenFromHandshake 校验 Sec-WebSocket-Protocol 中 JWT 的提取规则。
func TestTokenFromHandshake(t *testing.T) {
	cases := []struct {
		name   string
		header string
		token  string
		ok     bool
	}{
		{"标准形式", "im.v1, aaa.bbb.ccc", "aaa.bbb.ccc", true},
		{"仅 JWT", "aaa.bbb.ccc", "aaa.bbb.ccc", true},
		{"仅协议名", "im.v1", "", false},
		{"空", "", "", false},
		{"无 JWT 的其它协议", "foo, bar", "", false},
		{"带空格", " im.v1 ,  aaa.bbb.ccc ", "aaa.bbb.ccc", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, err := http.NewRequest(http.MethodGet, "/ws", nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.header != "" {
				r.Header.Set("Sec-WebSocket-Protocol", tc.header)
			}
			token, ok := tokenFromHandshake(r)
			if token != tc.token || ok != tc.ok {
				t.Fatalf("期望 (%q,%v)，实际 (%q,%v)", tc.token, tc.ok, token, ok)
			}
		})
	}
}

// TestRegistryBasics 校验注册表的增删查与计数。
func TestRegistryBasics(t *testing.T) {
	r := NewRegistry()
	c1 := &Conn{id: "web:1", uid: "u_1", device: "web"}
	c2 := &Conn{id: "app:1", uid: "u_1", device: "app"}
	r.Add(c1)
	r.Add(c2)
	if got := r.CountOfUser("u_1"); got != 2 {
		t.Fatalf("连接数应为 2: %d", got)
	}
	if conn, ok := r.Get("web:1"); !ok || conn != c1 {
		t.Fatal("按 connId 查询失败")
	}
	r.Remove(c1)
	if got := r.CountOfUser("u_1"); got != 1 {
		t.Fatalf("移除后连接数应为 1: %d", got)
	}
	if len(r.All()) != 1 || len(r.OfUser("u_1")) != 1 {
		t.Fatal("快照数量不符")
	}
	r.Remove(c2)
	if got := r.CountOfUser("u_1"); got != 0 {
		t.Fatalf("全部移除后连接数应为 0: %d", got)
	}
}
