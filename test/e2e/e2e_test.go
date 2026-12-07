// 端到端测试：在单个进程内启动 user/im/gateway 三套真实服务（miniredis + 内存存储），
// 覆盖两用户私聊、重复消息幂等、群聊、系统推送、踢下线、在线状态与优雅关闭。
package e2e

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"gogoim/internal/errs"
	"gogoim/internal/protocol"
)

// mediaPayload 是测试中使用的媒体 JSON 结构。
type mediaPayload struct {
	Key  string `json:"key"`
	URL  string `json:"url"`
	Name string `json:"name"`
	Size int64  `json:"size"`
	Mime string `json:"mime"`
}

// testUser 是创建/登录后的用户信息。
type testUser struct {
	UID          string
	Token        string
	RefreshToken string
}

// createUser 通过管理 API 创建用户，返回 UID。
func createUser(t *testing.T, stack *Stack, name, pass string) string {
	t.Helper()
	resp := DoJSON(t, http.MethodPost, stack.UserAPI+"/v1/users", stack.Config.AdminKey, "", map[string]string{
		"name": name, "pass": pass,
	})
	if resp.Status != http.StatusOK {
		t.Fatalf("创建用户 %s 失败: http=%d body=%s", name, resp.Status, resp.Body)
	}
	var out struct {
		Uid string `json:"uid"`
	}
	resp.JSON(t, &out)
	if out.Uid == "" {
		t.Fatalf("创建用户 %s 未返回 uid", name)
	}
	return out.Uid
}

// login 登录并返回 token。
func login(t *testing.T, stack *Stack, name, pass, device string) testUser {
	t.Helper()
	resp := DoJSON(t, http.MethodPost, stack.UserAPI+"/v1/login", "", "", map[string]string{
		"name": name, "pass": pass, "device": device,
	})
	if resp.Status != http.StatusOK {
		t.Fatalf("登录 %s 失败: http=%d body=%s", name, resp.Status, resp.Body)
	}
	var out struct {
		Uid          string `json:"uid"`
		Token        string `json:"token"`
		RefreshToken string `json:"refreshToken"`
	}
	resp.JSON(t, &out)
	if out.Token == "" || out.RefreshToken == "" {
		t.Fatalf("登录 %s 未返回 token", name)
	}
	return testUser{UID: out.Uid, Token: out.Token, RefreshToken: out.RefreshToken}
}

// createGroup 创建群组并返回 GID。
func createGroup(t *testing.T, stack *Stack, token, name string, members []string) string {
	t.Helper()
	resp := DoJSON(t, http.MethodPost, stack.UserAPI+"/v1/groups", "", token, map[string]any{
		"name": name, "members": members,
	})
	if resp.Status != http.StatusOK {
		t.Fatalf("创建群组失败: http=%d body=%s", resp.Status, resp.Body)
	}
	var out struct {
		Gid string `json:"gid"`
	}
	resp.JSON(t, &out)
	if out.Gid == "" {
		t.Fatal("创建群组未返回 gid")
	}
	return out.Gid
}

// history 拉取历史消息。
func history(t *testing.T, stack *Stack, token, query string) []map[string]any {
	t.Helper()
	resp := DoJSON(t, http.MethodGet, stack.ImAPI+"/v1/messages/history?"+query, "", token, nil)
	if resp.Status != http.StatusOK {
		t.Fatalf("拉取历史失败: http=%d body=%s", resp.Status, resp.Body)
	}
	var out struct {
		Msgs []map[string]any `json:"msgs"`
	}
	resp.JSON(t, &out)
	return out.Msgs
}

// TestEndToEnd 覆盖 IM 核心链路。
func TestEndToEnd(t *testing.T) {
	stack := StartStack(t)
	defer stack.Stop()
	adminKey := stack.Config.AdminKey

	aliceUID := createUser(t, stack, "alice", "123456")
	bobUID := createUser(t, stack, "bob", "123456")
	if aliceUID == bobUID {
		t.Fatal("用户 UID 不应该相同")
	}

	// 重名创建应返回业务错误码 1006（HTTP 409）。
	dup := DoJSON(t, http.MethodPost, stack.UserAPI+"/v1/users", adminKey, "", map[string]string{
		"name": "alice", "pass": "123456",
	})
	if dup.Status != http.StatusConflict {
		t.Fatalf("重名创建应返回 409，实际 http=%d body=%s", dup.Status, dup.Body)
	}

	alice := login(t, stack, "alice", "123456", "web")
	bob := login(t, stack, "bob", "123456", "app")

	// 错误密码应返回 401。
	bad := DoJSON(t, http.MethodPost, stack.UserAPI+"/v1/login", "", "", map[string]string{
		"name": "alice", "pass": "wrong-password",
	})
	if bad.Status != http.StatusUnauthorized {
		t.Fatalf("错误密码应返回 401，实际 %d", bad.Status)
	}

	// 非法 token 不能完成 WebSocket 握手。
	badDialer := websocket.Dialer{HandshakeTimeout: 3 * time.Second, Subprotocols: []string{"im.v1", "invalid.token.value"}}
	if conn, _, err := badDialer.Dial(stack.GatewayWS, nil); err == nil {
		_ = conn.Close()
		t.Fatal("非法 token 握手应失败")
	}

	// 建立好友关系，便于验证 presence 广播。
	addFriend := DoJSON(t, http.MethodPost, stack.UserAPI+"/v1/friends/"+bob.UID, "", alice.Token, nil)
	if addFriend.Status != http.StatusOK {
		t.Fatalf("添加好友失败: http=%d body=%s", addFriend.Status, addFriend.Body)
	}

	wsAlice := DialWS(t, stack.GatewayWS, alice.Token)
	defer wsAlice.Close()
	waitOnline(t, stack, alice.UID)
	wsBob := DialWS(t, stack.GatewayWS, bob.Token)
	defer wsBob.Close()
	waitOnline(t, stack, bob.UID)

	// Bob 上线后，Alice 应收到 presence 通知。
	wsAlice.Expect("bob 上线通知", 5*time.Second, isPresence(bob.UID, "1"))

	// 1) 私聊：receipt ACK + 业务 ACK + 对端收到消息。
	reqID := "e2e-private-1"
	wsAlice.Send(&protocol.Envelope{
		Type: protocol.TypeMsg, To: bob.UID, MsgType: protocol.MsgTypeText, Data: "hello bob", RefID: reqID,
	})
	wsAlice.Expect("receipt ACK", 3*time.Second, isAck(reqID, protocol.AckMsgReceived))
	ack := wsAlice.Expect("业务 ACK", 3*time.Second, isAck(reqID, protocol.AckMsgOK))
	msgID := ack.Data
	if msgID == "" {
		t.Fatal("业务 ACK 应携带 msgId")
	}
	received := wsBob.Expect("bob 收到私聊消息", 3*time.Second, isMsgTo(bob.UID))
	if received.From != alice.UID || received.Data != "hello bob" || received.ID != msgID {
		t.Fatalf("bob 收到的消息不符: %+v", received)
	}

	// 2) 幂等：相同 (from, reqid) 重发应返回同一 msgId 且不重复投递。
	wsAlice.Send(&protocol.Envelope{
		Type: protocol.TypeMsg, To: bob.UID, MsgType: protocol.MsgTypeText, Data: "hello bob", RefID: reqID,
	})
	wsAlice.Expect("重复 receipt ACK", 3*time.Second, isAck(reqID, protocol.AckMsgReceived))
	dupAck := wsAlice.Expect("重复业务 ACK", 3*time.Second, isAck(reqID, protocol.AckMsgOK))
	if dupAck.Data != msgID {
		t.Fatalf("重复请求应返回原 msgId: 期望 %s 实际 %s", msgID, dupAck.Data)
	}
	wsBob.ExpectNo("重复投递的消息", 500*time.Millisecond, isMsgTo(bob.UID))

	// 3) 历史拉取：bob 视角 peer=alice 应只有 1 条。
	msgs := history(t, stack, bob.Token, "peer="+alice.UID)
	if len(msgs) != 1 {
		t.Fatalf("历史消息应为 1 条（幂等去重），实际 %d 条", len(msgs))
	}
	if got, _ := msgs[0]["msgId"].(string); got != msgID {
		t.Fatalf("历史消息 msgId 不符: %s", got)
	}

	// 4) 群聊：创建群（成员含 bob），alice 发消息，bob 收到，发送方本连接不回显。
	gid := createGroup(t, stack, alice.Token, "e2e-group", []string{bob.UID})
	groupReqID := "e2e-group-1"
	wsAlice.Send(&protocol.Envelope{
		Type: protocol.TypeMsg, To: gid, MsgType: protocol.MsgTypeText, Data: "hello group", RefID: groupReqID,
	})
	wsAlice.Expect("群消息 receipt ACK", 3*time.Second, isAck(groupReqID, protocol.AckMsgReceived))
	groupAck := wsAlice.Expect("群消息业务 ACK", 3*time.Second, isAck(groupReqID, protocol.AckMsgOK))
	groupMsg := wsBob.Expect("bob 收到群消息", 3*time.Second, isMsgTo(gid))
	if groupMsg.From != alice.UID || groupMsg.Data != "hello group" || groupMsg.ID != groupAck.Data {
		t.Fatalf("群消息不符: %+v", groupMsg)
	}
	wsAlice.ExpectNo("发送方本连接回显", 300*time.Millisecond, isMsgTo(gid))
	groupHistory := history(t, stack, bob.Token, "group="+gid)
	if len(groupHistory) != 1 {
		t.Fatalf("群历史应为 1 条，实际 %d", len(groupHistory))
	}

	// 5) 图片消息：上传到 OSS → 发送 msgType=2 → 对端/历史都拿到带 URL 的媒体 JSON。
	pngHeader := []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d}
	uploadResp := DoMultipart(t, stack.ImAPI+"/v1/media/upload", "", alice.Token, "file", "pic.png", pngHeader)
	if uploadResp.Status != http.StatusOK {
		t.Fatalf("上传图片失败: http=%d body=%s", uploadResp.Status, uploadResp.Body)
	}
	var upload struct {
		Key     string `json:"key"`
		URL     string `json:"url"`
		Name    string `json:"name"`
		Mime    string `json:"mime"`
		Size    int64  `json:"size"`
		MsgType int32  `json:"msgType"`
	}
	uploadResp.JSON(t, &upload)
	if upload.Key == "" || !strings.HasPrefix(upload.Key, "im/") || upload.MsgType != int32(protocol.MsgTypeImage) {
		t.Fatalf("上传结果不符: %+v", upload)
	}
	mediaReqID := "e2e-media-1"
	mediaJSON := fmt.Sprintf(`{"key":%q,"name":%q,"size":%d,"mime":%q}`, upload.Key, upload.Name, upload.Size, upload.Mime)
	wsAlice.Send(&protocol.Envelope{
		Type: protocol.TypeMsg, To: bob.UID, MsgType: protocol.MsgTypeImage, Data: mediaJSON, RefID: mediaReqID,
	})
	wsAlice.Expect("图片 receipt ACK", 3*time.Second, isAck(mediaReqID, protocol.AckMsgReceived))
	wsAlice.Expect("图片业务 ACK", 3*time.Second, isAck(mediaReqID, protocol.AckMsgOK))
	imageMsg := wsBob.Expect("bob 收到图片消息", 3*time.Second, isMsgTo(bob.UID))
	if imageMsg.MsgType != protocol.MsgTypeImage {
		t.Fatalf("图片消息类型不符: %+v", imageMsg)
	}
	var receivedMedia mediaPayload
	if err := json.Unmarshal([]byte(imageMsg.Data), &receivedMedia); err != nil {
		t.Fatalf("图片消息 data 不是媒体 JSON: %v (%s)", err, imageMsg.Data)
	}
	if receivedMedia.Key != upload.Key || receivedMedia.URL == "" || !strings.Contains(receivedMedia.URL, upload.Key) {
		t.Fatalf("图片消息媒体信息不符: %+v", receivedMedia)
	}
	// 历史拉取同样应包含签名 URL。
	mediaHistory := history(t, stack, bob.Token, "peer="+alice.UID)
	var foundImage bool
	for _, item := range mediaHistory {
		if msgType, _ := item["msgType"].(float64); int(msgType) != protocol.MsgTypeImage {
			continue
		}
		data, _ := item["data"].(string)
		var stored mediaPayload
		if err := json.Unmarshal([]byte(data), &stored); err != nil {
			t.Fatalf("历史图片 data 解析失败: %v", err)
		}
		if stored.Key != upload.Key || stored.URL == "" {
			t.Fatalf("历史图片媒体信息不符: %+v", stored)
		}
		foundImage = true
	}
	if !foundImage {
		t.Fatal("历史消息中应包含图片消息")
	}
	// 未认证上传应被拒绝。
	if anon := DoMultipart(t, stack.ImAPI+"/v1/media/upload", "", "", "file", "x.png", pngHeader); anon.Status != http.StatusUnauthorized {
		t.Fatalf("未认证上传应返回 401，实际 %d", anon.Status)
	}
	// 非法媒体消息应返回 ErrMediaInvalid。
	badMediaReqID := "e2e-media-bad"
	wsAlice.Send(&protocol.Envelope{
		Type: protocol.TypeMsg, To: bob.UID, MsgType: protocol.MsgTypeImage, Data: "not-media", RefID: badMediaReqID,
	})
	wsAlice.Expect("非法媒体 error 帧", 3*time.Second, isErrorWithCode(int(errs.ErrMediaInvalid)))

	// 6) 管理推送（system -> bob）。
	push := DoJSON(t, http.MethodPost, stack.ImAPI+"/v1/messages/push", adminKey, "", map[string]any{
		"from": "system", "to": bob.UID, "data": "system notice",
	})
	if push.Status != http.StatusOK {
		t.Fatalf("管理推送失败: http=%d body=%s", push.Status, push.Body)
	}
	sysMsg := wsBob.Expect("bob 收到系统消息", 3*time.Second, isMsgTo(bob.UID))
	if sysMsg.From != "system" || sysMsg.Data != "system notice" {
		t.Fatalf("系统消息不符: %+v", sysMsg)
	}

	// 7) 踢下线：bob 收到 error(1101) 且连接关闭，alice 收到离线通知。
	kick := DoJSON(t, http.MethodPost, stack.UserAPI+"/v1/users/"+bob.UID+"/kick", adminKey, "", nil)
	if kick.Status != http.StatusOK {
		t.Fatalf("踢下线失败: http=%d body=%s", kick.Status, kick.Body)
	}
	wsBob.Expect("被踢下线的 error 帧", 3*time.Second, isErrorWithCode(int(errs.ErrKicked)))
	if !wsBob.WaitClosed(3 * time.Second) {
		t.Fatal("被踢下线后连接应关闭")
	}
	wsAlice.Expect("bob 离线通知", 5*time.Second, isPresence(bob.UID, "0"))

	// 8) 被踢后旧 token 不能再次建连：握手可能成功（JWT 本身未过期），
	// 但服务端在 AuthCheck 后会立即回 error(1002) 并关闭连接。
	tokenDialer := websocket.Dialer{HandshakeTimeout: 3 * time.Second, Subprotocols: []string{"im.v1", bob.Token}}
	reconn, _, dialErr := tokenDialer.Dial(stack.GatewayWS, nil)
	if dialErr == nil {
		reconnect := WrapWS(t, reconn)
		reconnect.Expect("被踢 token 重连的 error 帧", 3*time.Second, isErrorWithCode(int(errs.ErrUnauthorized)))
		if !reconnect.WaitClosed(3 * time.Second) {
			t.Fatal("被踢 token 重连后服务端应关闭连接")
		}
	}

	// 9) 优雅关闭：停止全部服务后端口不再可用。
	stack.Stop()
	afterDialer := websocket.Dialer{HandshakeTimeout: time.Second, Subprotocols: []string{"im.v1", alice.Token}}
	if conn, _, err := afterDialer.Dial(stack.GatewayWS, nil); err == nil {
		_ = conn.Close()
		t.Fatal("服务停止后不应还能建立连接")
	}
}
