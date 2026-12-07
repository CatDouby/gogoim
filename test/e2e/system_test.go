// 真实进程冒烟测试：对已经通过 `app service start ...` 启动的 dev 服务做 WebSocket 全链路验证。
//
// 默认跳过；运行方式见 README 的"验收脚本"章节，或：
//
//	$env:GOGOIM_SYSTEM='1'; go test ./test/e2e -run TestSystemDemo -v
package e2e

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"gogoim/internal/config"
	"gogoim/internal/errs"
	"gogoim/internal/protocol"
)

// envOr 返回环境变量，未设置时使用默认值。
func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// TestSystemDemo 对真实运行中的服务进程执行两用户私聊、幂等、群聊与踢下线。
func TestSystemDemo(t *testing.T) {
	if os.Getenv("GOGOIM_SYSTEM") != "1" {
		t.Skip("未设置 GOGOIM_SYSTEM=1，跳过真实进程冒烟测试")
	}
	userAPI := envOr("GOGOIM_USER_API", "http://127.0.0.1:8081")
	imAPI := envOr("GOGOIM_IM_API", "http://127.0.0.1:8082")
	gatewayAPI := envOr("GOGOIM_GATEWAY_API", "http://127.0.0.1:8083")
	gatewayWS := envOr("GOGOIM_GATEWAY_WS", "ws://127.0.0.1:8080/ws")
	adminKey := envOr("GOGOIM_ADMIN_KEY", "dev-admin-key")

	stack := &Stack{
		Config:     &config.Config{AdminKey: adminKey},
		UserAPI:    userAPI,
		ImAPI:      imAPI,
		GatewayAPI: gatewayAPI,
		GatewayWS:  gatewayWS,
	}
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	nameA := "sys_a_" + suffix
	nameB := "sys_b_" + suffix
	uidA := createUser(t, stack, nameA, "123456")
	uidB := createUser(t, stack, nameB, "123456")
	t.Cleanup(func() {
		DoJSON(t, http.MethodDelete, userAPI+"/v1/users/"+uidA, adminKey, "", nil)
		DoJSON(t, http.MethodDelete, userAPI+"/v1/users/"+uidB, adminKey, "", nil)
	})

	alice := login(t, stack, nameA, "123456", "web")
	bob := login(t, stack, nameB, "123456", "app")
	if alice.UID != uidA || bob.UID != uidB {
		t.Fatalf("登录返回的 UID 与创建结果不一致")
	}
	if resp := DoJSON(t, http.MethodPost, userAPI+"/v1/friends/"+uidB, "", alice.Token, nil); resp.Status != http.StatusOK {
		t.Fatalf("添加好友失败: %s", resp.Body)
	}

	wsAlice := DialWS(t, gatewayWS, alice.Token)
	defer wsAlice.Close()
	waitOnline(t, stack, uidA)
	wsBob := DialWS(t, gatewayWS, bob.Token)
	defer wsBob.Close()
	waitOnline(t, stack, uidB)
	wsAlice.Expect("bob 上线通知", 5*time.Second, isPresence(uidB, "1"))

	reqID := "system-" + suffix
	wsAlice.Send(&protocol.Envelope{
		Type: protocol.TypeMsg, To: uidB, MsgType: protocol.MsgTypeText, Data: "system smoke", RefID: reqID,
	})
	wsAlice.Expect("receipt ACK", 5*time.Second, isAck(reqID, protocol.AckMsgReceived))
	ack := wsAlice.Expect("业务 ACK", 5*time.Second, isAck(reqID, protocol.AckMsgOK))
	received := wsBob.Expect("bob 收到消息", 5*time.Second, isMsgTo(uidB))
	if received.ID != ack.Data || received.From != uidA {
		t.Fatalf("消息帧不符: %+v", received)
	}
	// 幂等重发
	wsAlice.Send(&protocol.Envelope{
		Type: protocol.TypeMsg, To: uidB, MsgType: protocol.MsgTypeText, Data: "system smoke", RefID: reqID,
	})
	wsAlice.Expect("重复 receipt ACK", 5*time.Second, isAck(reqID, protocol.AckMsgReceived))
	dupAck := wsAlice.Expect("重复业务 ACK", 5*time.Second, isAck(reqID, protocol.AckMsgOK))
	if dupAck.Data != ack.Data {
		t.Fatalf("重复请求 msgId 不一致: %s != %s", dupAck.Data, ack.Data)
	}
	wsBob.ExpectNo("重复投递", 500*time.Millisecond, isMsgTo(uidB))

	// 媒体链路（图片）：上传到 OSS → 直接下载校验 → 发送媒体消息 → 对端/历史拿到带 URL 的 JSON。
	// 需要可用的 MinIO；由 GOGOIM_SYSTEM_MEDIA=1 开启（验收脚本检测到 MinIO 健康时自动设置）。
	if os.Getenv("GOGOIM_SYSTEM_MEDIA") == "1" {
		png := []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d}
		uploadResp := DoMultipart(t, imAPI+"/v1/media/upload", "", alice.Token, "file", "smoke.png", png)
		if uploadResp.Status != http.StatusOK {
			t.Fatalf("上传图片到 OSS 失败: http=%d body=%s", uploadResp.Status, uploadResp.Body)
		}
		var uploaded struct {
			Key     string `json:"key"`
			URL     string `json:"url"`
			Name    string `json:"name"`
			Mime    string `json:"mime"`
			Size    int64  `json:"size"`
			MsgType int32  `json:"msgType"`
		}
		uploadResp.JSON(t, &uploaded)
		if uploaded.Key == "" || uploaded.MsgType != int32(protocol.MsgTypeImage) || !strings.HasPrefix(uploaded.URL, "http") {
			t.Fatalf("上传结果不符: %+v", uploaded)
		}
		// 直接访问签名 URL，验证 MinIO 可读。
		client := &http.Client{Timeout: 5 * time.Second}
		getResp, err := client.Get(uploaded.URL)
		if err != nil {
			t.Fatalf("下载媒体失败: %v", err)
		}
		body, _ := io.ReadAll(io.LimitReader(getResp.Body, 1<<20))
		_ = getResp.Body.Close()
		if getResp.StatusCode != http.StatusOK || len(body) != len(png) {
			t.Fatalf("媒体下载不符: http=%d size=%d", getResp.StatusCode, len(body))
		}
		mediaReqID := "system-media-" + suffix
		mediaJSON := fmt.Sprintf(`{"key":%q,"name":%q,"size":%d,"mime":%q}`,
			uploaded.Key, uploaded.Name, uploaded.Size, uploaded.Mime)
		wsAlice.Send(&protocol.Envelope{
			Type: protocol.TypeMsg, To: uidB, MsgType: protocol.MsgTypeImage, Data: mediaJSON, RefID: mediaReqID,
		})
		wsAlice.Expect("图片 receipt ACK", 5*time.Second, isAck(mediaReqID, protocol.AckMsgReceived))
		wsAlice.Expect("图片业务 ACK", 5*time.Second, isAck(mediaReqID, protocol.AckMsgOK))
		imageMsg := wsBob.Expect("bob 收到图片消息", 5*time.Second, isMsgTo(uidB))
		if imageMsg.MsgType != protocol.MsgTypeImage {
			t.Fatalf("图片消息类型不符: %+v", imageMsg)
		}
		var received mediaPayload
		if err := json.Unmarshal([]byte(imageMsg.Data), &received); err != nil {
			t.Fatalf("图片消息 data 解析失败: %v (%s)", err, imageMsg.Data)
		}
		if received.Key != uploaded.Key || !strings.HasPrefix(received.URL, "http") {
			t.Fatalf("图片消息媒体信息不符: %+v", received)
		}
		// 历史拉取同样带签名 URL。
		var foundImage bool
		for _, item := range history(t, stack, bob.Token, "peer="+uidA) {
			if msgType, _ := item["msgType"].(float64); int(msgType) != protocol.MsgTypeImage {
				continue
			}
			data, _ := item["data"].(string)
			var stored mediaPayload
			if err := json.Unmarshal([]byte(data), &stored); err != nil || stored.URL == "" {
				t.Fatalf("历史图片媒体信息不符: %v (%s)", err, data)
			}
			foundImage = true
		}
		if !foundImage {
			t.Fatal("历史消息中应包含图片消息")
		}
	}

	// 群聊
	gid := createGroup(t, stack, alice.Token, "sys-group-"+suffix, []string{uidB})
	groupReq := "system-group-" + suffix
	wsAlice.Send(&protocol.Envelope{
		Type: protocol.TypeMsg, To: gid, MsgType: protocol.MsgTypeText, Data: "group smoke", RefID: groupReq,
	})
	wsAlice.Expect("群 receipt ACK", 5*time.Second, isAck(groupReq, protocol.AckMsgReceived))
	wsAlice.Expect("群业务 ACK", 5*time.Second, isAck(groupReq, protocol.AckMsgOK))
	groupMsg := wsBob.Expect("bob 收到群消息", 5*time.Second, isMsgTo(gid))
	if groupMsg.From != uidA {
		t.Fatalf("群消息发送人不符: %+v", groupMsg)
	}

	// 踢下线
	if resp := DoJSON(t, http.MethodPost, userAPI+"/v1/users/"+uidB+"/kick", adminKey, "", nil); resp.Status != http.StatusOK {
		t.Fatalf("踢下线失败: %s", resp.Body)
	}
	wsBob.Expect("被踢 error 帧", 5*time.Second, isErrorWithCode(int(errs.ErrKicked)))
	if !wsBob.WaitClosed(5 * time.Second) {
		t.Fatal("被踢后连接应关闭")
	}
	wsAlice.Expect("bob 离线通知", 5*time.Second, isPresence(uidB, "0"))
}
