// Package protocol 的单元测试：字段名、构造器与上行校验。
package protocol

import (
	"encoding/json"
	"testing"

	"gogoim/internal/errs"
)

// TestEnvelopeJSONFieldNames 校验序列化后的字段名符合协议约定（短名）。
func TestEnvelopeJSONFieldNames(t *testing.T) {
	env := NewMessage("m1", "u_a", "u_b", MsgTypeText, "hello", 1700000000)
	raw, err := env.Marshal()
	if err != nil {
		t.Fatalf("序列化失败: %v", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("反序列化失败: %v", err)
	}
	for _, key := range []string{"type", "id", "from", "to", "msgType", "data", "ts", "code"} {
		if _, ok := fields[key]; !ok {
			t.Fatalf("缺少字段 %q: %s", key, raw)
		}
	}
	// 空的可选字段不应出现，避免占用带宽。
	for _, key := range []string{"msg", "refId"} {
		if _, ok := fields[key]; ok {
			t.Fatalf("字段 %q 不应出现: %s", key, raw)
		}
	}
}

// TestParseInvalidJSON 校验非法 JSON 返回参数错误码。
func TestParseInvalidJSON(t *testing.T) {
	if _, err := Parse([]byte("{bad")); err == nil {
		t.Fatal("期望解析失败")
	} else if code := errs.From(err).Code; code != errs.ErrInvalidParam {
		t.Fatalf("错误码不符: %d", code)
	}
}

// TestValidateMessage 覆盖上行 msg 帧的各类非法输入。
func TestValidateMessage(t *testing.T) {
	cases := []struct {
		name string
		env  Envelope
		code errs.Code
	}{
		{"合法", Envelope{Type: TypeMsg, RefID: "r1", To: "u_b", MsgType: MsgTypeText, Data: "hi"}, errs.OK},
		{"缺 refId", Envelope{Type: TypeMsg, To: "u_b", MsgType: MsgTypeText}, errs.ErrInvalidParam},
		{"refId 过长", Envelope{Type: TypeMsg, RefID: string(make([]byte, MaxRefIDLen+1)), To: "u_b", MsgType: MsgTypeText}, errs.ErrInvalidParam},
		{"缺 to", Envelope{Type: TypeMsg, RefID: "r2", MsgType: MsgTypeText}, errs.ErrInvalidParam},
		{"msgType 非法", Envelope{Type: TypeMsg, RefID: "r3", To: "u_b", MsgType: 9}, errs.ErrUnsupported},
		{"内容超长", Envelope{Type: TypeMsg, RefID: "r4", To: "u_b", MsgType: MsgTypeText, Data: "12345"}, errs.ErrMessageTooBig},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.env.ValidateMessage(4)
			got := errs.OK
			if err != nil {
				got = errs.From(err).Code
			}
			if got != tc.code {
				t.Fatalf("期望错误码 %d，实际 %d (%v)", tc.code, got, err)
			}
		})
	}
}

// TestBuilders 校验各帧构造器的关键字段。
func TestBuilders(t *testing.T) {
	if ack := NewReceiptAck("r1", 1); ack.Type != TypeAck || ack.RefID != "r1" || ack.Msg != AckMsgReceived || ack.Code != 0 {
		t.Fatalf("receipt ack 不符: %+v", ack)
	}
	if ack := NewResultAck("r1", "m1", 1); ack.Data != "m1" || ack.Msg != AckMsgOK {
		t.Fatalf("result ack 不符: %+v", ack)
	}
	if e := NewErrorFrame("r1", int(errs.ErrBusy), "busy", 1); e.Type != TypeError || e.Code != int(errs.ErrBusy) {
		t.Fatalf("error 帧不符: %+v", e)
	}
	if p := NewPresence("u_a", "u_b", true, 1); p.Data != "1" {
		t.Fatalf("presence 上线应为 1: %+v", p)
	}
	if p := NewPresence("u_a", "u_b", false, 1); p.Data != "0" {
		t.Fatalf("presence 下线应为 0: %+v", p)
	}
	if pong := NewPong(1); pong.Type != TypePong {
		t.Fatalf("pong 类型不符: %+v", pong)
	}
}

// TestParseKeepTypeOnly 确认解析不会因为 type 之外字段缺失而报错（由业务层校验）。
func TestParseKeepTypeOnly(t *testing.T) {
	env, err := Parse([]byte(`{"type":"ping","ts":123}`))
	if err != nil {
		t.Fatalf("解析失败: %v", err)
	}
	if env.Type != TypePing || env.TS != 123 {
		t.Fatalf("解析结果不符: %+v", env)
	}
	if err := env.ValidateMessage(0); errs.From(err).Code != errs.ErrInvalidParam {
		t.Fatalf("非 msg 帧不应通过消息校验: %v", err)
	}
}
