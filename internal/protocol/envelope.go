// Package protocol 定义 WebSocket 通信使用的统一 Envelope 与帧构造/校验逻辑。
//
// 设计原则：字段名取同义且字符更少的词（type/from/to/msgType/data/ts/code/msg/refId），
// 以减少 JSON 字段名占用带宽。
package protocol

import (
	"encoding/json"

	"gogoim/internal/errs"
)

// 帧类型常量。
const (
	TypeMsg      = "msg"      // 聊天消息（双向）
	TypeAck      = "ack"      // 确认（上行 receipt 或业务结果）
	TypeError    = "error"    // 错误
	TypePing     = "ping"     // 心跳请求
	TypePong     = "pong"     // 心跳响应
	TypePresence = "presence" // 在线状态变更
	TypeAuth     = "auth"     // 协议扩展：首帧鉴权（无 Sec-WebSocket-Protocol token 时使用）
)

// 消息内容类型常量。
const (
	MsgTypeText  = 1 // 文本
	MsgTypeImage = 2 // 图片
	MsgTypeVoice = 3 // 语音
	MsgTypeFile  = 4 // 文件
)

const (
	// MaxRefIDLen 是客户端请求 ID 的最大长度，用于幂等键 (from, refId)。
	MaxRefIDLen = 64
	// AckMsgReceived 是上行"已接收"ACK 的 msg 字段取值，用于区分 receipt 与业务结果。
	AckMsgReceived = "rx"
	// AckMsgOK 是业务成功 ACK 的 msg 字段取值。
	AckMsgOK = "ok"
)

// Envelope 是 WebSocket 上的统一消息信封。
type Envelope struct {
	Type    string `json:"type"`              // 帧类型：msg/ack/error/ping/pong/presence/auth
	ID      string `json:"id,omitempty"`      // 服务端消息 ID（msg 帧由服务端填充）
	From    string `json:"from,omitempty"`    // 发送人 UID；客户端上行时会被服务端覆盖
	To      string `json:"to,omitempty"`      // 接收人 UID 或群组 GID
	MsgType int    `json:"msgType,omitempty"` // 内容类型 1文本 2图片 3语音 4文件
	Data    string `json:"data,omitempty"`    // 内容（图片/语音/文件为 URL）
	TS      int64  `json:"ts"`                // 秒级时间戳；客户端上行时会被服务端覆盖
	Code    int    `json:"code"`              // 错误码，0 表示成功
	Msg     string `json:"msg,omitempty"`     // 错误文案或 ACK 阶段标记
	RefID   string `json:"refId,omitempty"`   // 客户端请求 ID（幂等键）
}

// Parse 解析客户端上报的原始帧。
func Parse(raw []byte) (*Envelope, error) {
	var env Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, errs.Newf(errs.ErrInvalidParam, "非法 JSON: %v", err)
	}
	return &env, nil
}

// Marshal 把帧序列化为 JSON 字节。
func (e *Envelope) Marshal() ([]byte, error) {
	return json.Marshal(e)
}

// ValidateMessage 校验客户端上行 msg 帧的合法性。
//
// 校验项：refId 必填且不超长、to 必填、msgType 合法、data 不超限。
// 注意：from/ts 由服务端覆盖，客户端传值一律忽略。
func (e *Envelope) ValidateMessage(maxDataBytes int) error {
	if e.Type != TypeMsg {
		return errs.Newf(errs.ErrInvalidParam, "非法帧类型 %q", e.Type)
	}
	if e.RefID == "" {
		return errs.New(errs.ErrInvalidParam, "refId 不能为空")
	}
	if len(e.RefID) > MaxRefIDLen {
		return errs.New(errs.ErrInvalidParam, "refId 过长")
	}
	if e.To == "" {
		return errs.New(errs.ErrInvalidParam, "to 不能为空")
	}
	if e.MsgType < MsgTypeText || e.MsgType > MsgTypeFile {
		return errs.New(errs.ErrUnsupported, "msgType 只支持 1-4")
	}
	if maxDataBytes > 0 && len(e.Data) > maxDataBytes {
		return errs.New(errs.ErrMessageTooBig, "消息内容超长")
	}
	return nil
}

// NewReceiptAck 构造上行"已接收"ACK；refId 回填客户端请求 ID。
func NewReceiptAck(refID string, ts int64) *Envelope {
	return &Envelope{Type: TypeAck, RefID: refID, Code: 0, Msg: AckMsgReceived, TS: ts}
}

// NewResultAck 构造业务成功 ACK，data 携带服务端生成的 message ID。
func NewResultAck(refID, msgID string, ts int64) *Envelope {
	return &Envelope{Type: TypeAck, RefID: refID, Code: 0, Msg: AckMsgOK, Data: msgID, TS: ts}
}

// NewErrorFrame 构造错误帧；refId 可为空（连接级错误）。
func NewErrorFrame(refID string, code int, msg string, ts int64) *Envelope {
	return &Envelope{Type: TypeError, RefID: refID, Code: code, Msg: msg, TS: ts}
}

// NewPing 构造服务端心跳请求。
func NewPing(ts int64) *Envelope {
	return &Envelope{Type: TypePing, TS: ts}
}

// NewPong 构造心跳响应。
func NewPong(ts int64) *Envelope {
	return &Envelope{Type: TypePong, TS: ts}
}

// NewPresence 构造在线状态通知，online 以 data "1"/"0" 表示。
func NewPresence(from, to string, online bool, ts int64) *Envelope {
	data := "0"
	if online {
		data = "1"
	}
	return &Envelope{Type: TypePresence, From: from, To: to, Data: data, TS: ts}
}

// NewMessage 构造服务端下发的聊天消息帧。
func NewMessage(id, from, to string, msgType int, data string, ts int64) *Envelope {
	return &Envelope{Type: TypeMsg, ID: id, From: from, To: to, MsgType: msgType, Data: data, TS: ts}
}
