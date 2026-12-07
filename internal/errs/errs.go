// Package errs 定义 gogoim 的统一错误码、错误类型与 HTTP 状态映射。
//
// 错误码同时用于 REST（响应体 {"code":..,"msg":".."}）与 WebSocket Envelope 的 code 字段，
// 因此这里不区分传输层，只描述业务语义。
package errs

import (
	"errors"
	"fmt"
	"net/http"
)

// Code 是业务错误码类型。
type Code int

// 错误码表。0 表示成功，1xxx 为业务/鉴权错误，2xxx 为投递类错误，5xxx 为内部错误。
const (
	OK Code = 0

	ErrInvalidParam   Code = 1001 // 参数错误
	ErrUnauthorized   Code = 1002 // 未认证（缺少或非法 token）
	ErrTokenExpired   Code = 1003 // token 已过期
	ErrForbidden      Code = 1004 // 无权限
	ErrUserNotFound   Code = 1005 // 用户不存在
	ErrUserExists     Code = 1006 // 用户名已存在
	ErrUserDisabled   Code = 1007 // 用户已被禁用
	ErrBadCredentials Code = 1008 // 用户名或密码错误
	ErrGroupNotFound  Code = 1009 // 群组不存在
	ErrGroupFull      Code = 1010 // 群组人数已达上限
	ErrNotGroupMember Code = 1011 // 不是群成员
	ErrFriendExists   Code = 1012 // 好友关系已存在
	ErrFriendNotFound Code = 1013 // 好友关系不存在
	ErrSessionTaken   Code = 1014 // 同类型端点的会话已被新登录顶替
	ErrMediaInvalid   Code = 1015 // 媒体消息参数非法（data/对象/大小/类型）

	ErrKicked        Code = 1101 // 被服务端踢下线
	ErrAuthTimeout   Code = 1102 // WebSocket 鉴权超时
	ErrMessageTooBig Code = 1103 // 消息体超过限制
	ErrUnsupported   Code = 1104 // 不支持的消息类型

	ErrDeliveryFailed   Code = 2001 // 部分投递失败
	ErrPeerOffline      Code = 2002 // 接收方不在线
	ErrBusy             Code = 2003 // 服务繁忙
	ErrMediaUnavailable Code = 2004 // 对象存储不可用（上传/签名失败）

	ErrInternal Code = 5000 // 内部错误
)

// messages 保存错误码的默认中文文案，便于调用方只传错误码。
var messages = map[Code]string{
	OK:                  "ok",
	ErrInvalidParam:     "参数错误",
	ErrUnauthorized:     "未认证",
	ErrTokenExpired:     "token 已过期",
	ErrForbidden:        "无权限",
	ErrUserNotFound:     "用户不存在",
	ErrUserExists:       "用户名已存在",
	ErrUserDisabled:     "用户已被禁用",
	ErrBadCredentials:   "用户名或密码错误",
	ErrGroupNotFound:    "群组不存在",
	ErrGroupFull:        "群组人数已达上限",
	ErrNotGroupMember:   "不是群成员",
	ErrFriendExists:     "好友关系已存在",
	ErrFriendNotFound:   "好友关系不存在",
	ErrSessionTaken:     "该设备已在其它地方登录",
	ErrMediaInvalid:     "媒体消息参数非法",
	ErrKicked:           "被服务端踢下线",
	ErrAuthTimeout:      "鉴权超时",
	ErrMessageTooBig:    "消息体超过限制",
	ErrUnsupported:      "不支持的消息类型",
	ErrDeliveryFailed:   "部分投递失败",
	ErrPeerOffline:      "接收方不在线",
	ErrBusy:             "服务繁忙",
	ErrMediaUnavailable: "对象存储不可用",
	ErrInternal:         "内部错误",
}

// Error 是带错误码的业务错误。
type Error struct {
	Code Code
	Msg  string
}

// Error 实现 error 接口。
func (e *Error) Error() string {
	if e.Msg == "" {
		return fmt.Sprintf("code=%d %s", e.Code, Message(e.Code))
	}
	return fmt.Sprintf("code=%d %s", e.Code, e.Msg)
}

// New 创建业务错误；msg 为空时使用错误码默认文案。
func New(code Code, msg string) *Error {
	if msg == "" {
		msg = Message(code)
	}
	return &Error{Code: code, Msg: msg}
}

// Newf 创建业务错误并格式化文案。
func Newf(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Msg: fmt.Sprintf(format, args...)}
}

// WithMsg 基于已有错误复制一份并替换文案，避免修改共享错误对象。
func (e *Error) WithMsg(msg string) *Error {
	return &Error{Code: e.Code, Msg: msg}
}

// Message 返回错误码的默认中文文案。
func Message(code Code) string {
	if m, ok := messages[code]; ok {
		return m
	}
	return "未知错误"
}

// From 把任意 error 归一化为 *Error。
//
// 已经是 *Error 的原样返回；nil 返回 nil；其它错误统一包装为 ErrInternal，
// 避免把底层数据库/网络错误细节暴露给客户端。
func From(err error) *Error {
	if err == nil {
		return nil
	}
	var e *Error
	if errors.As(err, &e) {
		return e
	}
	return New(ErrInternal, "内部错误")
}

// HTTPStatus 返回错误码对应的 HTTP 状态码。
func HTTPStatus(code Code) int {
	switch code {
	case OK:
		return http.StatusOK
	case ErrInvalidParam, ErrMessageTooBig, ErrUnsupported, ErrMediaInvalid:
		return http.StatusBadRequest
	case ErrUnauthorized, ErrTokenExpired, ErrSessionTaken, ErrBadCredentials, ErrAuthTimeout:
		return http.StatusUnauthorized
	case ErrForbidden, ErrUserDisabled, ErrKicked, ErrNotGroupMember:
		return http.StatusForbidden
	case ErrUserNotFound, ErrGroupNotFound, ErrFriendNotFound:
		return http.StatusNotFound
	case ErrUserExists, ErrGroupFull, ErrFriendExists:
		return http.StatusConflict
	case ErrBusy:
		return http.StatusTooManyRequests
	case ErrMediaUnavailable:
		return http.StatusBadGateway
	default:
		return http.StatusInternalServerError
	}
}
