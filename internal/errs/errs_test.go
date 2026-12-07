// Package errs 的单元测试：错误归一化、文案与 HTTP 状态映射。
package errs

import (
	"errors"
	"fmt"
	"net/http"
	"testing"
)

// TestNewDefaults 校验空文案时使用默认文案。
func TestNewDefaults(t *testing.T) {
	e := New(ErrUserNotFound, "")
	if e.Msg != "用户不存在" {
		t.Fatalf("默认文案不符: %s", e.Msg)
	}
	if err := e.Error(); err == "" {
		t.Fatal("Error() 不应为空")
	}
}

// TestFrom 校验错误归一化。
func TestFrom(t *testing.T) {
	if From(nil) != nil {
		t.Fatal("nil 应返回 nil")
	}
	origin := New(ErrBusy, "busy")
	if got := From(origin); got != origin {
		t.Fatal("已是 *Error 应原样返回")
	}
	var wrapped = fmt.Errorf("db down: %w", origin)
	if code := From(wrapped).Code; code != ErrBusy {
		t.Fatalf("errors.As 应识别包装错误: %d", code)
	}
	if code := From(errors.New("boom")).Code; code != ErrInternal {
		t.Fatalf("未知错误应归为内部错误: %d", code)
	}
	if msg := From(errors.New("boom")).Msg; msg != "内部错误" {
		t.Fatalf("内部错误文案不符: %s", msg)
	}
}

// TestWithMsg 校验 WithMsg 不修改原对象。
func TestWithMsg(t *testing.T) {
	e := New(ErrBusy, "")
	clone := e.WithMsg("自定义")
	if e.Msg != "服务繁忙" || clone.Msg != "自定义" {
		t.Fatalf("WithMsg 实现错误: %+v %+v", e, clone)
	}
}

// TestHTTPStatus 校验错误码到 HTTP 状态码的映射。
func TestHTTPStatus(t *testing.T) {
	cases := map[Code]int{
		OK:                  http.StatusOK,
		ErrInvalidParam:     http.StatusBadRequest,
		ErrUnauthorized:     http.StatusUnauthorized,
		ErrTokenExpired:     http.StatusUnauthorized,
		ErrForbidden:        http.StatusForbidden,
		ErrUserNotFound:     http.StatusNotFound,
		ErrUserExists:       http.StatusConflict,
		ErrGroupFull:        http.StatusConflict,
		ErrBusy:             http.StatusTooManyRequests,
		ErrInternal:         http.StatusInternalServerError,
		ErrDeliveryFailed:   http.StatusInternalServerError,
		ErrMediaInvalid:     http.StatusBadRequest,
		ErrMediaUnavailable: http.StatusBadGateway,
	}
	for code, want := range cases {
		if got := HTTPStatus(code); got != want {
			t.Fatalf("code %d 期望 %d 实际 %d", code, want, got)
		}
	}
}
