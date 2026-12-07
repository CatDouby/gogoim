// 本文件测试业务错误码与 gRPC status 的双向转换。
package errs

import (
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestGRPCRoundTrip 校验错误码经 gRPC 传输后可还原。
func TestGRPCRoundTrip(t *testing.T) {
	for _, code := range []Code{
		ErrInvalidParam, ErrUnauthorized, ErrForbidden, ErrUserNotFound, ErrUserExists,
		ErrGroupFull, ErrNotGroupMember, ErrBadCredentials, ErrBusy, ErrInternal,
		ErrMediaInvalid, ErrMediaUnavailable,
	} {
		err := ToGRPC(New(code, "错误文案"))
		if err == nil {
			t.Fatalf("code %d 转换后不应为 nil", code)
		}
		got := FromGRPC(err)
		if got == nil || got.Code != code || got.Msg != "错误文案" {
			t.Fatalf("code %d 往返失败: %+v", code, got)
		}
	}
}

// TestGRPCCodeMapping 校验标准 gRPC 码映射。
func TestGRPCCodeMapping(t *testing.T) {
	cases := map[Code]codes.Code{
		ErrInvalidParam:     codes.InvalidArgument,
		ErrMediaInvalid:     codes.InvalidArgument,
		ErrUnauthorized:     codes.Unauthenticated,
		ErrBadCredentials:   codes.Unauthenticated,
		ErrForbidden:        codes.PermissionDenied,
		ErrUserNotFound:     codes.NotFound,
		ErrUserExists:       codes.AlreadyExists,
		ErrBusy:             codes.ResourceExhausted,
		ErrMediaUnavailable: codes.Unavailable,
		ErrInternal:         codes.Internal,
	}
	for code, want := range cases {
		if got := status.Code(ToGRPC(New(code, ""))); got != want {
			t.Fatalf("code %d 期望 %v 实际 %v", code, want, got)
		}
	}
}

// TestFromGRPCFallback 校验非业务错误与 nil 的处理。
func TestFromGRPCFallback(t *testing.T) {
	if FromGRPC(nil) != nil {
		t.Fatal("nil 应返回 nil")
	}
	if code := FromGRPC(errors.New("boom")).Code; code != ErrInternal {
		t.Fatalf("未知错误应归为内部错误: %d", code)
	}
	local := New(ErrBusy, "busy")
	if got := FromGRPC(local); got.Code != ErrBusy {
		t.Fatalf("本地业务错误应原样返回: %+v", got)
	}
}
