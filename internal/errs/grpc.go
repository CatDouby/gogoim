// 本文件实现业务错误码与 gRPC status 的双向转换。
//
// 背景：RPC 内部调用需要跨进程传递业务错误码，而 gRPC 只有标准的 codes。
// 做法：transport code 使用最接近的标准码以便观测；业务码写入 status message
// 前缀（"<code>|<msg>"），客户端调用 FromGRPC 还原为 *errs.Error。
// 该方案不引入额外依赖，且对现有工具链友好。
package errs

import (
	"errors"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// grpcCode 返回业务错误码对应的 gRPC 标准码。
func grpcCode(code Code) codes.Code {
	switch code {
	case OK:
		return codes.OK
	case ErrInvalidParam, ErrMessageTooBig, ErrUnsupported, ErrMediaInvalid:
		return codes.InvalidArgument
	case ErrUnauthorized, ErrTokenExpired, ErrSessionTaken, ErrBadCredentials, ErrAuthTimeout:
		return codes.Unauthenticated
	case ErrForbidden, ErrUserDisabled, ErrKicked, ErrNotGroupMember:
		return codes.PermissionDenied
	case ErrUserNotFound, ErrGroupNotFound, ErrFriendNotFound:
		return codes.NotFound
	case ErrUserExists, ErrFriendExists:
		return codes.AlreadyExists
	case ErrGroupFull, ErrBusy:
		return codes.ResourceExhausted
	case ErrMediaUnavailable:
		return codes.Unavailable
	default:
		return codes.Internal
	}
}

// ToGRPC 把业务错误转换为 gRPC 错误；nil 返回 nil。
func ToGRPC(err error) error {
	if err == nil {
		return nil
	}
	e := From(err)
	return status.Error(grpcCode(e.Code), strconv.Itoa(int(e.Code))+"|"+e.Msg)
}

// FromGRPC 把 gRPC 错误还原为业务错误。
func FromGRPC(err error) *Error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		var e *Error
		if errors.As(err, &e) {
			return e
		}
		return New(ErrInternal, "内部错误")
	}
	msg := st.Message()
	if idx := strings.Index(msg, "|"); idx > 0 {
		if code, convErr := strconv.Atoi(msg[:idx]); convErr == nil {
			return New(Code(code), msg[idx+1:])
		}
	}
	if st.Code() == codes.OK {
		return nil
	}
	return New(ErrInternal, msg)
}
