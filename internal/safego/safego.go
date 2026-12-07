// Package safego 提供 panic 安全的协程启动封装。
//
// 需求要求：用作 worker 等场景的协程必须做 panic 处理，防止单个协程 panic
// 引起整个进程连锁崩溃。所有长期运行的协程都必须通过本包启动。
package safego

import (
	"runtime/debug"

	"github.com/zeromicro/go-zero/core/logx"
)

// Go 在独立协程中执行 fn，并在 fn 发生 panic 时捕获，避免进程退出。
//
// name 仅用于日志定位（建议使用 "gateway.writePump:uid" 这类可检索的名字）。
func Go(name string, fn func()) {
	go func() {
		defer Recover(name)
		fn()
	}()
}

// GoFunc 与 Go 相同，但额外接收一个参数，便于把连接级数据传入协程。
//
// 该函数用于避免在循环中闭包捕获变量导致的经典 bug。
func GoFunc[T any](name string, arg T, fn func(T)) {
	go func() {
		defer Recover(name)
		fn(arg)
	}()
}

// Recover 用于 defer，捕获当前协程的 panic 并记录协程名与堆栈。
func Recover(name string) {
	if r := recover(); r != nil {
		logx.Errorf("协程 %q 发生 panic 已恢复: %v\n%s", name, r, debug.Stack())
	}
}
