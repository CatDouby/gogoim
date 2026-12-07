//go:build windows

// 本文件是 Windows 下的进程探活与终止实现。
//
// Windows 没有 POSIX 信号语义：os.FindProcess 在进程已退出时仍可能成功，
// 因此探活必须真正打开进程句柄并读取退出码（STILL_ACTIVE 表示仍在运行）。
package procutil

import (
	"os"

	"golang.org/x/sys/windows"
)

// stillActive 是 Windows 的 STILL_ACTIVE 退出码（x/sys/windows 未导出该常量）。
const stillActive = 259

// Alive 判断进程是否存活。
func Alive(pid int) bool {
	if pid <= 0 {
		return false
	}
	handle, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return false
	}
	defer windows.CloseHandle(handle)
	var code uint32
	if err := windows.GetExitCodeProcess(handle, &code); err != nil {
		return false
	}
	return code == stillActive
}

// Terminate 在 Windows 上无法跨进程发送信号，返回错误由调用方改用停止哨兵文件。
func Terminate(pid int) error {
	return os.ErrInvalid
}

// Kill 强制终止进程（TerminateProcess）。
func Kill(pid int) error {
	proc, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return proc.Kill()
}
