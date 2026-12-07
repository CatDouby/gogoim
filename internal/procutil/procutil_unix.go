//go:build !windows

// 本文件是类 Unix 系统下的进程探活与信号实现。
package procutil

import (
	"os"
	"syscall"
)

// Alive 判断进程是否存活（signal 0 只做存在性检查）。
func Alive(pid int) bool {
	if pid <= 0 {
		return false
	}
	proc, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	return proc.Signal(syscall.Signal(0)) == nil
}

// Terminate 发送 SIGTERM 请求优雅退出。
func Terminate(pid int) error {
	proc, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return proc.Signal(syscall.SIGTERM)
}

// Kill 发送 SIGKILL 强制终止。
func Kill(pid int) error {
	proc, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return proc.Kill()
}
