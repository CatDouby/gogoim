// Package runner 负责服务进程的生命周期：注册 PID、监听停止信号、按序优雅关闭组件。
//
// 触发停止的来源：
//   - 操作系统信号（SIGINT/SIGTERM）；
//   - run/<service>.stop 哨兵文件（Windows 上 service stop 的可移植实现）；
//   - 任一组件异常退出；
//   - 传入的上下文被取消。
//
// 关闭语义：先停止接受新任务（各组件 Stop 内部置 draining 并关闭监听），
// 再等待在途任务收敛；总耗时受 shutdownTimeout 限制，超时后返回错误由调用方决定是否强杀。
package runner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/zeromicro/go-zero/core/logx"

	"gogoim/internal/pidfile"
	"gogoim/internal/procutil"
	"gogoim/internal/safego"
)

// errStopRequested 表示收到停止指令（非错误）。
var errStopRequested = errors.New("收到停止指令")

// Component 是可被 runner 管理的服务组件（rest server、zrpc server、WebSocket 服务器、worker 等）。
type Component interface {
	// Name 返回组件名（日志与关闭顺序展示用）。
	Name() string
	// Start 启动组件并阻塞，直到组件退出或 Stop 被调用。
	Start() error
	// Stop 优雅停止组件：拒绝新任务、等待在途任务完成。
	Stop() error
}

// Params 是 runner 的运行参数。
type Params struct {
	// Service 是服务名（im/gateway/user），用于 pid 文件名与日志。
	Service string
	// RPCAddr 写入 pid 文件，便于排查实例（可为空）。
	RPCAddr string
	// ShutdownTimeout 是优雅关闭总超时。
	ShutdownTimeout time.Duration
	// RunDir 是 pid/哨兵文件目录，默认 run。
	RunDir string
	// PollInterval 是哨兵文件轮询间隔，默认 300ms。
	PollInterval time.Duration
}

// paths 返回 pid 文件与哨兵文件路径。
func (p Params) paths() (pidPath, stopPath string) {
	dir := p.RunDir
	if dir == "" {
		dir = "run"
	}
	pidPath = filepath.Join(dir, p.Service+".pid")
	return pidPath, pidfile.StopFilePath(pidPath)
}

// Run 启动全部组件并阻塞，直到收到停止指令或组件异常，然后按逆序优雅关闭。
func Run(ctx context.Context, comps []Component, p Params) error {
	if p.ShutdownTimeout <= 0 {
		p.ShutdownTimeout = 10 * time.Second
	}
	if p.PollInterval <= 0 {
		p.PollInterval = 300 * time.Millisecond
	}
	pidPath, stopPath := p.paths()
	if err := os.MkdirAll(filepath.Dir(pidPath), 0o755); err != nil {
		return fmt.Errorf("创建 run 目录失败: %w", err)
	}
	// 清理已退出实例的陈旧记录，避免 service stop 误伤无关 PID。
	if _, err := pidfile.Prune(pidPath, procutil.Alive); err != nil {
		logx.Errorf("清理 PID 文件失败: %v", err)
	}
	// 旧哨兵文件会导致立即停止，启动前先删除。
	_ = os.Remove(stopPath)
	entry := pidfile.Entry{PID: os.Getpid(), Start: time.Now().Unix(), RPC: p.RPCAddr}
	if err := pidfile.Append(pidPath, entry); err != nil {
		return fmt.Errorf("写入 PID 文件失败: %w", err)
	}
	defer func() {
		if err := pidfile.Remove(pidPath, os.Getpid()); err != nil {
			logx.Errorf("删除 PID 记录失败: %v", err)
		}
		_ = os.Remove(stopPath)
	}()

	errCh := make(chan error, len(comps))
	for _, comp := range comps {
		c := comp
		logx.Infof("启动组件 %s", c.Name())
		safego.Go("runner.start."+c.Name(), func() {
			if err := c.Start(); err != nil {
				errCh <- fmt.Errorf("组件 %s 启动/运行失败: %w", c.Name(), err)
				return
			}
			errCh <- fmt.Errorf("组件 %s 已退出", c.Name())
		})
	}

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	var runErr error
	ticker := time.NewTicker(p.PollInterval)
	defer ticker.Stop()

loop:
	for {
		select {
		case sig := <-sigCh:
			logx.Infof("服务 %s 收到信号 %v，开始优雅关闭", p.Service, sig)
			break loop
		case err := <-errCh:
			runErr = err
			logx.Errorf("服务 %s 组件异常: %v，开始优雅关闭", p.Service, err)
			break loop
		case <-ctx.Done():
			logx.Infof("服务 %s 上下文取消，开始优雅关闭", p.Service)
			break loop
		case <-ticker.C:
			if _, err := os.Stat(stopPath); err == nil {
				logx.Infof("服务 %s 检测到停止哨兵 %s，开始优雅关闭", p.Service, stopPath)
				break loop
			}
		}
	}

	// 关闭期间再收到信号则强制退出，避免卡死。
	go func() {
		if _, ok := <-sigCh; ok {
			logx.Errorf("服务 %s 关闭过程中再次收到信号，强制退出", p.Service)
			os.Exit(130)
		}
	}()

	if err := stopAll(comps, p.ShutdownTimeout); err != nil {
		logx.Errorf("服务 %s 优雅关闭未完全成功: %v", p.Service, err)
		return err
	}
	logx.Infof("服务 %s 已优雅退出", p.Service)
	return runErr
}

// stopAll 按逆序停止组件，总耗时不超过 timeout。
func stopAll(comps []Component, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		stopErr error
	)
	for i := len(comps) - 1; i >= 0; i-- {
		comp := comps[i]
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return fmt.Errorf("关闭超时，剩余组件未停止")
		}
		logx.Infof("停止组件 %s", comp.Name())
		done := make(chan error, 1)
		wg.Add(1)
		go func(c Component) {
			defer wg.Done()
			done <- c.Stop()
		}(comp)
		select {
		case err := <-done:
			if err != nil {
				mu.Lock()
				stopErr = errors.Join(stopErr, fmt.Errorf("停止组件 %s 失败: %w", comp.Name(), err))
				mu.Unlock()
			}
		case <-time.After(remaining):
			return fmt.Errorf("停止组件 %s 超时", comp.Name())
		}
	}
	wg.Wait()
	return stopErr
}
