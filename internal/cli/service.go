// 本文件实现 app service start/stop 子命令。
package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"

	gatewayboot "gogoim/app/gateway/boot"
	imboot "gogoim/app/im/boot"
	userboot "gogoim/app/user/boot"
	coreboot "gogoim/internal/boot"
	"gogoim/internal/config"
	"gogoim/internal/pidfile"
	"gogoim/internal/procutil"
	"gogoim/internal/runner"
)

// 支持的 service 名称。
const (
	serviceUser    = "user"
	serviceIm      = "im"
	serviceGateway = "gateway"
)

// stopWaitTimeout 是 service stop 等待进程退出的时长。
const stopWaitTimeout = 15 * time.Second

// runDir 是 pid/哨兵文件目录。
const runDir = "run"

// newServiceCommand 构建 service 命令组。
func newServiceCommand(configPath *string) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "service",
		Short: "服务进程管理",
	}
	cmd.AddCommand(withConfig(newServiceStartCommand(configPath)))
	cmd.AddCommand(withConfig(newServiceStopCommand(configPath)))
	return cmd
}

// newServiceStartCommand 构建 service start 命令。
func newServiceStartCommand(configPath *string) *cobra.Command {
	return &cobra.Command{
		Use:   "start <im|gateway|user>",
		Short: "启动一个服务实例（前台运行，写 run/<service>.pid）",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]
			cfg, err := loadConfig(configPath)
			if err != nil {
				return err
			}
			coreboot.SetupHTTPErrorHandler()
			params := runner.Params{
				Service:         name,
				RPCAddr:         rpcAddrOf(cfg, name),
				ShutdownTimeout: cfg.ShutdownTimeout(),
				RunDir:          runDir,
			}
			ctx := context.Background()
			switch name {
			case serviceUser:
				app, err := userboot.New(ctx, cfg)
				if err != nil {
					return err
				}
				return app.Run(ctx, params)
			case serviceIm:
				app, err := imboot.New(ctx, cfg)
				if err != nil {
					return err
				}
				return app.Run(ctx, params)
			case serviceGateway:
				app, err := gatewayboot.New(ctx, cfg)
				if err != nil {
					return err
				}
				return app.Run(ctx, params)
			default:
				return fmt.Errorf("不支持的 service %q，可选值：im、gateway、user", name)
			}
		},
	}
}

// rpcAddrOf 返回服务对应的 rpc 监听地址（写入 pid 文件便于排查）。
func rpcAddrOf(cfg *config.Config, service string) string {
	switch service {
	case serviceUser:
		return cfg.UserRpc.ListenOn
	case serviceIm:
		return cfg.ImRpc.ListenOn
	case serviceGateway:
		return cfg.GatewayRpc.ListenOn
	default:
		return ""
	}
}

// newServiceStopCommand 构建 service stop 命令。
func newServiceStopCommand(configPath *string) *cobra.Command {
	return &cobra.Command{
		Use:   "stop <im|gateway|user>",
		Short: "停止该服务的所有本地实例（unix 发 SIGTERM；windows 用哨兵文件）",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]
			if name != serviceUser && name != serviceIm && name != serviceGateway {
				return fmt.Errorf("不支持的 service %q，可选值：im、gateway、user", name)
			}
			if _, err := loadConfig(configPath); err != nil {
				return err
			}
			return stopService(name, runDir, stopWaitTimeout)
		},
	}
}

// stopService 读取 pid 文件并优雅停止该服务的全部实例。
func stopService(service, dir string, timeout time.Duration) error {
	pidPath := filepath.Join(dir, service+".pid")
	stopFile := pidfile.StopFilePath(pidPath)
	entries, err := pidfile.Prune(pidPath, procutil.Alive)
	if err != nil {
		return fmt.Errorf("读取 PID 文件失败: %w", err)
	}
	if len(entries) == 0 {
		fmt.Printf("服务 %s 没有运行中的实例\n", service)
		return nil
	}
	fmt.Printf("准备停止 %s 服务 %d 个实例: ", service, len(entries))
	for _, e := range entries {
		fmt.Printf("%d ", e.PID)
	}
	fmt.Println()
	// Windows 无法跨进程发信号，用哨兵文件通知优雅退出；unix 同时发 SIGTERM。
	if err := os.WriteFile(stopFile, []byte(time.Now().Format(time.RFC3339)), 0o644); err != nil {
		return fmt.Errorf("写入停止哨兵文件失败: %w", err)
	}
	for _, e := range entries {
		if err := procutil.Terminate(e.PID); err != nil &&
			!errors.Is(err, os.ErrProcessDone) && !errors.Is(err, os.ErrInvalid) {
			// Windows 上 Terminate 返回 ErrInvalid（无信号语义），属预期，哨兵文件已写入。
			fmt.Printf("实例 %d 发送 SIGTERM 失败（依赖停止哨兵）: %v\n", e.PID, err)
		}
	}
	deadline := time.Now().Add(timeout)
	for _, e := range entries {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			remaining = time.Second
		}
		if err := pidfile.WaitGone(e.PID, remaining, procutil.Alive); err != nil {
			fmt.Printf("实例 %d 未在超时内退出，强制终止\n", e.PID)
			if killErr := procutil.Kill(e.PID); killErr != nil && procutil.Alive(e.PID) {
				return fmt.Errorf("强制终止 %d 失败: %w", e.PID, killErr)
			}
			_ = pidfile.WaitGone(e.PID, 5*time.Second, procutil.Alive)
		}
		if err := pidfile.Remove(pidPath, e.PID); err != nil {
			fmt.Printf("清理 PID 记录失败: %v\n", err)
		}
	}
	_ = os.Remove(stopFile)
	fmt.Printf("服务 %s 已停止\n", service)
	return nil
}
