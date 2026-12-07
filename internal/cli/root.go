// Package cli 实现 app 命令行入口：service start/stop、user add/del、push、util genkey。
package cli

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"gogoim/internal/config"
)

// needConfigAnnotation 标记需要读取配置文件的命令。
const needConfigAnnotation = "gogoim.needConfig"

// NewRootCommand 构建根命令。
func NewRootCommand() *cobra.Command {
	var configPath string
	root := &cobra.Command{
		Use:           "app",
		Short:         "gogoim IM 服务端命令行工具",
		Long:          "gogoim 是一个基于 Go-Zero 的 IM 服务端；app 提供 service/user/push 等子命令。",
		SilenceUsage:  true,
		SilenceErrors: true,
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			if cmd.Annotations[needConfigAnnotation] != "true" {
				return nil
			}
			if configPath == "" {
				configPath = config.DefaultConfigPath
			}
			if _, err := os.Stat(configPath); err != nil {
				return fmt.Errorf("缺少配置文件 %s，请使用 -c/--config 指定配置文件", configPath)
			}
			return nil
		},
	}
	root.PersistentFlags().StringVarP(&configPath, "config", "c", config.DefaultConfigPath, "配置文件路径（默认 imconfig.yml）")
	root.AddCommand(newServiceCommand(&configPath))
	root.AddCommand(newUserCommand(&configPath))
	root.AddCommand(newPushCommand(&configPath))
	root.AddCommand(newUtilCommand())
	return root
}

// loadConfig 读取配置。
func loadConfig(configPath *string) (*config.Config, error) {
	return config.Load(*configPath)
}

// withConfig 给命令打上"需要配置"标记。
func withConfig(cmd *cobra.Command) *cobra.Command {
	if cmd.Annotations == nil {
		cmd.Annotations = map[string]string{}
	}
	cmd.Annotations[needConfigAnnotation] = "true"
	return cmd
}
