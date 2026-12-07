// Command app 是 gogoim 的唯一可执行入口。
//
// 用法示例：
//
//	app -c imconfig.yml service start im      # 前台运行 im 服务
//	app service stop gateway                  # 停止 gateway 的全部本地实例
//	app user add -u user1 -p 123456           # 调用 user API 创建用户
//	app push '{"from":"system","to":"u_xxx","data":"hello"}'
package main

import (
	"fmt"
	"os"

	"gogoim/internal/cli"
)

// main 是进程入口。
func main() {
	if err := cli.NewRootCommand().Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "错误: %v\n", err)
		os.Exit(1)
	}
}
