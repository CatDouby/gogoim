// 本文件实现 app push 子命令：通过 im API 以管理身份推送消息。
package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"

	"github.com/spf13/cobra"
)

// pushInput 是 CLI 接受的推送 JSON。
type pushInput struct {
	From    string `json:"from"`
	To      string `json:"to"`
	MsgType int    `json:"msgType,omitempty"`
	Data    string `json:"data"`
	Reqid   string `json:"reqid,omitempty"`
	Wait    bool   `json:"wait,omitempty"`
}

// pushOutput 是推送结果。
type pushOutput struct {
	MsgID     string `json:"msgId"`
	ConvID    string `json:"convId"`
	Accepted  bool   `json:"accepted"`
	Pending   bool   `json:"pending"`
	Duplicate bool   `json:"duplicate"`
}

// readPushInput 读取推送 JSON：支持命令行参数、-f 文件、以及 "-" 从 stdin 读取。
//
// Windows 下命令行引号转义容易破坏 JSON，因此提供文件/stdin 两种更稳妥的方式。
func readPushInput(arg, file string) ([]byte, error) {
	switch {
	case file != "":
		return os.ReadFile(file)
	case arg == "-":
		return io.ReadAll(os.Stdin)
	case arg != "":
		return []byte(arg), nil
	default:
		return nil, fmt.Errorf("缺少 JSON 参数（也可用 -f 指定文件或 '-' 从标准输入读取）")
	}
}

// newPushCommand 构建 push 命令。
func newPushCommand(configPath *string) *cobra.Command {
	var file string
	cmd := &cobra.Command{
		Use:   "push '<json>'",
		Short: `推送消息：app push '{"from":"system","to":"u_xxx","data":"hello"}'`,
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			arg := ""
			if len(args) == 1 {
				arg = args[0]
			}
			raw, err := readPushInput(arg, file)
			if err != nil {
				return fmt.Errorf("读取推送 JSON 失败: %w", err)
			}
			var in pushInput
			if err := json.Unmarshal(raw, &in); err != nil {
				return fmt.Errorf("参数不是合法 JSON: %w", err)
			}
			if in.To == "" {
				return fmt.Errorf("to 不能为空")
			}
			if in.Data == "" {
				return fmt.Errorf("data 不能为空")
			}
			if in.MsgType == 0 {
				in.MsgType = 1
			}
			if in.From == "" {
				in.From = "system"
			}
			cfg, err := loadConfig(configPath)
			if err != nil {
				return err
			}
			var out pushOutput
			if err := callAPI(http.MethodPost, cfg.Im.API, "/v1/messages/push", cfg.AdminKey, in, &out); err != nil {
				return err
			}
			fmt.Printf("推送成功: msgId=%s conv=%s accepted=%v pending=%v duplicate=%v\n",
				out.MsgID, out.ConvID, out.Accepted, out.Pending, out.Duplicate)
			return nil
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "从文件读取推送 JSON（Windows 下可避免引号转义问题）")
	return cmd
}
