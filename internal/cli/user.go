// 本文件实现 app user add/del 子命令（通过 user API 创建/删除用户）。
package cli

import (
	"fmt"
	"net/http"

	"github.com/spf13/cobra"
)

// newUserCommand 构建 user 命令组。
func newUserCommand(configPath *string) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "user",
		Short: "用户管理",
	}
	cmd.AddCommand(withConfig(newUserAddCommand(configPath)))
	cmd.AddCommand(withConfig(newUserDelCommand(configPath)))
	return cmd
}

// newUserAddCommand 构建 user add 命令。
func newUserAddCommand(configPath *string) *cobra.Command {
	var (
		name  string
		pass  string
		phone string
		email string
		uid   string
	)
	cmd := &cobra.Command{
		Use:   "add",
		Short: "创建用户：app user add -u user1 -p 123456",
		RunE: func(cmd *cobra.Command, args []string) error {
			if name == "" || pass == "" {
				return fmt.Errorf("必须提供 -u（用户名）与 -p（密码）")
			}
			cfg, err := loadConfig(configPath)
			if err != nil {
				return err
			}
			req := map[string]string{
				"name": name,
				"pass": pass,
			}
			if phone != "" {
				req["phone"] = phone
			}
			if email != "" {
				req["email"] = email
			}
			if uid != "" {
				req["uid"] = uid
			}
			var out struct {
				Uid  string `json:"uid"`
				Name string `json:"name"`
			}
			if err := callAPI(http.MethodPost, cfg.User.API, "/v1/users", cfg.AdminKey, req, &out); err != nil {
				return err
			}
			fmt.Printf("创建用户成功: uid=%s name=%s\n", out.Uid, out.Name)
			return nil
		},
	}
	cmd.Flags().StringVarP(&name, "user", "u", "", "用户名")
	cmd.Flags().StringVarP(&pass, "pass", "p", "", "密码（至少 6 位）")
	cmd.Flags().StringVar(&phone, "phone", "", "手机号")
	cmd.Flags().StringVar(&email, "email", "", "邮箱")
	cmd.Flags().StringVar(&uid, "uid", "", "自定义 UID（可选，必须以 u_ 开头）")
	return cmd
}

// newUserDelCommand 构建 user del 命令。
func newUserDelCommand(configPath *string) *cobra.Command {
	var name string
	cmd := &cobra.Command{
		Use:   "del",
		Short: "删除用户：app user del -u user1（支持用户名或 UID）",
		RunE: func(cmd *cobra.Command, args []string) error {
			if name == "" {
				return fmt.Errorf("必须提供 -u（用户名或 UID）")
			}
			cfg, err := loadConfig(configPath)
			if err != nil {
				return err
			}
			if err := callAPI(http.MethodDelete, cfg.User.API, "/v1/users/"+escapePath(name), cfg.AdminKey, nil, nil); err != nil {
				return err
			}
			fmt.Printf("删除用户成功: %s\n", name)
			return nil
		},
	}
	cmd.Flags().StringVarP(&name, "user", "u", "", "用户名或 UID")
	return cmd
}
