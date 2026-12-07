// 本文件实现 app util genkey：生成 JWT RS256 密钥对（开发用途）。
package cli

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"

	"github.com/spf13/cobra"
)

// newUtilCommand 构建 util 命令组。
func newUtilCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "util",
		Short: "辅助工具",
	}
	cmd.AddCommand(newGenKeyCommand())
	return cmd
}

// newGenKeyCommand 构建 genkey 命令。
func newGenKeyCommand() *cobra.Command {
	var (
		outDir string
		force  bool
	)
	cmd := &cobra.Command{
		Use:   "genkey",
		Short: "生成 JWT RS256 密钥对（private/public PEM）",
		RunE: func(cmd *cobra.Command, args []string) error {
			privPath := filepath.Join(outDir, "jwt_private.pem")
			pubPath := filepath.Join(outDir, "jwt_public.pem")
			if !force {
				if _, err := os.Stat(privPath); err == nil {
					return fmt.Errorf("%s 已存在，如需覆盖请加 --force", privPath)
				}
			}
			key, err := rsa.GenerateKey(rand.Reader, 2048)
			if err != nil {
				return fmt.Errorf("生成 RSA 私钥失败: %w", err)
			}
			if err := os.MkdirAll(outDir, 0o755); err != nil {
				return err
			}
			privPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
			if err := os.WriteFile(privPath, privPEM, 0o600); err != nil {
				return err
			}
			pubDER, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
			if err != nil {
				return fmt.Errorf("编码公钥失败: %w", err)
			}
			pubPEM := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER})
			if err := os.WriteFile(pubPath, pubPEM, 0o644); err != nil {
				return err
			}
			fmt.Printf("已生成密钥对：\n  私钥: %s\n  公钥: %s\n", privPath, pubPath)
			return nil
		},
	}
	cmd.Flags().StringVarP(&outDir, "out", "o", filepath.Join("deploy", "keys"), "输出目录")
	cmd.Flags().BoolVarP(&force, "force", "f", false, "覆盖已有密钥")
	return cmd
}
