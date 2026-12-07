// Package xjwt 的单元测试：覆盖 RS256/HMAC 两种模式、过期、类型隔离与篡改。
package xjwt

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// writeKeyPair 生成一对 RSA 密钥并写入临时目录，返回私钥/公钥路径。
func writeKeyPair(t *testing.T) (string, string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("生成 RSA 密钥失败: %v", err)
	}
	dir := t.TempDir()
	privPath := filepath.Join(dir, "jwt_private.pem")
	pubPath := filepath.Join(dir, "jwt_public.pem")
	privDER := x509.MarshalPKCS1PrivateKey(key)
	if err := os.WriteFile(privPath, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: privDER}), 0o600); err != nil {
		t.Fatalf("写私钥失败: %v", err)
	}
	pubDER, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatalf("编码公钥失败: %v", err)
	}
	if err := os.WriteFile(pubPath, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER}), 0o644); err != nil {
		t.Fatalf("写公钥失败: %v", err)
	}
	return privPath, pubPath
}

// TestNewRequiresAuth 校验没有任何签名配置时必须报错。
func TestNewRequiresAuth(t *testing.T) {
	if _, err := New("", "", "", time.Minute, time.Hour); err == nil {
		t.Fatal("期望报错，实际成功")
	}
}

// TestNewRequiresPositiveExpire 校验有效期必须为正。
func TestNewRequiresPositiveExpire(t *testing.T) {
	if _, err := New("secret", "", "", 0, time.Hour); err == nil {
		t.Fatal("期望报错，实际成功")
	}
}

// TestHMACRoundTrip 校验 HMAC 模式下签发与验签、refresh 类型隔离。
func TestHMACRoundTrip(t *testing.T) {
	m, err := New("secret", "", "", time.Minute, time.Hour)
	if err != nil {
		t.Fatalf("初始化失败: %v", err)
	}
	token, jti, exp, err := m.IssueAccess("u_1", "web")
	if err != nil {
		t.Fatalf("签发 access 失败: %v", err)
	}
	if jti == "" || exp <= time.Now().Unix() {
		t.Fatalf("jti/exp 异常: %q %d", jti, exp)
	}
	claims, err := m.VerifyAccess(token)
	if err != nil {
		t.Fatalf("验签失败: %v", err)
	}
	if claims.UID != "u_1" || claims.Device != "web" || claims.Type != TypeAccess {
		t.Fatalf("claims 不符: %+v", claims)
	}
	refresh, refreshJTI, err := m.IssueRefresh("u_1", "web")
	if err != nil {
		t.Fatalf("签发 refresh 失败: %v", err)
	}
	if refreshJTI == "" {
		t.Fatal("refresh token 应返回 jti")
	}
	if _, err := m.VerifyRefresh(refresh); err != nil {
		t.Fatalf("refresh 验签失败: %v", err)
	}
	if _, err := m.VerifyAccess(refresh); !errors.Is(err, ErrInvalid) {
		t.Fatalf("refresh 不应通过 access 校验: %v", err)
	}
}

// TestRS256RoundTrip 校验 RS256 模式签发/验签及篡改拒绝。
func TestRS256RoundTrip(t *testing.T) {
	priv, pub := writeKeyPair(t)
	m, err := New("", priv, pub, time.Minute, time.Hour)
	if err != nil {
		t.Fatalf("初始化失败: %v", err)
	}
	token, _, _, err := m.IssueAccess("u_2", "app")
	if err != nil {
		t.Fatalf("签发失败: %v", err)
	}
	claims, err := m.VerifyAccess(token)
	if err != nil {
		t.Fatalf("验签失败: %v", err)
	}
	if claims.UID != "u_2" {
		t.Fatalf("uid 不符: %s", claims.UID)
	}
	if _, err := m.VerifyAccess(token + "x"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("篡改 token 应报非法: %v", err)
	}
	// 公钥单独的 Manager（gateway 场景）也能验签。
	onlyPub, err := New("", "", pub, time.Minute, time.Hour)
	if err != nil {
		t.Fatalf("初始化公钥模式失败: %v", err)
	}
	if _, err := onlyPub.VerifyAccess(token); err != nil {
		t.Fatalf("公钥验签失败: %v", err)
	}
	// 公钥模式无法签发。
	if _, _, _, err := onlyPub.IssueAccess("u_2", "app"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("公钥模式签发应失败: %v", err)
	}
}

// TestExpired 校验过期 token 返回 ErrExpired。
func TestExpired(t *testing.T) {
	m, err := New("secret", "", "", time.Millisecond, time.Hour)
	if err != nil {
		t.Fatalf("初始化失败: %v", err)
	}
	token, _, _, err := m.IssueAccess("u_3", "web")
	if err != nil {
		t.Fatalf("签发失败: %v", err)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := m.VerifyAccess(token); !errors.Is(err, ErrExpired) {
		t.Fatalf("期望 ErrExpired，实际 %v", err)
	}
}

// TestWrongSecret 校验使用不同密钥无法验签。
func TestWrongSecret(t *testing.T) {
	m1, _ := New("secret-1", "", "", time.Minute, time.Hour)
	m2, _ := New("secret-2", "", "", time.Minute, time.Hour)
	token, _, _, err := m1.IssueAccess("u_4", "web")
	if err != nil {
		t.Fatalf("签发失败: %v", err)
	}
	if _, err := m2.VerifyAccess(token); !errors.Is(err, ErrInvalid) {
		t.Fatalf("期望 ErrInvalid，实际 %v", err)
	}
}
