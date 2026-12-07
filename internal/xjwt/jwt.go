// Package xjwt 实现 access/refresh token 的签发与校验。
//
// 默认使用 RS256：user 服务持有私钥签发，gateway 只持有公钥验签，
// 因此 gateway 不需要接触 user 服务的密钥，也便于密钥轮换。
// 若未配置密钥文件，则回退到 HMAC-SHA256（仅用于本地演示）。
package xjwt

import (
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

// token 类型取值，写入 Claims.Type。
const (
	TypeAccess  = "access"
	TypeRefresh = "refresh"
)

var (
	// ErrExpired 表示 token 已过期。
	ErrExpired = errors.New("token 已过期")
	// ErrInvalid 表示 token 非法（签名、格式、类型不符）。
	ErrInvalid = errors.New("token 非法")
)

// Claims 是 JWT 负载。
type Claims struct {
	UID    string `json:"uid"`           // 用户 UID
	Device string `json:"dev,omitempty"` // 端类型，如 web/app/desktop
	Type   string `json:"typ"`           // access / refresh
	jwt.RegisteredClaims
}

// Manager 负责签发与校验 token，可安全并发使用（内部只读密钥与时长）。
type Manager struct {
	privateKey    *rsa.PrivateKey // 为空表示 HMAC 模式
	publicKey     *rsa.PublicKey  // HMAC 模式下为空
	hmacSecret    []byte
	accessExpire  time.Duration
	refreshExpire time.Duration
}

// New 创建 Manager。
//
// 参数：accessSecret 用于 HMAC 回退；privateKeyFile/publicKeyFile 为 PEM 路径（RS256）。
// 若提供私钥但未提供公钥，则从私钥推导公钥（同进程签发+验签场景）。
func New(accessSecret, privateKeyFile, publicKeyFile string, accessExpire, refreshExpire time.Duration) (*Manager, error) {
	m := &Manager{accessExpire: accessExpire, refreshExpire: refreshExpire}
	if privateKeyFile != "" {
		key, err := loadPrivateKey(privateKeyFile)
		if err != nil {
			return nil, err
		}
		m.privateKey = key
		m.publicKey = &key.PublicKey
	}
	if publicKeyFile != "" {
		key, err := loadPublicKey(publicKeyFile)
		if err != nil {
			return nil, err
		}
		m.publicKey = key
	}
	if m.publicKey == nil {
		if accessSecret == "" {
			return nil, errors.New("auth: 必须配置 privateKeyFile/publicKeyFile 或 accessSecret")
		}
		m.hmacSecret = []byte(accessSecret)
	}
	if accessExpire <= 0 || refreshExpire <= 0 {
		return nil, fmt.Errorf("auth: accessExpire/refreshExpire 必须大于 0")
	}
	return m, nil
}

// IssueAccess 签发 access token，返回 token、jti 与过期时间（unix 秒）。
//
// jti 会写入 user 服务的设备会话（im:dev:{uid}:{device}），用于实现"同类型端点只允许一个登录"。
func (m *Manager) IssueAccess(uid, device string) (token string, jti string, expireAt int64, err error) {
	jti = uuid.NewString()
	now := time.Now()
	exp := now.Add(m.accessExpire)
	claims := Claims{
		UID:    uid,
		Device: device,
		Type:   TypeAccess,
		RegisteredClaims: jwt.RegisteredClaims{
			ID:        jti,
			Subject:   uid,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(exp),
			NotBefore: jwt.NewNumericDate(now),
		},
	}
	signed, err := m.sign(claims)
	if err != nil {
		return "", "", 0, err
	}
	return signed, jti, exp.Unix(), nil
}

// IssueRefresh 签发 refresh token（并返回其 jti，用于绑定设备会话）；refresh token 只用于换取新 access token。
func (m *Manager) IssueRefresh(uid, device string) (string, string, error) {
	now := time.Now()
	jti := uuid.NewString()
	claims := Claims{
		UID:    uid,
		Device: device,
		Type:   TypeRefresh,
		RegisteredClaims: jwt.RegisteredClaims{
			ID:        jti,
			Subject:   uid,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(m.refreshExpire)),
			NotBefore: jwt.NewNumericDate(now),
		},
	}
	signed, err := m.sign(claims)
	if err != nil {
		return "", "", err
	}
	return signed, jti, nil
}

// VerifyAccess 校验 access token 并返回 claims。
func (m *Manager) VerifyAccess(token string) (*Claims, error) {
	claims, err := m.verify(token)
	if err != nil {
		return nil, err
	}
	if claims.Type != TypeAccess {
		return nil, ErrInvalid
	}
	return claims, nil
}

// VerifyRefresh 校验 refresh token 并返回 claims。
func (m *Manager) VerifyRefresh(token string) (*Claims, error) {
	claims, err := m.verify(token)
	if err != nil {
		return nil, err
	}
	if claims.Type != TypeRefresh {
		return nil, ErrInvalid
	}
	return claims, nil
}

// sign 依据模式选择 RS256/HMAC 签名。
func (m *Manager) sign(claims Claims) (string, error) {
	if m.privateKey != nil {
		return jwt.NewWithClaims(jwt.SigningMethodRS256, claims).SignedString(m.privateKey)
	}
	if len(m.hmacSecret) == 0 {
		return "", ErrInvalid
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(m.hmacSecret)
}

// verify 解析并校验 token；过期与非法错误被归一化，便于调用方映射错误码。
func (m *Manager) verify(token string) (*Claims, error) {
	methods := []string{"HS256"}
	if m.publicKey != nil {
		methods = []string{"RS256"}
	}
	claims := &Claims{}
	parsed, err := jwt.ParseWithClaims(token, claims, func(t *jwt.Token) (any, error) {
		if m.publicKey != nil {
			return m.publicKey, nil
		}
		return m.hmacSecret, nil
	}, jwt.WithValidMethods(methods), jwt.WithExpirationRequired(), jwt.WithIssuedAt())
	if err != nil {
		if errors.Is(err, jwt.ErrTokenExpired) {
			return nil, ErrExpired
		}
		return nil, ErrInvalid
	}
	if !parsed.Valid || claims.UID == "" {
		return nil, ErrInvalid
	}
	return claims, nil
}

// loadPrivateKey 读取 PKCS#1 或 PKCS#8 格式的 RSA 私钥 PEM 文件。
func loadPrivateKey(path string) (*rsa.PrivateKey, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取 JWT 私钥失败: %w", err)
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		return nil, errors.New("JWT 私钥不是合法 PEM")
	}
	if key, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return key, nil
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("解析 JWT 私钥失败: %w", err)
	}
	key, ok := parsed.(*rsa.PrivateKey)
	if !ok {
		return nil, errors.New("JWT 私钥不是 RSA 私钥")
	}
	return key, nil
}

// loadPublicKey 读取 PKIX 或 PKCS#1 格式的 RSA 公钥 PEM 文件。
func loadPublicKey(path string) (*rsa.PublicKey, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取 JWT 公钥失败: %w", err)
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		return nil, errors.New("JWT 公钥不是合法 PEM")
	}
	if key, err := x509.ParsePKCS1PublicKey(block.Bytes); err == nil {
		return key, nil
	}
	parsed, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("解析 JWT 公钥失败: %w", err)
	}
	key, ok := parsed.(*rsa.PublicKey)
	if !ok {
		return nil, errors.New("JWT 公钥不是 RSA 公钥")
	}
	return key, nil
}
