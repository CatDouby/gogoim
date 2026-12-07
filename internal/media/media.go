// Package media 实现媒体消息（图片/语音/文件）的解析、上传与 URL 生成。
//
// 数据模型：
//   - 文本消息（msgType=1）：data 直接是文本；
//   - 媒体消息（msgType=2/3/4）：data 是媒体 JSON：
//     {"key":"im/u_x/2026/12/uuid.png","url":"<签名URL>","name":"a.png","size":123,"mime":"image/png"}
//     其中 key 为对象存储中的对象（上传接口生成），url 由服务端按有效期生成；
//     也允许仅提供外部 url（不属于本服务存储）。
//
// 安全约束：客户端引用 key 时只允许配置的 keyPrefix 前缀（默认 im/），
// 避免引用桶内任意对象；上传统一由服务端代理，客户端不接触存储凭证。
package media

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/zeromicro/go-zero/core/logx"

	"gogoim/internal/config"
	"gogoim/internal/errs"
	"gogoim/internal/oss"
	"gogoim/internal/protocol"
)

const (
	// maxNameLen 是文件名最大长度（按 rune 计）。
	maxNameLen = 128
	// maxMimeLen 是 MIME 类型最大长度。
	maxMimeLen = 128
	// maxKeyLen 是对象 key 最大长度。
	maxKeyLen = 512
	// defaultName 是文件名为空时的兜底名称。
	defaultName = "file"
)

// Payload 是媒体消息的结构化内容（即 msgType=2/3/4 时 Envelope.data 的 JSON）。
type Payload struct {
	Key  string `json:"key,omitempty"`  // 对象存储 key（本服务上传的对象）
	URL  string `json:"url,omitempty"`  // 访问地址（服务端生成的签名 URL 或外部 URL）
	Name string `json:"name,omitempty"` // 原始文件名
	Size int64  `json:"size,omitempty"` // 字节数
	Mime string `json:"mime,omitempty"` // MIME 类型
}

// Result 是上传成功后的结果。
type Result struct {
	Key      string // 对象 key
	URL      string // 带有效期的签名 URL
	Name     string // 文件名
	Mime     string // MIME 类型
	Size     int64  // 字节数
	MsgType  int    // 建议的消息类型（2 图片 / 3 语音 / 4 文件）
	ExpireAt int64  // URL 过期时间（unix 秒）
}

// Parse 解析媒体消息的 data 字段。
//
// 支持两种写法：媒体 JSON 对象，或直接的 http(s) URL（等价于 {"url": "..."}）。
func Parse(data string) (*Payload, error) {
	trimmed := strings.TrimSpace(data)
	if trimmed == "" {
		return nil, errs.New(errs.ErrMediaInvalid, "媒体消息 data 不能为空")
	}
	if strings.HasPrefix(trimmed, "{") {
		var p Payload
		if err := json.Unmarshal([]byte(trimmed), &p); err != nil {
			return nil, errs.New(errs.ErrMediaInvalid, "媒体消息 data 不是合法 JSON")
		}
		if err := p.Validate(); err != nil {
			return nil, err
		}
		return &p, nil
	}
	if isHTTPURL(trimmed) {
		return &Payload{URL: trimmed}, nil
	}
	return nil, errs.New(errs.ErrMediaInvalid, "data 必须是媒体 JSON 或 http(s) URL")
}

// isHTTPURL 判断是否为 http(s) 链接。
func isHTTPURL(s string) bool {
	return strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://")
}

// Validate 校验媒体字段的合法性。
func (p *Payload) Validate() error {
	if p.Key == "" && p.URL == "" {
		return errs.New(errs.ErrMediaInvalid, "媒体消息必须包含 key 或 url")
	}
	if p.URL != "" && !isHTTPURL(p.URL) && !strings.HasPrefix(p.URL, "memory://") {
		return errs.New(errs.ErrMediaInvalid, "url 必须是 http(s) 链接")
	}
	if len(p.Key) > maxKeyLen {
		return errs.New(errs.ErrMediaInvalid, "key 过长")
	}
	if utf8.RuneCountInString(p.Name) > maxNameLen {
		return errs.Newf(errs.ErrMediaInvalid, "name 不能超过 %d 个字符", maxNameLen)
	}
	if len(p.Mime) > maxMimeLen {
		return errs.New(errs.ErrMediaInvalid, "mime 过长")
	}
	if p.Size < 0 {
		return errs.New(errs.ErrMediaInvalid, "size 不能为负数")
	}
	return nil
}

// Encode 序列化为 JSON 字符串。
func (p *Payload) Encode() (string, error) {
	raw, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// Service 是媒体业务服务。
type Service struct {
	storage oss.Storage
	cfg     config.OSSConf
	now     func() time.Time
}

// New 创建媒体服务；storage 由 im 服务在启动时构建（minio 或 memory）。
func New(storage oss.Storage, cfg config.OSSConf) *Service {
	return &Service{storage: storage, cfg: cfg.WithDefaults(), now: time.Now}
}

// Storage 返回底层对象存储（观测/测试用）。
func (s *Service) Storage() oss.Storage { return s.storage }

// KeyPrefix 返回允许客户端引用的对象 key 前缀（不含结尾斜杠）。
func (s *Service) KeyPrefix() string { return s.cfg.KeyPrefix }

// MaxUploadBytes 返回单文件上传上限。
func (s *Service) MaxUploadBytes() int64 { return s.cfg.MaxUploadBytes }

// PresignExpire 返回签名 URL 有效期。
func (s *Service) PresignExpire() time.Duration {
	return time.Duration(s.cfg.PresignExpire) * time.Second
}

// ValidateKey 校验客户端引用的对象 key 是否在本服务允许的命名空间内。
func (s *Service) ValidateKey(key string) error {
	if len(key) > maxKeyLen {
		return errs.New(errs.ErrMediaInvalid, "key 过长")
	}
	prefix := s.cfg.KeyPrefix + "/"
	if !strings.HasPrefix(key, prefix) {
		return errs.Newf(errs.ErrMediaInvalid, "key 必须以 %s 开头", prefix)
	}
	return nil
}

// CheckObject 在配置开启 oss.validateKey 时校验对象是否存在。
func (s *Service) CheckObject(ctx context.Context, key string) error {
	if !s.cfg.ValidateKey || key == "" {
		return nil
	}
	if _, err := s.storage.Stat(ctx, key); err != nil {
		logx.Errorf("媒体对象不存在 key=%s: %v", key, err)
		return errs.New(errs.ErrMediaInvalid, "媒体对象不存在")
	}
	return nil
}

// Sign 为对象 key 生成带有效期的访问 URL，返回 URL 与过期时间（unix 秒）。
func (s *Service) Sign(ctx context.Context, key string) (string, int64, error) {
	if key == "" {
		return "", 0, errs.New(errs.ErrMediaInvalid, "key 不能为空")
	}
	if err := s.ValidateKey(key); err != nil {
		return "", 0, err
	}
	expiry := s.PresignExpire()
	url, err := s.storage.PresignGet(ctx, key, expiry)
	if err != nil {
		logx.Errorf("生成媒体 URL 失败 key=%s: %v", key, err)
		return "", 0, errs.New(errs.ErrMediaUnavailable, "生成媒体访问地址失败")
	}
	return url, s.now().Add(expiry).Unix(), nil
}

// Resolve 把媒体载荷转换为可下发/可持久化的 JSON（key 会重新签名出新鲜 URL）。
func (s *Service) Resolve(ctx context.Context, p *Payload) (string, error) {
	if p == nil {
		return "", errs.New(errs.ErrMediaInvalid, "媒体信息为空")
	}
	out := *p
	if out.Key != "" {
		url, _, err := s.Sign(ctx, out.Key)
		if err != nil {
			return "", err
		}
		out.URL = url
	}
	return out.Encode()
}

// Upload 代理上传文件到对象存储。
//
// 流程：大小校验 → MIME 探测 → 生成对象 key（im/<owner>/<yyyy>/<mm>/<uuid><ext>）→ 上传 → 生成签名 URL。
func (s *Service) Upload(ctx context.Context, owner, filename, declaredMime string, r io.Reader) (*Result, error) {
	limit := s.cfg.MaxUploadBytes
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		logx.Errorf("读取上传内容失败: %v", err)
		return nil, errs.New(errs.ErrMediaInvalid, "读取上传内容失败")
	}
	if len(data) == 0 {
		return nil, errs.New(errs.ErrMediaInvalid, "上传内容为空")
	}
	if int64(len(data)) > limit {
		return nil, errs.Newf(errs.ErrMediaInvalid, "文件超过上传上限（%d 字节）", limit)
	}
	contentType := detectContentType(declaredMime, data)
	msgType := GuessMsgType(contentType)
	name := sanitizeName(filename)
	ext := safeExt(name, contentType)
	key := fmt.Sprintf("%s/%s/%s/%s%s", s.cfg.KeyPrefix, sanitizeOwner(owner), s.now().Format("2006/01"), uuid.NewString(), ext)
	if err := s.storage.Put(ctx, key, bytes.NewReader(data), int64(len(data)), contentType); err != nil {
		logx.Errorf("上传媒体失败 key=%s: %v", key, err)
		return nil, errs.New(errs.ErrMediaUnavailable, "上传到对象存储失败")
	}
	url, expireAt, err := s.Sign(ctx, key)
	if err != nil {
		// 签名失败时清理已上传对象，避免产生孤儿文件。
		_ = s.storage.Delete(ctx, key)
		return nil, err
	}
	return &Result{
		Key:      key,
		URL:      url,
		Name:     name,
		Mime:     contentType,
		Size:     int64(len(data)),
		MsgType:  msgType,
		ExpireAt: expireAt,
	}, nil
}

// GuessMsgType 依据 MIME 推断消息类型。
func GuessMsgType(contentType string) int {
	switch {
	case strings.HasPrefix(contentType, "image/"):
		return protocol.MsgTypeImage
	case strings.HasPrefix(contentType, "audio/"):
		return protocol.MsgTypeVoice
	default:
		return protocol.MsgTypeFile
	}
}

// detectContentType 优先使用可信的声明类型，否则嗅探文件头。
func detectContentType(declared string, data []byte) string {
	if parsed, _, err := mime.ParseMediaType(strings.TrimSpace(declared)); err == nil &&
		parsed != "" && parsed != "application/octet-stream" {
		return parsed
	}
	sniff := data
	if len(sniff) > 512 {
		sniff = sniff[:512]
	}
	return http.DetectContentType(sniff)
}

// sanitizeName 清理文件名：去掉路径与控制字符并截断。
func sanitizeName(name string) string {
	base := filepath.Base(strings.ReplaceAll(strings.ReplaceAll(name, "\\", "/"), "\x00", ""))
	base = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f || r == '/' || r == '\\' || r == '"' {
			return -1
		}
		return r
	}, base)
	base = strings.TrimSpace(base)
	if base == "" || base == "." || base == ".." {
		return defaultName
	}
	runes := []rune(base)
	if len(runes) > maxNameLen {
		base = string(runes[:maxNameLen])
	}
	return base
}

// safeExt 提取安全的扩展名；文件名无扩展名时按 MIME 推断。
func safeExt(name, contentType string) string {
	ext := strings.ToLower(filepath.Ext(name))
	if validExt(ext) {
		return ext
	}
	if exts, err := mime.ExtensionsByType(contentType); err == nil {
		for _, candidate := range exts {
			if validExt(candidate) {
				return strings.ToLower(candidate)
			}
		}
	}
	return ""
}

// validExt 判断扩展名是否安全（. + 1~10 位字母数字）。
func validExt(ext string) bool {
	if len(ext) < 2 || len(ext) > 11 || ext[0] != '.' {
		return false
	}
	for _, r := range ext[1:] {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			continue
		}
		return false
	}
	return true
}

// sanitizeOwner 清理 owner（用户 UID）用于对象路径，防止路径注入。
func sanitizeOwner(owner string) string {
	if owner == "" {
		return "system"
	}
	var b strings.Builder
	for _, r := range owner {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
			b.WriteRune(r)
		}
		if b.Len() >= 64 {
			break
		}
	}
	if b.Len() == 0 {
		return "system"
	}
	return b.String()
}
