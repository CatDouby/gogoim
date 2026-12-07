// Package media 的单元测试：媒体 JSON 解析、上传代理、key 校验与 URL 生成。
package media

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"gogoim/internal/config"
	"gogoim/internal/errs"
	"gogoim/internal/oss"
	"gogoim/internal/protocol"
)

// newTestService 创建基于内存对象存储的媒体服务。
func newTestService(t *testing.T) *Service {
	t.Helper()
	return New(oss.NewMemory("gogoim"), config.OSSConf{
		Driver: "memory", Bucket: "gogoim", PresignExpire: 3600,
		MaxUploadBytes: 1024, KeyPrefix: "im", AutoCreateBucket: true,
	})
}

// pngBytes 返回一段最小的 PNG 文件头（用于 MIME 探测）。
func pngBytes() []byte {
	return []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d}
}

// TestParse 校验媒体 data 的解析规则。
func TestParse(t *testing.T) {
	p, err := Parse(`{"key":"im/u_a/2026/12/a.png","name":"a.png","size":12,"mime":"image/png"}`)
	if err != nil || p.Key == "" || p.Name != "a.png" || p.Size != 12 {
		t.Fatalf("解析媒体 JSON 失败: %v %+v", err, p)
	}
	p, err = Parse("https://example.com/a.png")
	if err != nil || p.URL != "https://example.com/a.png" {
		t.Fatalf("解析 URL 失败: %v %+v", err, p)
	}
	for _, bad := range []string{"", "not-media", "{}", `{"url":"ftp://x/a"}`, `{"key":"` + strings.Repeat("k", 600) + `"}`} {
		if _, err := Parse(bad); err == nil {
			t.Fatalf("非法数据应解析失败: %q", bad)
		}
	}
}

// TestEncodeRoundTrip 校验编码后可重新解析。
func TestEncodeRoundTrip(t *testing.T) {
	p := &Payload{Key: "im/a.png", Name: "a.png", Size: 1, Mime: "image/png"}
	encoded, err := p.Encode()
	if err != nil {
		t.Fatal(err)
	}
	back, err := Parse(encoded)
	if err != nil || back.Key != p.Key || back.Mime != p.Mime {
		t.Fatalf("往返失败: %v %+v", err, back)
	}
}

// TestGuessMsgType 校验消息类型推断。
func TestGuessMsgType(t *testing.T) {
	cases := map[string]int{
		"image/png":  protocol.MsgTypeImage,
		"audio/mpeg": protocol.MsgTypeVoice,
		"video/mp4":  protocol.MsgTypeFile,
		"text/plain": protocol.MsgTypeFile,
	}
	for mimeType, want := range cases {
		if got := GuessMsgType(mimeType); got != want {
			t.Fatalf("%s 期望 %d 实际 %d", mimeType, want, got)
		}
	}
}

// TestUpload 校验上传：对象 key 前缀、文件名清理、MIME 探测与签名 URL。
func TestUpload(t *testing.T) {
	ctx := context.Background()
	s := newTestService(t)
	res, err := s.Upload(ctx, "u_abc", "../../evil.png", "", bytes.NewReader(pngBytes()))
	if err != nil {
		t.Fatalf("上传失败: %v", err)
	}
	if !strings.HasPrefix(res.Key, "im/u_abc/") || !strings.HasSuffix(res.Key, ".png") {
		t.Fatalf("对象 key 不符: %s", res.Key)
	}
	if res.Name != "evil.png" {
		t.Fatalf("文件名应去掉路径: %s", res.Name)
	}
	if res.Mime != "image/png" || res.MsgType != protocol.MsgTypeImage {
		t.Fatalf("MIME/类型探测不符: %+v", res)
	}
	if res.URL == "" || !strings.Contains(res.URL, res.Key) {
		t.Fatalf("签名 URL 不符: %s", res.URL)
	}
	if _, err := s.Storage().Stat(ctx, res.Key); err != nil {
		t.Fatalf("对象应已写入: %v", err)
	}
}

// TestUploadLimits 校验大小上限与空内容。
func TestUploadLimits(t *testing.T) {
	ctx := context.Background()
	s := newTestService(t)
	s.cfg.MaxUploadBytes = 4
	if _, err := s.Upload(ctx, "u_a", "big.bin", "application/octet-stream", bytes.NewReader([]byte("12345"))); errs.From(err).Code != errs.ErrMediaInvalid {
		t.Fatalf("超过上限应返回 ErrMediaInvalid: %v", err)
	}
	if _, err := s.Upload(ctx, "u_a", "empty.bin", "", bytes.NewReader(nil)); errs.From(err).Code != errs.ErrMediaInvalid {
		t.Fatalf("空内容应返回 ErrMediaInvalid: %v", err)
	}
}

// TestKeyValidation 校验 key 前缀与对象存在性策略。
func TestKeyValidation(t *testing.T) {
	ctx := context.Background()
	s := newTestService(t)
	if err := s.ValidateKey("evil/a.png"); err == nil {
		t.Fatal("非前缀 key 应被拒绝")
	}
	if err := s.ValidateKey("im/u_a/a.png"); err != nil {
		t.Fatalf("合法 key 不应报错: %v", err)
	}
	if _, _, err := s.Sign(ctx, "evil/a.png"); errs.From(err).Code != errs.ErrMediaInvalid {
		t.Fatalf("签名非法 key 应返回 ErrMediaInvalid: %v", err)
	}
	// 未开启 validateKey 时 CheckObject 直接通过。
	if err := s.CheckObject(ctx, "im/u_a/not-exist.png"); err != nil {
		t.Fatalf("未开启校验时不应报错: %v", err)
	}
}

// TestResolveExternalURL 校验外部 URL 原样保留。
func TestResolveExternalURL(t *testing.T) {
	ctx := context.Background()
	s := newTestService(t)
	encoded, err := s.Resolve(ctx, &Payload{URL: "https://example.com/a.png"})
	if err != nil {
		t.Fatalf("解析外部 URL 失败: %v", err)
	}
	p, err := Parse(encoded)
	if err != nil || p.URL != "https://example.com/a.png" {
		t.Fatalf("外部 URL 不应被改写: %v %+v", err, p)
	}
}

// TestResolveMissingObject 校验对象不存在时签名失败并返回对象存储错误。
func TestResolveMissingObject(t *testing.T) {
	ctx := context.Background()
	s := newTestService(t)
	if _, err := s.Resolve(ctx, &Payload{Key: "im/u_a/missing.png"}); err == nil {
		t.Fatal("不存在的对象应签名失败")
	}
}

// TestValidatePayload 校验媒体字段校验。
func TestValidatePayload(t *testing.T) {
	if err := (&Payload{}).Validate(); err == nil {
		t.Fatal("无 key/url 应校验失败")
	}
	if err := (&Payload{URL: "https://x/a.png", Size: -1}).Validate(); err == nil {
		t.Fatal("负数 size 应校验失败")
	}
	if err := (&Payload{Key: "im/a.png"}).Validate(); err != nil {
		t.Fatalf("合法载荷不应报错: %v", err)
	}
}

// errIs 判断错误码，辅助断言。
func errIs(err error, code errs.Code) bool {
	var e *errs.Error
	return errors.As(err, &e) && e.Code == code
}
