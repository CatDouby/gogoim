// Package oss 的单元测试：内存驱动行为、minio 客户端构造与签名 URL（不依赖网络）。
package oss

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"gogoim/internal/config"
)

// TestMemoryStorage 校验内存驱动的上传、查询、签名与删除。
func TestMemoryStorage(t *testing.T) {
	ctx := context.Background()
	s := NewMemory("gogoim")
	data := []byte("hello")
	if err := s.Put(ctx, "im/u_a/a.txt", bytes.NewReader(data), int64(len(data)), "text/plain"); err != nil {
		t.Fatalf("上传失败: %v", err)
	}
	info, err := s.Stat(ctx, "im/u_a/a.txt")
	if err != nil || info.Size != int64(len(data)) || info.ContentType != "text/plain" {
		t.Fatalf("查询对象失败: %v %+v", err, info)
	}
	url, err := s.PresignGet(ctx, "im/u_a/a.txt", time.Hour)
	if err != nil || !strings.Contains(url, "gogoim/im/u_a/a.txt") {
		t.Fatalf("签名 URL 不符: %v %s", err, url)
	}
	if _, err := s.PresignGet(ctx, "im/u_a/missing.txt", time.Hour); err == nil {
		t.Fatal("不存在的对象应签名失败")
	}
	if err := s.Delete(ctx, "im/u_a/a.txt"); err != nil {
		t.Fatalf("删除失败: %v", err)
	}
	if _, err := s.Stat(ctx, "im/u_a/a.txt"); err == nil {
		t.Fatal("删除后对象应不存在")
	}
}

// TestPutSizeMismatch 校验大小不符时拒绝写入。
func TestPutSizeMismatch(t *testing.T) {
	s := NewMemory("gogoim")
	if err := s.Put(context.Background(), "k", bytes.NewReader([]byte("abc")), 2, "text/plain"); err == nil {
		t.Fatal("大小不符应报错")
	}
}

// TestNewFactory 校验工厂：minio 配置校验、未知驱动报错。
func TestNewFactory(t *testing.T) {
	if _, err := New(config.OSSConf{Driver: "unknown"}); err == nil {
		t.Fatal("未知驱动应报错")
	}
	if _, err := New(config.OSSConf{Driver: "minio"}); err == nil {
		t.Fatal("minio 缺少 endpoint/凭证应报错")
	}
	storage, err := New(config.OSSConf{Driver: "memory", Bucket: "b"})
	if err != nil || storage.Driver() != DriverMemory {
		t.Fatalf("memory 驱动创建失败: %v %v", err, storage)
	}
}

// TestMinioPresign 校验 minio 客户端构造与离线签名 URL（不访问网络）。
func TestMinioPresign(t *testing.T) {
	storage, err := New(config.OSSConf{
		Driver: "minio", Endpoint: "http://127.0.0.1:7000", Bucket: "gogoim",
		AccessKey: "ak", SecretKey: "sk", PresignExpire: 600, AutoCreateBucket: true,
	})
	if err != nil {
		t.Fatalf("创建 minio 存储失败: %v", err)
	}
	if storage.Driver() != DriverMinio {
		t.Fatalf("驱动不符: %s", storage.Driver())
	}
	url, err := storage.PresignGet(context.Background(), "im/u_a/a.png", time.Minute)
	if err != nil {
		t.Fatalf("生成签名 URL 失败: %v", err)
	}
	if !strings.Contains(url, "127.0.0.1:7000") || !strings.Contains(url, "/gogoim/im/u_a/a.png") ||
		!strings.Contains(url, "X-Amz-Signature") {
		t.Fatalf("签名 URL 格式不符: %s", url)
	}
}

// TestMinioPublicEndpoint 校验对外地址用于签名（容器部署场景）。
func TestMinioPublicEndpoint(t *testing.T) {
	storage, err := New(config.OSSConf{
		Driver: "minio", Endpoint: "http://minio:9000", PublicEndpoint: "http://127.0.0.1:9000",
		Bucket: "gogoim", AccessKey: "ak", SecretKey: "sk",
	})
	if err != nil {
		t.Fatalf("创建 minio 存储失败: %v", err)
	}
	url, err := storage.PresignGet(context.Background(), "im/a.png", time.Minute)
	if err != nil {
		t.Fatalf("签名失败: %v", err)
	}
	if !strings.Contains(url, "127.0.0.1:9000") {
		t.Fatalf("签名 URL 应使用 publicEndpoint: %s", url)
	}
}
