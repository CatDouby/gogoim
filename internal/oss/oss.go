// Package oss 提供对象存储（图片/语音/文件消息）的统一抽象。
//
// 默认驱动为 minio（S3 兼容），另提供 memory 驱动用于单元测试与无对象存储的开发环境。
// 设计要点：
//   - Put 由服务端代理上传（客户端把文件交给 im API），避免把存储凭证暴露给客户端；
//   - 媒体消息只持久化对象 key，读取/下发时再生成带有效期的签名 URL，避免 URL 过期失效；
//   - 客户端不可直接指定任意 bucket 内对象：只允许引用配置的 keyPrefix 前缀下的对象。
//
// 并发控制：本包不持有跨请求的共享可变状态（memory 驱动内部用互斥锁保护 map）。
package oss

import (
	"context"
	"fmt"
	"io"
	"time"

	"gogoim/internal/config"
)

// 驱动名称。
const (
	DriverMinio  = "minio"
	DriverMemory = "memory"
)

// ObjectInfo 描述一个已存储对象。
type ObjectInfo struct {
	Key         string // 对象 key
	Size        int64  // 字节数
	ContentType string // MIME 类型
}

// Storage 是对象存储抽象。
type Storage interface {
	// Driver 返回驱动名称。
	Driver() string
	// Put 上传对象；size 必须为真实字节数。
	Put(ctx context.Context, key string, r io.Reader, size int64, contentType string) error
	// Stat 查询对象元信息；不存在时返回错误。
	Stat(ctx context.Context, key string) (*ObjectInfo, error)
	// PresignGet 生成带有效期的下载 URL（不访问网络）。
	PresignGet(ctx context.Context, key string, expiry time.Duration) (string, error)
	// Delete 删除对象（用于失败清理）。
	Delete(ctx context.Context, key string) error
	// Close 释放底层资源。
	Close() error
}

// New 依据配置创建对象存储客户端。
func New(cfg config.OSSConf) (Storage, error) {
	o := cfg.WithDefaults()
	switch o.Driver {
	case DriverMinio:
		return newMinioStorage(o)
	case DriverMemory:
		return newMemoryStorage(o.Bucket), nil
	default:
		return nil, fmt.Errorf("不支持的 oss.driver: %q（支持 minio/memory）", o.Driver)
	}
}

// NewMemory 创建内存存储（测试便捷入口）。
func NewMemory(bucket string) Storage {
	if bucket == "" {
		bucket = "gogoim"
	}
	return newMemoryStorage(bucket)
}
