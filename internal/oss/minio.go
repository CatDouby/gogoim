// 本文件实现基于 minio-go 的对象存储驱动（S3 兼容）。
package oss

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"gogoim/internal/config"
)

// minioStorage 是 minio 对象存储实现。
//
// 并发控制：mu 保护 bucketReady 惰性初始化标记（首次 Put 时确保 bucket 存在），
// 真正的网络调用不持锁。
type minioStorage struct {
	bucket        string
	region        string
	autoCreate    bool
	client        *minio.Client
	presignClient *minio.Client

	mu          sync.Mutex
	bucketReady bool
}

// splitEndpoint 解析 endpoint 的 host 与是否使用 https。
func splitEndpoint(endpoint string, useSSL bool) (host string, secure bool) {
	trimmed := strings.TrimSpace(endpoint)
	if strings.Contains(trimmed, "://") {
		u, err := url.Parse(trimmed)
		if err == nil && u.Host != "" {
			return u.Host, u.Scheme == "https"
		}
		return strings.TrimPrefix(strings.TrimPrefix(trimmed, "https://"), "http://"), useSSL
	}
	return trimmed, useSSL
}

// newMinioStorage 创建 minio 存储客户端（构造过程不访问网络）。
func newMinioStorage(cfg config.OSSConf) (Storage, error) {
	host, secure := splitEndpoint(cfg.Endpoint, cfg.UseSSL)
	if host == "" || cfg.AccessKey == "" || cfg.SecretKey == "" {
		return nil, fmt.Errorf("oss 配置不完整：需要 endpoint/accessKey/secretKey（driver=minio）")
	}
	opts := &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure: secure,
		Region: cfg.Region,
	}
	client, err := minio.New(host, opts)
	if err != nil {
		return nil, fmt.Errorf("创建 minio 客户端失败: %w", err)
	}
	presignClient := client
	if cfg.PublicEndpoint != "" {
		publicHost, publicSecure := splitEndpoint(cfg.PublicEndpoint, cfg.UseSSL)
		if publicHost != "" && publicHost != host {
			pc, pErr := minio.New(publicHost, &minio.Options{
				Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
				Secure: publicSecure,
				Region: cfg.Region,
			})
			if pErr != nil {
				return nil, fmt.Errorf("创建 minio 对外地址客户端失败: %w", pErr)
			}
			presignClient = pc
		}
	}
	return &minioStorage{
		bucket:        cfg.Bucket,
		region:        cfg.Region,
		autoCreate:    cfg.AutoCreateBucket,
		client:        client,
		presignClient: presignClient,
	}, nil
}

// Driver 返回驱动名称。
func (m *minioStorage) Driver() string { return DriverMinio }

// ensureBucket 惰性确保 bucket 存在（首次上传时执行一次）。
func (m *minioStorage) ensureBucket(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.bucketReady {
		return nil
	}
	exists, err := m.client.BucketExists(ctx, m.bucket)
	if err != nil {
		return fmt.Errorf("检查 bucket %s 失败: %w", m.bucket, err)
	}
	if !exists {
		if !m.autoCreate {
			return fmt.Errorf("bucket %s 不存在且未开启 oss.autoCreateBucket", m.bucket)
		}
		if err := m.client.MakeBucket(ctx, m.bucket, minio.MakeBucketOptions{Region: m.region}); err != nil {
			// 并发场景下可能已被其它实例创建，二次确认后视为成功。
			again, checkErr := m.client.BucketExists(ctx, m.bucket)
			if checkErr != nil || !again {
				return fmt.Errorf("创建 bucket %s 失败: %w", m.bucket, err)
			}
		}
	}
	m.bucketReady = true
	return nil
}

// Put 上传对象（首次调用会自动创建 bucket）。
func (m *minioStorage) Put(ctx context.Context, key string, r io.Reader, size int64, contentType string) error {
	if err := m.ensureBucket(ctx); err != nil {
		return err
	}
	_, err := m.client.PutObject(ctx, m.bucket, key, r, size, minio.PutObjectOptions{ContentType: contentType})
	if err != nil {
		return fmt.Errorf("上传对象 %s 失败: %w", key, err)
	}
	return nil
}

// Stat 查询对象元信息。
func (m *minioStorage) Stat(ctx context.Context, key string) (*ObjectInfo, error) {
	info, err := m.client.StatObject(ctx, m.bucket, key, minio.StatObjectOptions{})
	if err != nil {
		return nil, fmt.Errorf("查询对象 %s 失败: %w", key, err)
	}
	return &ObjectInfo{Key: key, Size: info.Size, ContentType: info.ContentType}, nil
}

// PresignGet 生成带有效期的下载 URL（使用对外地址客户端，不访问网络）。
func (m *minioStorage) PresignGet(ctx context.Context, key string, expiry time.Duration) (string, error) {
	u, err := m.presignClient.PresignedGetObject(ctx, m.bucket, key, expiry, nil)
	if err != nil {
		return "", fmt.Errorf("生成 %s 的签名 URL 失败: %w", key, err)
	}
	return u.String(), nil
}

// Delete 删除对象。
func (m *minioStorage) Delete(ctx context.Context, key string) error {
	if err := m.client.RemoveObject(ctx, m.bucket, key, minio.RemoveObjectOptions{}); err != nil {
		return fmt.Errorf("删除对象 %s 失败: %w", key, err)
	}
	return nil
}

// Close 释放资源（minio-go 客户端无需显式关闭）。
func (m *minioStorage) Close() error { return nil }
