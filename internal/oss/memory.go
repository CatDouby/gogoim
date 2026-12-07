// 本文件实现内存对象存储驱动（测试与无对象存储的开发环境使用）。
package oss

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"
)

// memoryObject 是内存中的一个对象。
type memoryObject struct {
	data        []byte
	contentType string
}

// memoryStorage 是内存对象存储。
//
// 并发控制：一把互斥锁保护 objects map；仅在单测/dev 使用，生产应使用 minio。
type memoryStorage struct {
	mu      sync.RWMutex
	bucket  string
	objects map[string]memoryObject
}

// newMemoryStorage 创建内存存储。
func newMemoryStorage(bucket string) *memoryStorage {
	return &memoryStorage{bucket: bucket, objects: make(map[string]memoryObject)}
}

// Driver 返回驱动名称。
func (m *memoryStorage) Driver() string { return DriverMemory }

// Put 写入对象；读取失败或数据为空返回错误。
func (m *memoryStorage) Put(ctx context.Context, key string, r io.Reader, size int64, contentType string) error {
	if key == "" {
		return fmt.Errorf("对象 key 不能为空")
	}
	data, err := io.ReadAll(io.LimitReader(r, size+1))
	if err != nil {
		return fmt.Errorf("读取对象内容失败: %w", err)
	}
	if int64(len(data)) != size {
		return fmt.Errorf("对象大小不符: 期望 %d 实际 %d", size, len(data))
	}
	m.mu.Lock()
	m.objects[key] = memoryObject{data: data, contentType: contentType}
	m.mu.Unlock()
	return nil
}

// Stat 查询对象元信息。
func (m *memoryStorage) Stat(ctx context.Context, key string) (*ObjectInfo, error) {
	m.mu.RLock()
	obj, ok := m.objects[key]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("对象不存在: %s", key)
	}
	return &ObjectInfo{Key: key, Size: int64(len(obj.data)), ContentType: obj.contentType}, nil
}

// PresignGet 返回内存 URL（仅用于测试断言 URL 已生成）。
func (m *memoryStorage) PresignGet(ctx context.Context, key string, expiry time.Duration) (string, error) {
	m.mu.RLock()
	_, ok := m.objects[key]
	m.mu.RUnlock()
	if !ok {
		return "", fmt.Errorf("对象不存在: %s", key)
	}
	return fmt.Sprintf("memory://%s/%s?expires=%d", m.bucket, key, time.Now().Add(expiry).Unix()), nil
}

// Delete 删除对象。
func (m *memoryStorage) Delete(ctx context.Context, key string) error {
	m.mu.Lock()
	delete(m.objects, key)
	m.mu.Unlock()
	return nil
}

// Close 释放资源（内存驱动无资源）。
func (m *memoryStorage) Close() error { return nil }
