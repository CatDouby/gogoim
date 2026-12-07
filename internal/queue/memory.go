// 内存队列驱动：每个 key 一个带容量上限的切片，满时丢弃最旧消息。
package queue

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
)

// memoryQueue 是内存队列实现。
//
// 并发控制：
//   - memoryQueue.mu 是"注册表级"读写锁，只保护 key -> 队列的映射；
//   - memList.mu 是"单队列级"锁，不同群/分片之间互不阻塞；
//   - 等待方通过 memList.notify（容量 1 的 channel）被唤醒，不在持锁状态下等待。
type memoryQueue struct {
	mu     sync.RWMutex
	lists  map[string]*memList
	max    int
	seq    atomic.Uint64
	closed atomic.Bool
}

// memList 是单个队列的切片与唤醒信号。
type memList struct {
	mu     sync.Mutex
	items  []*Item
	notify chan struct{}
}

// newMemoryQueue 创建内存队列，max 为单队列上限（<=0 表示不限制）。
func newMemoryQueue(max int) *memoryQueue {
	return &memoryQueue{lists: make(map[string]*memList), max: max}
}

// Name 返回驱动名称。
func (q *memoryQueue) Name() string { return DriverMemory }

// list 获取（必要时创建）指定 key 的队列。
func (q *memoryQueue) list(key string) *memList {
	q.mu.RLock()
	l := q.lists[key]
	q.mu.RUnlock()
	if l != nil {
		return l
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if l = q.lists[key]; l != nil {
		return l
	}
	l = &memList{notify: make(chan struct{}, 1)}
	q.lists[key] = l
	return l
}

// signal 非阻塞唤醒等待者。
func (l *memList) signal() {
	select {
	case l.notify <- struct{}{}:
	default:
	}
}

// Push 入队；队列满时丢弃最旧消息并记录错误日志。
func (q *memoryQueue) Push(ctx context.Context, key string, payload []byte) (string, error) {
	if q.closed.Load() {
		return "", ErrClosed
	}
	l := q.list(key)
	l.mu.Lock()
	if q.max > 0 && len(l.items) >= q.max {
		dropped := l.items[0]
		l.items[0] = nil
		l.items = l.items[1:]
		logx.Errorf("内存队列 %s 已达上限 %d，丢弃最旧消息 id=%s", key, q.max, dropped.ID)
	}
	id := strconv.FormatUint(q.seq.Add(1), 10)
	l.items = append(l.items, &Item{ID: id, Key: key, Payload: payload})
	l.mu.Unlock()
	l.signal()
	return id, nil
}

// Pop 取出一条消息；wait<=0 时非阻塞，超时返回 ErrEmpty。
func (q *memoryQueue) Pop(ctx context.Context, key string, wait time.Duration) (*Item, error) {
	if q.closed.Load() {
		return nil, ErrClosed
	}
	l := q.list(key)
	if wait <= 0 {
		if item := l.take(); item != nil {
			return item, nil
		}
		return nil, ErrEmpty
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for {
		if item := l.take(); item != nil {
			return item, nil
		}
		select {
		case <-l.notify:
		case <-timer.C:
			if item := l.take(); item != nil {
				return item, nil
			}
			return nil, ErrEmpty
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// take 尝试从队首取出一条消息。
func (l *memList) take() *Item {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.items) == 0 {
		return nil
	}
	item := l.items[0]
	l.items[0] = nil
	l.items = l.items[1:]
	return item
}

// Ack 内存驱动的消息在 Pop 时已出队，Ack 为空操作。
func (q *memoryQueue) Ack(ctx context.Context, key string, item *Item) error { return nil }

// Nack 把消息放回队首以便尽快重试。
func (q *memoryQueue) Nack(ctx context.Context, key string, item *Item) error {
	if q.closed.Load() {
		return ErrClosed
	}
	l := q.list(key)
	item.Attempt++
	l.mu.Lock()
	l.items = append([]*Item{item}, l.items...)
	l.mu.Unlock()
	l.signal()
	return nil
}

// Len 返回队列当前长度。
func (q *memoryQueue) Len(ctx context.Context, key string) (int, error) {
	l := q.list(key)
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.items), nil
}

// Close 标记队列关闭并唤醒所有等待者。
func (q *memoryQueue) Close() error {
	q.closed.Store(true)
	q.mu.RLock()
	defer q.mu.RUnlock()
	for _, l := range q.lists {
		l.signal()
	}
	return nil
}
