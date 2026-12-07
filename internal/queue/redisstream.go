// Redis Stream 队列驱动：Stream + 消费组 + XACK；重投递使用 XPENDING/XCLAIM（兼容 Redis 5.0，
// 不使用 6.2+ 才提供的 XAUTOCLAIM）。
package queue

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// streamQueue 是 Redis Stream 队列实现。
//
// 并发控制：ensureMu 只保护"消费组是否已创建"的标记表，粒度是创建标记集合；
// 实际的 Redis 调用不持本地锁（由 Redis 保证原子性）。
type streamQueue struct {
	cli      redis.UniversalClient
	group    string
	consumer string
	max      int
	minIdle  time.Duration

	ensureMu sync.Mutex
	ready    map[string]bool
}

// newStreamQueue 创建 Redis Stream 队列。
func newStreamQueue(opts Options) *streamQueue {
	group := opts.StreamGroup
	if group == "" {
		group = "imworkers"
	}
	consumer := opts.StreamConsumer
	if consumer == "" {
		consumer = "im-consumer"
	}
	minIdle := opts.ClaimMinIdle
	if minIdle <= 0 {
		minIdle = 30 * time.Second
	}
	return &streamQueue{
		cli:      opts.Redis,
		group:    group,
		consumer: consumer,
		max:      opts.MaxPerKey,
		minIdle:  minIdle,
		ready:    make(map[string]bool),
	}
}

// Name 返回驱动名称。
func (q *streamQueue) Name() string { return DriverRedis }

// ensureGroup 保证消费组存在（MKSTREAM 允许队列 key 尚不存在）。
func (q *streamQueue) ensureGroup(ctx context.Context, key string) error {
	q.ensureMu.Lock()
	if q.ready[key] {
		q.ensureMu.Unlock()
		return nil
	}
	q.ensureMu.Unlock()
	err := q.cli.XGroupCreateMkStream(ctx, key, q.group, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	q.ensureMu.Lock()
	q.ready[key] = true
	q.ensureMu.Unlock()
	return nil
}

// Push 写入 Stream；超过上限时按近似 MAXLEN 截断最旧消息。
func (q *streamQueue) Push(ctx context.Context, key string, payload []byte) (string, error) {
	if err := q.ensureGroup(ctx, key); err != nil {
		return "", err
	}
	args := &redis.XAddArgs{Stream: key, Values: map[string]any{"p": string(payload)}}
	if q.max > 0 {
		args.MaxLen = int64(q.max)
		args.Approx = true
	}
	return q.cli.XAdd(ctx, args).Result()
}

// Pop 以消费组方式读取一条新消息；没有新消息时尝试认领超时未确认的消息。
func (q *streamQueue) Pop(ctx context.Context, key string, wait time.Duration) (*Item, error) {
	if err := q.ensureGroup(ctx, key); err != nil {
		return nil, err
	}
	block := wait
	if block < time.Millisecond {
		block = time.Millisecond
	}
	res, err := q.cli.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    q.group,
		Consumer: q.consumer,
		Streams:  []string{key, ">"},
		Count:    1,
		Block:    block,
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return q.claim(ctx, key)
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return nil, ErrEmpty
		}
		return nil, err
	}
	if len(res) == 0 || len(res[0].Messages) == 0 {
		return q.claim(ctx, key)
	}
	return itemFromMessage(key, res[0].Messages[0])
}

// itemFromMessage 把 Redis Stream 消息转换为 Item。
func itemFromMessage(key string, msg redis.XMessage) (*Item, error) {
	raw, ok := msg.Values["p"].(string)
	if !ok {
		return nil, errors.New("redis stream 消息缺少 p 字段")
	}
	return &Item{ID: msg.ID, Key: key, Payload: []byte(raw)}, nil
}

// claim 认领空闲超过 minIdle 的 pending 消息（崩溃恢复/重试）。
func (q *streamQueue) claim(ctx context.Context, key string) (*Item, error) {
	pending, err := q.cli.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: key,
		Group:  q.group,
		Start:  "-",
		End:    "+",
		Count:  10,
	}).Result()
	if err != nil || len(pending) == 0 {
		return nil, ErrEmpty
	}
	ids := make([]string, 0, len(pending))
	for _, p := range pending {
		if p.Idle < q.minIdle {
			continue
		}
		ids = append(ids, p.ID)
	}
	if len(ids) == 0 {
		return nil, ErrEmpty
	}
	msgs, err := q.cli.XClaim(ctx, &redis.XClaimArgs{
		Stream:   key,
		Group:    q.group,
		Consumer: q.consumer,
		MinIdle:  0,
		Messages: ids,
	}).Result()
	if err != nil || len(msgs) == 0 {
		return nil, ErrEmpty
	}
	return itemFromMessage(key, msgs[0])
}

// Ack 确认消息消费完成。
func (q *streamQueue) Ack(ctx context.Context, key string, item *Item) error {
	if item == nil {
		return nil
	}
	return q.cli.XAck(ctx, key, q.group, item.ID).Err()
}

// Nack 确认后重新入队，让消息尽快重试（避免 pending 长期滞留）。
func (q *streamQueue) Nack(ctx context.Context, key string, item *Item) error {
	if item == nil {
		return nil
	}
	if err := q.cli.XAck(ctx, key, q.group, item.ID).Err(); err != nil {
		return err
	}
	item.Attempt++
	_, err := q.Push(ctx, key, item.Payload)
	return err
}

// Len 返回 Stream 长度。
func (q *streamQueue) Len(ctx context.Context, key string) (int, error) {
	n, err := q.cli.XLen(ctx, key).Result()
	return int(n), err
}

// Close 释放本地状态；外部传入的 Redis 客户端由调用方关闭。
func (q *streamQueue) Close() error { return nil }
