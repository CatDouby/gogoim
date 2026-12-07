// Package queue 定义消息队列抽象与多种驱动实现。
//
// 需求要求：群消息队列先用内存 slice 实现，但接口要预留替换为 Redis/Kafka 的可能；
// 若用 Redis 做队列，使用 Stream + ack。因此这里提供统一 Queue 接口：
//   - memory：默认实现，单进程内存切片，满时丢弃最旧消息；
//   - redisstream：Redis Stream + 消费组 + XACK（重投递用 XPENDING/XCLAIM，兼容 Redis 5）；
//   - kafka：预留驱动，当前明确返回不支持错误（需求仅要求预留接口）。
package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// 队列错误。
var (
	// ErrEmpty 表示队列当前没有可消费的消息（阻塞等待超时或无数据）。
	ErrEmpty = errors.New("队列为空")
	// ErrClosed 表示队列已关闭。
	ErrClosed = errors.New("队列已关闭")
	// ErrUnsupported 表示驱动未实现。
	ErrUnsupported = errors.New("不支持的队列驱动")
)

// 驱动名称。
const (
	DriverMemory = "memory"
	DriverRedis  = "redis"
	DriverKafka  = "kafka"
)

// Item 是队列中的一条消息。
type Item struct {
	ID      string // 驱动侧 ID（内存驱动为自增序号，Redis 为 stream ID）
	Key     string // 队列 key（群 key 或私聊分片 key）
	Payload []byte // 业务负载 JSON
	Attempt int    // 已尝试次数（由驱动在重投递时维护，内存驱动使用）
}

// Queue 是消息队列抽象。
//
// 语义说明：
//   - Push 入队，返回驱动侧消息 ID；
//   - Pop 取出一条消息；无数据时按 wait 阻塞，超时返回 ErrEmpty；
//   - Ack 确认消费成功；内存驱动在 Pop 时即移除，Ack 为空操作；
//   - Nack 表示消费失败，驱动应尽快重投（内存放回队首，Redis XACK 后重新 XADD）；
//   - Len 返回当前待消费数量（Redis 为 XLEN）。
type Queue interface {
	// Name 返回驱动名称。
	Name() string
	// Push 入队。
	Push(ctx context.Context, key string, payload []byte) (string, error)
	// Pop 取出一条消息。
	Pop(ctx context.Context, key string, wait time.Duration) (*Item, error)
	// Ack 确认消息消费完成。
	Ack(ctx context.Context, key string, item *Item) error
	// Nack 拒绝消息并触发重投。
	Nack(ctx context.Context, key string, item *Item) error
	// Len 返回队列长度。
	Len(ctx context.Context, key string) (int, error)
	// Close 释放驱动资源（不负责关闭外部传入的 Redis 客户端）。
	Close() error
}

// Options 是队列工厂参数。
type Options struct {
	Driver         string                // memory/redis/kafka
	MaxPerKey      int                   // 单 key 上限（内存驱动满时丢最旧；Redis 用 MAXLEN ~）
	Redis          redis.UniversalClient // redis 驱动使用
	StreamGroup    string                // Redis 消费组名
	StreamConsumer string                // Redis 消费者名
	ClaimMinIdle   time.Duration         // Redis pending 重认领的最小空闲时间
}

// New 依据驱动名称创建队列。
func New(opts Options) (Queue, error) {
	switch opts.Driver {
	case "", DriverMemory:
		return newMemoryQueue(opts.MaxPerKey), nil
	case DriverRedis:
		if opts.Redis == nil {
			return nil, fmt.Errorf("redis 队列驱动需要 Redis 客户端")
		}
		return newStreamQueue(opts), nil
	case DriverKafka:
		return nil, fmt.Errorf("%w: kafka 驱动未实现，请使用 memory 或 redis", ErrUnsupported)
	default:
		return nil, fmt.Errorf("%w: %s", ErrUnsupported, opts.Driver)
	}
}
