// Package queue 的单元测试：内存驱动语义、Redis Stream 驱动（miniredis）与工厂错误。
package queue

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// TestFactory 校验驱动工厂的选择与错误。
func TestFactory(t *testing.T) {
	q, err := New(Options{Driver: ""})
	if err != nil || q.Name() != DriverMemory {
		t.Fatalf("空驱动应默认 memory: %v %v", err, q)
	}
	if _, err := New(Options{Driver: DriverKafka}); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("kafka 应返回 ErrUnsupported: %v", err)
	}
	if _, err := New(Options{Driver: "unknown"}); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("未知驱动应返回 ErrUnsupported: %v", err)
	}
	if _, err := New(Options{Driver: DriverRedis}); err == nil {
		t.Fatal("redis 驱动缺少客户端应报错")
	}
}

// TestMemoryFIFO 校验内存队列先进先出与 Len。
func TestMemoryFIFO(t *testing.T) {
	ctx := context.Background()
	q, err := New(Options{Driver: DriverMemory, MaxPerKey: 10})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	for _, payload := range []string{"a", "b", "c"} {
		if _, err := q.Push(ctx, "k", []byte(payload)); err != nil {
			t.Fatalf("入队失败: %v", err)
		}
	}
	if n, _ := q.Len(ctx, "k"); n != 3 {
		t.Fatalf("长度应为 3: %d", n)
	}
	for _, want := range []string{"a", "b", "c"} {
		item, err := q.Pop(ctx, "k", 0)
		if err != nil {
			t.Fatalf("出队失败: %v", err)
		}
		if string(item.Payload) != want {
			t.Fatalf("期望 %s 实际 %s", want, item.Payload)
		}
		if err := q.Ack(ctx, "k", item); err != nil {
			t.Fatalf("Ack 失败: %v", err)
		}
	}
	if _, err := q.Pop(ctx, "k", 0); !errors.Is(err, ErrEmpty) {
		t.Fatalf("空队列应返回 ErrEmpty: %v", err)
	}
}

// TestMemoryDropOldest 校验超过容量时丢弃最旧消息。
func TestMemoryDropOldest(t *testing.T) {
	ctx := context.Background()
	q, err := New(Options{Driver: DriverMemory, MaxPerKey: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	for _, payload := range []string{"old", "mid", "new"} {
		if _, err := q.Push(ctx, "k", []byte(payload)); err != nil {
			t.Fatal(err)
		}
	}
	item, err := q.Pop(ctx, "k", 0)
	if err != nil || string(item.Payload) != "mid" {
		t.Fatalf("最旧消息应被丢弃: %v %+v", err, item)
	}
}

// TestMemoryPopWait 校验阻塞等待超时与后续入队唤醒。
func TestMemoryPopWait(t *testing.T) {
	ctx := context.Background()
	q, err := New(Options{Driver: DriverMemory})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	start := time.Now()
	if _, err := q.Pop(ctx, "k", 30*time.Millisecond); !errors.Is(err, ErrEmpty) {
		t.Fatalf("等待超时应返回 ErrEmpty: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 25*time.Millisecond {
		t.Fatalf("应至少等待 25ms，实际 %v", elapsed)
	}
	go func() {
		time.Sleep(10 * time.Millisecond)
		_, _ = q.Push(ctx, "k", []byte("wake"))
	}()
	item, err := q.Pop(ctx, "k", time.Second)
	if err != nil || string(item.Payload) != "wake" {
		t.Fatalf("应被入队唤醒: %v %+v", err, item)
	}
}

// TestMemoryNackAndClose 校验 Nack 重入队与关闭后拒绝新任务。
func TestMemoryNackAndClose(t *testing.T) {
	ctx := context.Background()
	q, err := New(Options{Driver: DriverMemory})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.Push(ctx, "k", []byte("x")); err != nil {
		t.Fatal(err)
	}
	item, _ := q.Pop(ctx, "k", 0)
	if err := q.Nack(ctx, "k", item); err != nil {
		t.Fatalf("Nack 失败: %v", err)
	}
	again, err := q.Pop(ctx, "k", 0)
	if err != nil || again.Attempt != 1 {
		t.Fatalf("Nack 后应重试并累加 Attempt: %v %+v", err, again)
	}
	if err := q.Close(); err != nil {
		t.Fatalf("关闭失败: %v", err)
	}
	if _, err := q.Push(ctx, "k", []byte("y")); !errors.Is(err, ErrClosed) {
		t.Fatalf("关闭后入队应 ErrClosed: %v", err)
	}
	if _, err := q.Pop(ctx, "k", 0); !errors.Is(err, ErrClosed) {
		t.Fatalf("关闭后出队应 ErrClosed: %v", err)
	}
}

// newStreamQueueForTest 基于 miniredis 创建 Redis Stream 队列。
func newStreamQueueForTest(t *testing.T) (Queue, redis.UniversalClient) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("启动 miniredis 失败: %v", err)
	}
	cli := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		_ = cli.Close()
		mr.Close()
	})
	q, err := New(Options{
		Driver:         DriverRedis,
		Redis:          cli,
		MaxPerKey:      100,
		StreamGroup:    "test-group",
		StreamConsumer: "test-consumer",
		ClaimMinIdle:   time.Millisecond,
	})
	if err != nil {
		t.Fatalf("创建 Redis 队列失败: %v", err)
	}
	return q, cli
}

// TestStreamPushPopAck 校验 Stream 入队、消费组读取与 XACK。
func TestStreamPushPopAck(t *testing.T) {
	ctx := context.Background()
	q, _ := newStreamQueueForTest(t)
	defer q.Close()
	id, err := q.Push(ctx, "im:q:g:g_1", []byte("hello"))
	if err != nil || id == "" {
		t.Fatalf("入队失败: %v %q", err, id)
	}
	if _, err := q.Push(ctx, "im:q:g:g_1", []byte("world")); err != nil {
		t.Fatalf("入队失败: %v", err)
	}
	if n, err := q.Len(ctx, "im:q:g:g_1"); err != nil || n != 2 {
		t.Fatalf("Stream 长度应为 2: %v %d", err, n)
	}
	item, err := q.Pop(ctx, "im:q:g:g_1", 100*time.Millisecond)
	if err != nil || string(item.Payload) != "hello" {
		t.Fatalf("出队失败: %v %+v", err, item)
	}
	if err := q.Ack(ctx, "im:q:g:g_1", item); err != nil {
		t.Fatalf("XACK 失败: %v", err)
	}
	item, err = q.Pop(ctx, "im:q:g:g_1", 100*time.Millisecond)
	if err != nil || string(item.Payload) != "world" {
		t.Fatalf("第二条第出队失败: %v %+v", err, item)
	}
	if err := q.Ack(ctx, "im:q:g:g_1", item); err != nil {
		t.Fatalf("XACK 失败: %v", err)
	}
	// 队列已空：等待超时后返回 ErrEmpty（miniredis 的 Block 会立即返回 nil，随后走 claim 分支）。
	if _, err := q.Pop(ctx, "im:q:g:g_1", 50*time.Millisecond); !errors.Is(err, ErrEmpty) {
		t.Fatalf("空 Stream 应返回 ErrEmpty: %v", err)
	}
}

// TestStreamNackRepush 校验 Nack 会重新入队以便重试。
func TestStreamNackRepush(t *testing.T) {
	ctx := context.Background()
	q, _ := newStreamQueueForTest(t)
	defer q.Close()
	if _, err := q.Push(ctx, "k", []byte("retry")); err != nil {
		t.Fatal(err)
	}
	item, err := q.Pop(ctx, "k", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("出队失败: %v", err)
	}
	if err := q.Nack(ctx, "k", item); err != nil {
		t.Fatalf("Nack 失败: %v", err)
	}
	again, err := q.Pop(ctx, "k", 100*time.Millisecond)
	if err != nil || string(again.Payload) != "retry" {
		t.Fatalf("Nack 后应重试: %v %+v", err, again)
	}
}
