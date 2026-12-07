// 本文件实现投递结果等待器：im rpc 的同步等待通过 msgId -> channel 完成。
package engine

import (
	"sync"

	impb "gogoim/app/im/rpc/pb"
)

// deliveryResult 是一次投递的结果。
type deliveryResult struct {
	// Failed 是投递失败的成员（在线但推送失败）。
	Failed []*impb.FailedTarget
}

// waiter 维护等待中的 msgId 集合。
//
// 并发控制：一把互斥锁保护 map，临界区只做增删查，不做阻塞操作。
type waiter struct {
	mu    sync.Mutex
	chans map[string]chan deliveryResult
}

// newWaiter 创建等待器。
func newWaiter() *waiter {
	return &waiter{chans: make(map[string]chan deliveryResult)}
}

// register 注册等待通道（容量 1，投递完成后最多写入一次）。
func (w *waiter) register(msgID string) chan deliveryResult {
	ch := make(chan deliveryResult, 1)
	w.mu.Lock()
	w.chans[msgID] = ch
	w.mu.Unlock()
	return ch
}

// complete 完成等待：把结果写给等待者（若已超时移除则丢弃）。
func (w *waiter) complete(msgID string, result deliveryResult) {
	w.mu.Lock()
	ch, ok := w.chans[msgID]
	delete(w.chans, msgID)
	w.mu.Unlock()
	if !ok {
		return
	}
	select {
	case ch <- result:
	default:
	}
}

// remove 移除等待（调用方超时/返回后清理）。
func (w *waiter) remove(msgID string) {
	w.mu.Lock()
	delete(w.chans, msgID)
	w.mu.Unlock()
}

// size 返回当前等待数量（用于测试与观测）。
func (w *waiter) size() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.chans)
}
