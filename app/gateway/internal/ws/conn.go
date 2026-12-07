// 本文件实现单条 WebSocket 连接：写泵、关闭语义与出站消息队列。
package ws

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"gogoim/internal/errs"
	"gogoim/internal/protocol"
)

// Conn 表示一条已鉴权的 WebSocket 连接。
//
// 并发控制：
//   - writeMu 是"连接级"互斥锁，保证任意时刻只有一个写者（gorilla 要求单写者）；
//   - send 是有界缓冲通道，满时由调用方决定丢弃/断开，避免慢客户端拖垮网关；
//   - closed 用原子标志配合 closeOnce 保证关闭动作幂等。
type Conn struct {
	id     string
	uid    string
	device string
	ws     *websocket.Conn

	send      chan []byte
	writeMu   sync.Mutex
	done      chan struct{}
	closeOnce sync.Once
	closed    atomic.Bool
}

// newConn 创建连接并启动写泵。
func newConn(id, uid, device string, ws *websocket.Conn, sendQueue int) *Conn {
	if sendQueue <= 0 {
		sendQueue = 256
	}
	c := &Conn{
		id:     id,
		uid:    uid,
		device: device,
		ws:     ws,
		send:   make(chan []byte, sendQueue),
		done:   make(chan struct{}),
	}
	return c
}

// ID 返回连接 ID。
func (c *Conn) ID() string { return c.id }

// UID 返回用户 UID。
func (c *Conn) UID() string { return c.uid }

// Device 返回端类型。
func (c *Conn) Device() string { return c.device }

// Enqueue 把 Envelope 放入发送队列；队列满返回 busy 错误（由调用方决定是否断开）。
func (c *Conn) Enqueue(env *protocol.Envelope) error {
	if c.closed.Load() {
		return errs.New(errs.ErrBusy, "连接已关闭")
	}
	raw, err := env.Marshal()
	if err != nil {
		return err
	}
	return c.EnqueueRaw(raw)
}

// EnqueueRaw 把已序列化的帧放入发送队列（gateway rpc 透传时使用）。
func (c *Conn) EnqueueRaw(raw []byte) error {
	if c.closed.Load() {
		return errs.New(errs.ErrBusy, "连接已关闭")
	}
	select {
	case c.send <- raw:
		return nil
	default:
		return errs.New(errs.ErrBusy, "发送队列已满")
	}
}

// CloseWith 先尽力推送一条 error 帧，再发送关闭帧并关闭底层连接（幂等）。
func (c *Conn) CloseWith(code errs.Code, reason string) {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		env := protocol.NewErrorFrame("", int(code), reason, time.Now().Unix())
		if raw, err := env.Marshal(); err == nil {
			c.writeMu.Lock()
			_ = c.ws.SetWriteDeadline(time.Now().Add(time.Second))
			_ = c.ws.WriteMessage(websocket.TextMessage, raw)
			_ = c.ws.WriteControl(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
			c.writeMu.Unlock()
		}
		_ = c.ws.Close()
		close(c.done)
	})
}

// CloseNormal 直接关闭连接（不推送 error 帧），用于读循环自然结束。
func (c *Conn) CloseNormal() {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		_ = c.ws.Close()
		close(c.done)
	})
}

// writePump 是唯一的写协程：串行写触发消息、心跳与服务端推送。
func (c *Conn) writePump(pingInterval time.Duration) {
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()
	for {
		select {
		case raw := <-c.send:
			c.writeMu.Lock()
			_ = c.ws.SetWriteDeadline(time.Now().Add(10 * time.Second))
			err := c.ws.WriteMessage(websocket.TextMessage, raw)
			c.writeMu.Unlock()
			if err != nil {
				c.CloseNormal()
				return
			}
		case <-ticker.C:
			c.writeMu.Lock()
			_ = c.ws.SetWriteDeadline(time.Now().Add(10 * time.Second))
			err := c.ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(10*time.Second))
			c.writeMu.Unlock()
			if err != nil {
				c.CloseNormal()
				return
			}
		case <-c.done:
			return
		}
	}
}
