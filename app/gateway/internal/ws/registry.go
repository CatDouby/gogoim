// Package ws 实现 gateway 的 WebSocket 接入层：鉴权、读写泵、连接注册表、路由续期、
// 在线状态广播与踢下线。
package ws

import (
	"sync"

	"gogoim/internal/errs"
)

// Registry 维护本网关实例上的全部连接。
//
// 并发控制：
//   - mu 是"注册表级"读写锁，只保护两个 map 结构，临界区很短；
//   - 推送/踢人时先在锁内快照连接指针，锁外执行 IO，避免持锁做网络写；
//   - 每条连接自身的写串行化由 Conn.writeMu 负责（连接级锁）。
type Registry struct {
	mu    sync.RWMutex
	byID  map[string]*Conn            // connId -> conn
	byUID map[string]map[string]*Conn // uid -> connId -> conn
}

// NewRegistry 创建连接注册表。
func NewRegistry() *Registry {
	return &Registry{
		byID:  make(map[string]*Conn),
		byUID: make(map[string]map[string]*Conn),
	}
}

// Add 注册连接；同 connId 重复注册时覆盖。
func (r *Registry) Add(c *Conn) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.byID[c.id] = c
	set := r.byUID[c.uid]
	if set == nil {
		set = make(map[string]*Conn)
		r.byUID[c.uid] = set
	}
	set[c.id] = c
}

// Remove 注销连接。
func (r *Registry) Remove(c *Conn) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.byID, c.id)
	if set, ok := r.byUID[c.uid]; ok {
		delete(set, c.id)
		if len(set) == 0 {
			delete(r.byUID, c.uid)
		}
	}
}

// Get 按 connId 查询连接。
func (r *Registry) Get(connID string) (*Conn, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	c, ok := r.byID[connID]
	return c, ok
}

// OfUser 返回用户在当前网关上的全部连接快照。
func (r *Registry) OfUser(uid string) []*Conn {
	r.mu.RLock()
	defer r.mu.RUnlock()
	set := r.byUID[uid]
	out := make([]*Conn, 0, len(set))
	for _, c := range set {
		out = append(out, c)
	}
	return out
}

// All 返回全部连接快照（路由续期使用）。
func (r *Registry) All() []*Conn {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*Conn, 0, len(r.byID))
	for _, c := range r.byID {
		out = append(out, c)
	}
	return out
}

// CountOfUser 返回用户在本网关的连接数。
func (r *Registry) CountOfUser(uid string) int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.byUID[uid])
}

// Kick 踢掉指定连接（connIDs 为空表示该用户全部连接），返回实际处理数量。
func (r *Registry) Kick(uid string, connIDs []string, code errs.Code, reason string) int32 {
	var targets []*Conn
	if len(connIDs) == 0 {
		targets = r.OfUser(uid)
	} else {
		for _, id := range connIDs {
			if c, ok := r.Get(id); ok && c.uid == uid {
				targets = append(targets, c)
			}
		}
	}
	for _, c := range targets {
		c.CloseWith(code, reason)
	}
	return int32(len(targets))
}

// CloseAll 关闭本网关全部连接（优雅停机），返回连接数。
func (r *Registry) CloseAll(code errs.Code, reason string) int32 {
	all := r.All()
	for _, c := range all {
		c.CloseWith(code, reason)
	}
	return int32(len(all))
}
