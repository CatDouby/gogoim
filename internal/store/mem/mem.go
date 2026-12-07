// Package mem 提供 store 的内存实现。
//
// 用途：
//   - 单元测试（无需 PostgreSQL）；
//   - dev 演示模式（imconfig.dev.yml 中 postgres.driver=memory），单实例、重启丢数据。
//
// 并发控制：整个 Store 使用一把 sync.RWMutex 保护全部 map/slice。
// 锁粒度说明：这是"仓储级锁"，只在测试与单实例 dev 使用；生产使用 store/pg，
// 由 PostgreSQL 事务与唯一索引保证并发正确性，进程内不持锁。
package mem

import (
	"context"
	"sort"
	"sync"
	"time"

	"gogoim/internal/store"
)

// idemSep 是幂等键复合 key 的分隔符（UID 中不会出现该字符）。
const idemSep = "\x00"

// Store 是内存仓储实现。
type Store struct {
	mu sync.RWMutex

	users     map[string]*store.User // uid -> user
	nameIndex map[string]string      // name -> uid
	friends   map[string]map[string]bool
	groups    map[string]*store.Group
	members   map[string]map[string]bool // gid -> uid -> true
	joinOrder map[string][]string        // gid -> 按加入顺序的 uid
	messages  []*store.Message
	nextMsgID int64
	idem      map[string]*store.IdemRecord
}

// New 创建内存仓储。
func New() *Store {
	return &Store{
		users:     make(map[string]*store.User),
		nameIndex: make(map[string]string),
		friends:   make(map[string]map[string]bool),
		groups:    make(map[string]*store.Group),
		members:   make(map[string]map[string]bool),
		joinOrder: make(map[string][]string),
		idem:      make(map[string]*store.IdemRecord),
	}
}

// 编译期断言：内存实现满足 store.Store 接口。
var _ store.Store = (*Store)(nil)

// Users 返回用户仓储。
func (s *Store) Users() store.UserStore { return &userRepo{s: s} }

// Friends 返回好友仓储。
func (s *Store) Friends() store.FriendStore { return &friendRepo{s: s} }

// Groups 返回群组仓储。
func (s *Store) Groups() store.GroupStore { return &groupRepo{s: s} }

// Messages 返回消息仓储。
func (s *Store) Messages() store.MessageStore { return &messageRepo{s: s} }

// Idem 返回幂等仓储。
func (s *Store) Idem() store.IdemStore { return &idemRepo{s: s} }

// Migrate 内存实现无需迁移。
func (s *Store) Migrate(ctx context.Context) error { return nil }

// Close 内存实现无需释放资源。
func (s *Store) Close() error { return nil }

// copyUser 返回用户副本，避免调用方持有内部指针造成数据竞争。
func copyUser(u *store.User) *store.User {
	if u == nil {
		return nil
	}
	var last time.Time
	if !u.LastLoginAt.IsZero() {
		last = u.LastLoginAt
	}
	cp := *u
	cp.LastLoginAt = last
	return &cp
}

// copyGroup 返回群组副本。
func copyGroup(g *store.Group) *store.Group {
	if g == nil {
		return nil
	}
	cp := *g
	return &cp
}

// copyMessage 返回消息副本。
func copyMessage(m *store.Message) *store.Message {
	if m == nil {
		return nil
	}
	cp := *m
	return &cp
}

// copyIdem 返回幂等记录副本。
func copyIdem(r *store.IdemRecord) *store.IdemRecord {
	if r == nil {
		return nil
	}
	cp := *r
	return &cp
}

// idemKey 生成幂等键的复合字符串。
func idemKey(senderID, reqID string) string {
	return senderID + idemSep + reqID
}

// now 返回当前时间（便于测试时统一时机）。
func now() time.Time { return time.Now() }

// userRepo 是用户仓储的内存实现。
type userRepo struct{ s *Store }

// Create 创建用户，用户名重复返回 ErrDuplicate。
func (r *userRepo) Create(ctx context.Context, u *store.User) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	if _, ok := r.s.users[u.UID]; ok {
		return store.ErrDuplicate
	}
	if _, ok := r.s.nameIndex[u.Name]; ok {
		return store.ErrDuplicate
	}
	u.CreatedAt = now()
	u.UpdatedAt = u.CreatedAt
	r.s.users[u.UID] = copyUser(u)
	r.s.nameIndex[u.Name] = u.UID
	return nil
}

// Delete 删除用户，并级联清理好友关系与群成员关系。
func (r *userRepo) Delete(ctx context.Context, uid string) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	u, ok := r.s.users[uid]
	if !ok {
		return store.ErrNotFound
	}
	delete(r.s.nameIndex, u.Name)
	delete(r.s.users, uid)
	delete(r.s.friends, uid)
	for _, set := range r.s.friends {
		delete(set, uid)
	}
	for gid, set := range r.s.members {
		if !set[uid] {
			continue
		}
		delete(set, uid)
		r.s.joinOrder[gid] = removeString(r.s.joinOrder[gid], uid)
		if g := r.s.groups[gid]; g != nil && g.MemberCount > 0 {
			g.MemberCount--
		}
	}
	return nil
}

// GetByUID 按 UID 查询。
func (r *userRepo) GetByUID(ctx context.Context, uid string) (*store.User, error) {
	r.s.mu.RLock()
	defer r.s.mu.RUnlock()
	u, ok := r.s.users[uid]
	if !ok {
		return nil, store.ErrNotFound
	}
	return copyUser(u), nil
}

// GetByName 按用户名查询。
func (r *userRepo) GetByName(ctx context.Context, name string) (*store.User, error) {
	r.s.mu.RLock()
	defer r.s.mu.RUnlock()
	uid, ok := r.s.nameIndex[name]
	if !ok {
		return nil, store.ErrNotFound
	}
	return copyUser(r.s.users[uid]), nil
}

// List 按用户名关键字模糊查询。
func (r *userRepo) List(ctx context.Context, keyword string, offset, limit int) ([]*store.User, error) {
	r.s.mu.RLock()
	defer r.s.mu.RUnlock()
	out := make([]*store.User, 0, limit)
	for _, u := range r.s.users {
		if keyword != "" && !containsIgnoreCase(u.Name, keyword) {
			continue
		}
		out = append(out, copyUser(u))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UID < out[j].UID })
	return paginate(out, offset, limit), nil
}

// UpdateOnline 更新在线状态与最后登录时间。
func (r *userRepo) UpdateOnline(ctx context.Context, uid string, online int, lastLoginAt *time.Time) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	u, ok := r.s.users[uid]
	if !ok {
		return store.ErrNotFound
	}
	u.Online = online
	if lastLoginAt != nil {
		u.LastLoginAt = *lastLoginAt
	}
	u.UpdatedAt = now()
	return nil
}

// UpdateStatus 更新控制状态。
func (r *userRepo) UpdateStatus(ctx context.Context, uid string, status int) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	u, ok := r.s.users[uid]
	if !ok {
		return store.ErrNotFound
	}
	u.Status = status
	u.UpdatedAt = now()
	return nil
}

// friendRepo 是好友关系仓储的内存实现。
type friendRepo struct{ s *Store }

// Add 建立双向好友关系。
func (r *friendRepo) Add(ctx context.Context, userID, friendID string) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	if _, ok := r.s.users[friendID]; !ok {
		return store.ErrNotFound
	}
	if r.s.friends[userID] != nil && r.s.friends[userID][friendID] {
		return store.ErrDuplicate
	}
	add := func(a, b string) {
		if r.s.friends[a] == nil {
			r.s.friends[a] = make(map[string]bool)
		}
		r.s.friends[a][b] = true
	}
	add(userID, friendID)
	add(friendID, userID)
	return nil
}

// Remove 解除双向好友关系。
func (r *friendRepo) Remove(ctx context.Context, userID, friendID string) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	if r.s.friends[userID] == nil || !r.s.friends[userID][friendID] {
		return store.ErrNotFound
	}
	delete(r.s.friends[userID], friendID)
	delete(r.s.friends[friendID], userID)
	return nil
}

// List 返回好友信息。
func (r *friendRepo) List(ctx context.Context, userID string) ([]*store.User, error) {
	ids, err := r.ListIDs(ctx, userID)
	if err != nil {
		return nil, err
	}
	r.s.mu.RLock()
	defer r.s.mu.RUnlock()
	out := make([]*store.User, 0, len(ids))
	for _, id := range ids {
		if u, ok := r.s.users[id]; ok {
			out = append(out, copyUser(u))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// ListIDs 返回好友 UID 列表。
func (r *friendRepo) ListIDs(ctx context.Context, userID string) ([]string, error) {
	r.s.mu.RLock()
	defer r.s.mu.RUnlock()
	set := r.s.friends[userID]
	out := make([]string, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	sort.Strings(out)
	return out, nil
}

// AreFriends 判断两人是否为好友。
func (r *friendRepo) AreFriends(ctx context.Context, a, b string) (bool, error) {
	r.s.mu.RLock()
	defer r.s.mu.RUnlock()
	return r.s.friends[a] != nil && r.s.friends[a][b], nil
}

// groupRepo 是群组仓储的内存实现。
type groupRepo struct{ s *Store }

// Create 创建群组并写入成员（owner 自动加入）。
func (r *groupRepo) Create(ctx context.Context, g *store.Group, memberIDs []string) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	if _, ok := r.s.groups[g.GID]; ok {
		return store.ErrDuplicate
	}
	g.CreatedAt = now()
	g.UpdatedAt = g.CreatedAt
	seen := make(map[string]bool, len(memberIDs)+1)
	order := make([]string, 0, len(memberIDs)+1)
	appendMember := func(uid string) {
		if uid == "" || seen[uid] {
			return
		}
		if _, ok := r.s.users[uid]; !ok {
			return
		}
		seen[uid] = true
		order = append(order, uid)
	}
	appendMember(g.OwnerUID)
	for _, uid := range memberIDs {
		appendMember(uid)
	}
	g.MemberCount = len(order)
	r.s.groups[g.GID] = copyGroup(g)
	r.s.members[g.GID] = seen
	r.s.joinOrder[g.GID] = order
	return nil
}

// Get 查询群组。
func (r *groupRepo) Get(ctx context.Context, gid string) (*store.Group, error) {
	r.s.mu.RLock()
	defer r.s.mu.RUnlock()
	g, ok := r.s.groups[gid]
	if !ok {
		return nil, store.ErrNotFound
	}
	return copyGroup(g), nil
}

// Delete 删除群组。
func (r *groupRepo) Delete(ctx context.Context, gid string) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	if _, ok := r.s.groups[gid]; !ok {
		return store.ErrNotFound
	}
	delete(r.s.groups, gid)
	delete(r.s.members, gid)
	delete(r.s.joinOrder, gid)
	return nil
}

// Join 加入群组（已满返回 ErrGroupFull，已在群内幂等成功）。
func (r *groupRepo) Join(ctx context.Context, gid, uid string) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	g, ok := r.s.groups[gid]
	if !ok {
		return store.ErrNotFound
	}
	if r.s.members[gid][uid] {
		return nil
	}
	if g.MemberCount >= g.MemberMax {
		return store.ErrGroupFull
	}
	if _, ok := r.s.users[uid]; !ok {
		return store.ErrNotFound
	}
	if r.s.members[gid] == nil {
		r.s.members[gid] = make(map[string]bool)
	}
	r.s.members[gid][uid] = true
	r.s.joinOrder[gid] = append(r.s.joinOrder[gid], uid)
	g.MemberCount++
	g.UpdatedAt = now()
	return nil
}

// Quit 退出群组。
func (r *groupRepo) Quit(ctx context.Context, gid, uid string) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	g, ok := r.s.groups[gid]
	if !ok {
		return store.ErrNotFound
	}
	if r.s.members[gid] == nil || !r.s.members[gid][uid] {
		return store.ErrNotMember
	}
	delete(r.s.members[gid], uid)
	r.s.joinOrder[gid] = removeString(r.s.joinOrder[gid], uid)
	if g.MemberCount > 0 {
		g.MemberCount--
	}
	g.UpdatedAt = now()
	return nil
}

// IsMember 判断是否群成员。
func (r *groupRepo) IsMember(ctx context.Context, gid, uid string) (bool, error) {
	r.s.mu.RLock()
	defer r.s.mu.RUnlock()
	if _, ok := r.s.groups[gid]; !ok {
		return false, store.ErrNotFound
	}
	return r.s.members[gid][uid], nil
}

// ListMembersPage 按加入顺序分页返回成员 UID。
func (r *groupRepo) ListMembersPage(ctx context.Context, gid string, offset, limit int) ([]string, error) {
	r.s.mu.RLock()
	defer r.s.mu.RUnlock()
	if _, ok := r.s.groups[gid]; !ok {
		return nil, store.ErrNotFound
	}
	order := r.s.joinOrder[gid]
	if offset >= len(order) {
		return nil, nil
	}
	end := offset + limit
	if end > len(order) {
		end = len(order)
	}
	out := make([]string, end-offset)
	copy(out, order[offset:end])
	return out, nil
}

// ListByUser 返回用户加入的群组。
func (r *groupRepo) ListByUser(ctx context.Context, uid string) ([]*store.Group, error) {
	r.s.mu.RLock()
	defer r.s.mu.RUnlock()
	out := make([]*store.Group, 0)
	for gid, set := range r.s.members {
		if !set[uid] {
			continue
		}
		if g, ok := r.s.groups[gid]; ok {
			out = append(out, copyGroup(g))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GID < out[j].GID })
	return out, nil
}

// messageRepo 是消息仓储的内存实现。
type messageRepo struct{ s *Store }

// ListByConv 按会话与游标升序拉取历史消息。
func (r *messageRepo) ListByConv(ctx context.Context, convID string, afterID int64, limit int) ([]*store.Message, error) {
	r.s.mu.RLock()
	defer r.s.mu.RUnlock()
	out := make([]*store.Message, 0, limit)
	// messages 按写入顺序追加，天然按 id 升序，直接顺序扫描即可。
	for _, m := range r.s.messages {
		if m.ConvID != convID || m.ID <= afterID {
			continue
		}
		out = append(out, copyMessage(m))
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

// idemRepo 是幂等仓储的内存实现。
type idemRepo struct{ s *Store }

// Begin 原子登记幂等键并写入消息。
func (r *idemRepo) Begin(ctx context.Context, rec *store.IdemRecord, msg *store.Message) (*store.IdemRecord, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	key := idemKey(rec.SenderID, rec.ReqID)
	if existing, ok := r.s.idem[key]; ok {
		return copyIdem(existing), nil
	}
	ts := now()
	rec.CreatedAt = ts
	rec.UpdatedAt = ts
	if rec.Status == 0 {
		rec.Status = store.IdemStatusAccepted
	}
	r.s.nextMsgID++
	msg.ID = r.s.nextMsgID
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = ts
	}
	r.s.messages = append(r.s.messages, copyMessage(msg))
	r.s.idem[key] = copyIdem(rec)
	return nil, nil
}

// UpdateStatus 更新幂等记录状态与结果。
func (r *idemRepo) UpdateStatus(ctx context.Context, senderID, reqID string, status int, result string) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	key := idemKey(senderID, reqID)
	rec, ok := r.s.idem[key]
	if !ok {
		return store.ErrNotFound
	}
	rec.Status = status
	rec.Result = result
	rec.UpdatedAt = now()
	return nil
}

// Get 查询幂等记录。
func (r *idemRepo) Get(ctx context.Context, senderID, reqID string) (*store.IdemRecord, error) {
	r.s.mu.RLock()
	defer r.s.mu.RUnlock()
	rec, ok := r.s.idem[idemKey(senderID, reqID)]
	if !ok {
		return nil, store.ErrNotFound
	}
	return copyIdem(rec), nil
}

// removeString 从切片中移除首个匹配项（保持顺序）。
func removeString(items []string, target string) []string {
	for i, item := range items {
		if item == target {
			return append(items[:i], items[i+1:]...)
		}
	}
	return items
}

// containsIgnoreCase 判断字符串是否包含子串（忽略 ASCII 大小写）。
func containsIgnoreCase(s, sub string) bool {
	if sub == "" {
		return true
	}
	ls, lsub := len(s), len(sub)
	if lsub > ls {
		return false
	}
	lower := func(b byte) byte {
		if b >= 'A' && b <= 'Z' {
			return b + ('a' - 'A')
		}
		return b
	}
	for i := 0; i+lsub <= ls; i++ {
		match := true
		for j := 0; j < lsub; j++ {
			if lower(s[i+j]) != lower(sub[j]) {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

// paginate 对切片按 offset/limit 分页。
func paginate[T any](items []T, offset, limit int) []T {
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 {
		limit = len(items)
	}
	if offset >= len(items) {
		return []T{}
	}
	end := offset + limit
	if end > len(items) {
		end = len(items)
	}
	return items[offset:end]
}
