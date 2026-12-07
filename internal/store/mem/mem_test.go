// Package mem 的单元测试：用户/好友/群组/消息/幂等的核心语义与并发幂等。
package mem

import (
	"context"
	"sync"
	"testing"
	"time"

	"gogoim/internal/store"
)

// testUser 构造一个测试用户。
func testUser(uid, name string) *store.User {
	return &store.User{UID: uid, Name: name, PassHash: "hash"}
}

// TestUserLifecycle 覆盖用户创建、查询、更新与删除。
func TestUserLifecycle(t *testing.T) {
	ctx := context.Background()
	s := New()
	u := testUser("u_1", "alice")
	if err := s.Users().Create(ctx, u); err != nil {
		t.Fatalf("创建用户失败: %v", err)
	}
	if err := s.Users().Create(ctx, testUser("u_2", "alice")); err != store.ErrDuplicate {
		t.Fatalf("重名应返回 ErrDuplicate: %v", err)
	}
	got, err := s.Users().GetByName(ctx, "alice")
	if err != nil || got.UID != "u_1" {
		t.Fatalf("按名查询失败: %v %+v", err, got)
	}
	if _, err := s.Users().GetByUID(ctx, "u_x"); err != store.ErrNotFound {
		t.Fatalf("不存在应返回 ErrNotFound: %v", err)
	}
	login := time.Now()
	if err := s.Users().UpdateOnline(ctx, "u_1", 1, &login); err != nil {
		t.Fatalf("更新在线失败: %v", err)
	}
	got, _ = s.Users().GetByUID(ctx, "u_1")
	if got.Online != 1 || got.LastLoginAt.IsZero() {
		t.Fatalf("在线/登录时间未更新: %+v", got)
	}
	if err := s.Users().UpdateStatus(ctx, "u_1", store.UserStatusDisabled); err != nil {
		t.Fatalf("更新状态失败: %v", err)
	}
	got, _ = s.Users().GetByUID(ctx, "u_1")
	if got.Status != store.UserStatusDisabled {
		t.Fatalf("状态未更新: %+v", got)
	}
	users, err := s.Users().List(ctx, "ali", 0, 10)
	if err != nil || len(users) != 1 {
		t.Fatalf("模糊查询失败: %v %d", err, len(users))
	}
	if err := s.Users().Delete(ctx, "u_1"); err != nil {
		t.Fatalf("删除失败: %v", err)
	}
	if err := s.Users().Delete(ctx, "u_1"); err != store.ErrNotFound {
		t.Fatalf("重复删除应返回 ErrNotFound: %v", err)
	}
}

// TestFriends 覆盖好友双向关系与错误场景。
func TestFriends(t *testing.T) {
	ctx := context.Background()
	s := New()
	for _, u := range []*store.User{testUser("u_a", "a"), testUser("u_b", "b")} {
		if err := s.Users().Create(ctx, u); err != nil {
			t.Fatalf("准备用户失败: %v", err)
		}
	}
	if err := s.Friends().Add(ctx, "u_a", "u_b"); err != nil {
		t.Fatalf("添加好友失败: %v", err)
	}
	if err := s.Friends().Add(ctx, "u_a", "u_b"); err != store.ErrDuplicate {
		t.Fatalf("重复添加应为 ErrDuplicate: %v", err)
	}
	if ok, _ := s.Friends().AreFriends(ctx, "u_b", "u_a"); !ok {
		t.Fatal("好友关系应双向")
	}
	ids, _ := s.Friends().ListIDs(ctx, "u_b")
	if len(ids) != 1 || ids[0] != "u_a" {
		t.Fatalf("好友列表不符: %v", ids)
	}
	if err := s.Friends().Add(ctx, "u_a", "u_missing"); err != store.ErrNotFound {
		t.Fatalf("加不存在用户应为 ErrNotFound: %v", err)
	}
	if err := s.Friends().Remove(ctx, "u_a", "u_b"); err != nil {
		t.Fatalf("删除好友失败: %v", err)
	}
	if err := s.Friends().Remove(ctx, "u_a", "u_b"); err != store.ErrNotFound {
		t.Fatalf("重复删除应为 ErrNotFound: %v", err)
	}
}

// TestGroups 覆盖建群、加群上限、退出与成员分页。
func TestGroups(t *testing.T) {
	ctx := context.Background()
	s := New()
	for _, u := range []*store.User{testUser("u_owner", "owner"), testUser("u_1", "m1"), testUser("u_2", "m2")} {
		if err := s.Users().Create(ctx, u); err != nil {
			t.Fatalf("准备用户失败: %v", err)
		}
	}
	g := &store.Group{GID: "g_1", Name: "群一", OwnerUID: "u_owner", MemberMax: 2}
	if err := s.Groups().Create(ctx, g, []string{"u_1", "u_1", ""}); err != nil {
		t.Fatalf("建群失败: %v", err)
	}
	if g.MemberCount != 2 {
		t.Fatalf("成员数应为 2（owner+m1）: %d", g.MemberCount)
	}
	if err := s.Groups().Join(ctx, "g_1", "u_2"); err != store.ErrGroupFull {
		t.Fatalf("应返回 ErrGroupFull: %v", err)
	}
	if err := s.Groups().Join(ctx, "g_1", "u_1"); err != nil {
		t.Fatalf("已在群内应幂等成功: %v", err)
	}
	if ok, _ := s.Groups().IsMember(ctx, "g_1", "u_1"); !ok {
		t.Fatal("u_1 应为成员")
	}
	page, err := s.Groups().ListMembersPage(ctx, "g_1", 0, 10)
	if err != nil || len(page) != 2 || page[0] != "u_owner" {
		t.Fatalf("成员分页不符: %v %v", page, err)
	}
	if err := s.Groups().Quit(ctx, "g_1", "u_2"); err != store.ErrNotMember {
		t.Fatalf("非成员退出应为 ErrNotMember: %v", err)
	}
	if err := s.Groups().Quit(ctx, "g_1", "u_1"); err != nil {
		t.Fatalf("退出失败: %v", err)
	}
	got, _ := s.Groups().Get(ctx, "g_1")
	if got.MemberCount != 1 {
		t.Fatalf("退出后成员数应为 1: %d", got.MemberCount)
	}
	groups, err := s.Groups().ListByUser(ctx, "u_owner")
	if err != nil || len(groups) != 1 {
		t.Fatalf("查询用户群组失败: %v %d", err, len(groups))
	}
}

// TestMessagesAndIdem 覆盖幂等登记、重复请求与历史拉取。
func TestMessagesAndIdem(t *testing.T) {
	ctx := context.Background()
	s := New()
	rec := &store.IdemRecord{SenderID: "u_a", ReqID: "r1", MsgID: "m1"}
	msg := &store.Message{MsgID: "m1", ConvID: "p:u_a:u_b", SenderID: "u_a", ReceiverID: "u_b", MsgType: 1, Data: "hi"}
	dup, err := s.Idem().Begin(ctx, rec, msg)
	if err != nil || dup != nil {
		t.Fatalf("首次登记应成功: %v %+v", err, dup)
	}
	if msg.ID == 0 {
		t.Fatal("消息主键应被分配")
	}
	dup, err = s.Idem().Begin(ctx, &store.IdemRecord{SenderID: "u_a", ReqID: "r1", MsgID: "m2"},
		&store.Message{MsgID: "m2", ConvID: "p:u_a:u_b", SenderID: "u_a", MsgType: 1, Data: "dup"})
	if err != nil || dup == nil || dup.MsgID != "m1" {
		t.Fatalf("重复请求应返回原记录: %v %+v", err, dup)
	}
	if err := s.Idem().UpdateStatus(ctx, "u_a", "r1", store.IdemStatusDelivered, `{"failed":[]}`); err != nil {
		t.Fatalf("更新状态失败: %v", err)
	}
	got, err := s.Idem().Get(ctx, "u_a", "r1")
	if err != nil || got.Status != store.IdemStatusDelivered {
		t.Fatalf("查询幂等记录失败: %v %+v", err, got)
	}
	msgs, err := s.Messages().ListByConv(ctx, "p:u_a:u_b", 0, 10)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("重复请求不应重复落库: %v %d", err, len(msgs))
	}
	msgs, err = s.Messages().ListByConv(ctx, "p:u_a:u_b", msg.ID, 10)
	if err != nil || len(msgs) != 0 {
		t.Fatalf("游标之后的应为空: %v %d", err, len(msgs))
	}
}

// TestConcurrentIdem 验证并发相同 reqid 只成功一次（幂等核心）。
func TestConcurrentIdem(t *testing.T) {
	ctx := context.Background()
	s := New()
	const workers = 64
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		success int
		dups    int
	)
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			dup, err := s.Idem().Begin(ctx,
				&store.IdemRecord{SenderID: "u_a", ReqID: "same", MsgID: "m"},
				&store.Message{MsgID: "m", ConvID: "p:u_a:u_b", SenderID: "u_a", MsgType: 1, Data: "x"})
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				t.Errorf("并发登记失败: %v", err)
				return
			}
			if dup == nil {
				success++
			} else {
				dups++
			}
		}()
	}
	wg.Wait()
	if success != 1 || dups != workers-1 {
		t.Fatalf("应只有 1 次成功: success=%d dups=%d", success, dups)
	}
	msgs, _ := s.Messages().ListByConv(ctx, "p:u_a:u_b", 0, 10)
	if len(msgs) != 1 {
		t.Fatalf("应只有 1 条消息: %d", len(msgs))
	}
}

// TestDeleteUserCascade 验证删除用户后好友关系被清理。
func TestDeleteUserCascade(t *testing.T) {
	ctx := context.Background()
	s := New()
	if err := s.Users().Create(ctx, testUser("u_a", "a")); err != nil {
		t.Fatal(err)
	}
	if err := s.Users().Create(ctx, testUser("u_b", "b")); err != nil {
		t.Fatal(err)
	}
	if err := s.Friends().Add(ctx, "u_a", "u_b"); err != nil {
		t.Fatal(err)
	}
	if err := s.Users().Delete(ctx, "u_a"); err != nil {
		t.Fatal(err)
	}
	if ids, _ := s.Friends().ListIDs(ctx, "u_b"); len(ids) != 0 {
		t.Fatalf("好友关系应被清理: %v", ids)
	}
}
