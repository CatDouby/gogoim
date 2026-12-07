// Package engine 的单元测试：私聊/群聊投递、幂等去重、分批扇出、失败列表与历史拉取权限。
package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"

	gatewaypb "gogoim/app/gateway/rpc/pb"
	impb "gogoim/app/im/rpc/pb"
	userpb "gogoim/app/user/rpc/pb"
	"gogoim/internal/config"
	"gogoim/internal/errs"
	"gogoim/internal/media"
	"gogoim/internal/oss"
	"gogoim/internal/protocol"
	"gogoim/internal/queue"
	"gogoim/internal/route"
	"gogoim/internal/store"
	"gogoim/internal/store/mem"
)

// fakeUsers 是 UserDirectory 的假实现。
type fakeUsers struct {
	mu        sync.Mutex
	members   []string // 群成员（按加入顺序）
	memberOK  bool     // IsGroupMember 返回值
	pageCalls int      // ListGroupMembersPage 调用次数
}

// GetGroup 返回假的群信息。
func (f *fakeUsers) GetGroup(ctx context.Context, in *userpb.GroupReq, opts ...grpc.CallOption) (*userpb.GroupInfo, error) {
	return &userpb.GroupInfo{Gid: in.GetGid(), MemberCount: int32(len(f.members))}, nil
}

// IsGroupMember 返回预设的成员判定。
func (f *fakeUsers) IsGroupMember(ctx context.Context, in *userpb.GroupMemberReq, opts ...grpc.CallOption) (*userpb.BoolResp, error) {
	return &userpb.BoolResp{Ok: f.memberOK}, nil
}

// ListGroupMembersPage 按批返回成员。
func (f *fakeUsers) ListGroupMembersPage(ctx context.Context, in *userpb.MembersPageReq, opts ...grpc.CallOption) (*userpb.MembersPage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pageCalls++
	offset := int(in.GetOffset())
	limit := int(in.GetLimit())
	if offset >= len(f.members) {
		return &userpb.MembersPage{MemberCount: int32(len(f.members))}, nil
	}
	end := offset + limit
	if end > len(f.members) {
		end = len(f.members)
	}
	page := make([]string, end-offset)
	copy(page, f.members[offset:end])
	return &userpb.MembersPage{Uids: page, MemberCount: int32(len(f.members))}, nil
}

// pushCall 记录一次推送调用。
type pushCall struct {
	Addr     string
	Targets  []*gatewaypb.Target
	Excluded string
	Payload  []byte
}

// fakeGateway 是 GatewayPusher 的假实现。
type fakeGateway struct {
	mu      sync.Mutex
	calls   []pushCall
	failUID map[string]bool
}

// Push 记录推送并返回投递结果。
func (f *fakeGateway) Push(ctx context.Context, addr string, payload []byte, targets []*gatewaypb.Target, excludeConnID string) (*gatewaypb.PushResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, pushCall{Addr: addr, Targets: targets, Excluded: excludeConnID, Payload: payload})
	resp := &gatewaypb.PushResp{}
	for _, target := range targets {
		if target.GetConnId() == excludeConnID {
			continue
		}
		if f.failUID[target.GetUid()] {
			resp.Failed = append(resp.Failed, &gatewaypb.FailedTarget{Uid: target.GetUid(), Reason: "模拟失败"})
			continue
		}
		resp.Delivered++
	}
	return resp, nil
}

// callsSnapshot 返回推送调用快照。
func (f *fakeGateway) callsSnapshot() []pushCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]pushCall, len(f.calls))
	copy(out, f.calls)
	return out
}

// testEnv 是测试环境。
type testEnv struct {
	engine  *Engine
	users   *fakeUsers
	gateway *fakeGateway
	store   store.Store
	routes  *route.Store
	media   *media.Service
}

// newTestEnv 构造测试环境；start 控制是否启动消费者。
func newTestEnv(t *testing.T, deliveryWait int64, batch int, memberCount int, start bool) *testEnv {
	t.Helper()
	mr := miniredis.RunT(t)
	cli := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = cli.Close() })

	members := make([]string, 0, memberCount)
	for i := 0; i < memberCount; i++ {
		members = append(members, "u_m"+string(rune('a'+i)))
	}
	users := &fakeUsers{members: members, memberOK: true}
	gateway := &fakeGateway{failUID: map[string]bool{}}
	st := mem.New()
	ossCfg := config.OSSConf{
		Driver: "memory", Bucket: "gogoim", PresignExpire: 3600,
		MaxUploadBytes: 1 << 20, KeyPrefix: "im", AutoCreateBucket: true,
	}
	mediaSvc := media.New(oss.NewMemory("gogoim"), ossCfg)
	cfg := &config.Config{
		OSS: ossCfg,
		Im: config.ImConf{
			PrivateShards: 4, GroupQueueWorkers: 2, GroupMemberBatchNum: batch,
			DeliveryWait: deliveryWait, MaxDataBytes: 4096, GroupMsgMax: 100,
		},
	}
	groupQueue, err := queue.New(queue.Options{Driver: queue.DriverMemory, MaxPerKey: 100})
	if err != nil {
		t.Fatalf("创建群队列失败: %v", err)
	}
	shardQueue, err := queue.New(queue.Options{Driver: queue.DriverMemory, MaxPerKey: 100})
	if err != nil {
		t.Fatalf("创建分片队列失败: %v", err)
	}
	eng := New(cfg, st, route.New(cli, time.Minute), users, gateway, mediaSvc, groupQueue, shardQueue)
	if start {
		if err := eng.Start(context.Background()); err != nil {
			t.Fatalf("启动引擎失败: %v", err)
		}
		t.Cleanup(func() { _ = eng.Stop() })
	} else {
		t.Cleanup(func() { _ = eng.Stop() })
	}
	return &testEnv{engine: eng, users: users, gateway: gateway, store: st, routes: eng.routes, media: mediaSvc}
}

// register 注册一条在线路由。
func (e *testEnv) register(t *testing.T, uid, connID string) {
	t.Helper()
	if err := e.routes.Register(context.Background(), route.Conn{
		UID: uid, ConnID: connID, Device: "web", RpcAddr: "gw-1",
	}); err != nil {
		t.Fatalf("注册路由失败: %v", err)
	}
}

// TestPushPrivateDelivered 校验私聊投递、落库与幂等状态。
func TestPushPrivateDelivered(t *testing.T) {
	env := newTestEnv(t, 2000, 2, 0, true)
	env.register(t, "u_b", "web:1")
	resp, err := env.engine.Push(context.Background(), &impb.PushReq{
		From: "u_a", To: "u_b", MsgType: 1, Data: "hi", ReqId: "r1", Wait: true,
	})
	if err != nil {
		t.Fatalf("发送失败: %v", err)
	}
	if !resp.GetAccepted() || resp.GetMsgId() == "" || len(resp.GetFailed()) != 0 {
		t.Fatalf("发送结果不符: %+v", resp)
	}
	calls := env.gateway.callsSnapshot()
	if len(calls) != 1 || len(calls[0].Targets) != 1 {
		t.Fatalf("应向接收人推送一次: %+v", calls)
	}
	rec, err := env.store.Idem().Get(context.Background(), "u_a", "r1")
	if err != nil || rec.Status != store.IdemStatusDelivered {
		t.Fatalf("幂等状态应为 delivered: %v %+v", err, rec)
	}
	msgs, _ := env.store.Messages().ListByConv(context.Background(), resp.GetConvId(), 0, 10)
	if len(msgs) != 1 {
		t.Fatalf("消息应只落库一次: %d", len(msgs))
	}
}

// TestPushDuplicate 校验重复 reqid 返回原结果且不重复投递。
func TestPushDuplicate(t *testing.T) {
	env := newTestEnv(t, 2000, 2, 0, true)
	env.register(t, "u_b", "web:1")
	first, err := env.engine.Push(context.Background(), &impb.PushReq{
		From: "u_a", To: "u_b", MsgType: 1, Data: "hi", ReqId: "dup-1", Wait: true,
	})
	if err != nil {
		t.Fatalf("首次发送失败: %v", err)
	}
	second, err := env.engine.Push(context.Background(), &impb.PushReq{
		From: "u_a", To: "u_b", MsgType: 1, Data: "hi", ReqId: "dup-1", Wait: true,
	})
	if err != nil {
		t.Fatalf("重复发送失败: %v", err)
	}
	if !second.GetDuplicate() {
		t.Fatalf("重复请求应标记 duplicate: %+v", second)
	}
	if second.GetMsgId() != first.GetMsgId() {
		t.Fatalf("重复请求应返回原 msgId: %s != %s", second.GetMsgId(), first.GetMsgId())
	}
	if calls := env.gateway.callsSnapshot(); len(calls) != 1 {
		t.Fatalf("重复请求不应重复投递: %d", len(calls))
	}
}

// TestPushWaiterTimeout 校验无消费者时同步等待超时返回 pending。
func TestPushWaiterTimeout(t *testing.T) {
	env := newTestEnv(t, 50, 2, 0, false)
	env.register(t, "u_b", "web:1")
	resp, err := env.engine.Push(context.Background(), &impb.PushReq{
		From: "u_a", To: "u_b", MsgType: 1, Data: "hi", ReqId: "wait-timeout", Wait: true,
	})
	if err != nil {
		t.Fatalf("发送失败: %v", err)
	}
	if !resp.GetPending() {
		t.Fatalf("等待投递结果超时应返回 pending: %+v", resp)
	}
	if env.engine.waiter.size() != 0 {
		t.Fatalf("超时后等待器应清理: %d", env.engine.waiter.size())
	}
}

// TestPushOfflinePrivate 校验接收人离线时不推送但消息落库。
func TestPushOfflinePrivate(t *testing.T) {
	env := newTestEnv(t, 500, 2, 0, true)
	resp, err := env.engine.Push(context.Background(), &impb.PushReq{
		From: "u_a", To: "u_b", MsgType: 1, Data: "offline", ReqId: "off-1", Wait: true,
	})
	if err != nil {
		t.Fatalf("发送失败: %v", err)
	}
	if resp.GetPending() || len(resp.GetFailed()) != 0 {
		t.Fatalf("离线私聊应正常返回（不视为失败）: %+v", resp)
	}
	if calls := env.gateway.callsSnapshot(); len(calls) != 0 {
		t.Fatalf("离线不应推送: %d", len(calls))
	}
}

// TestGroupFanoutBatches 校验群消息按 groupMemberBatchNum 分批扇出且只存一份。
func TestGroupFanoutBatches(t *testing.T) {
	const memberCount = 5
	env := newTestEnv(t, 3000, 2, memberCount, true)
	for _, member := range env.users.members {
		env.register(t, member, "web:"+member)
	}
	resp, err := env.engine.Push(context.Background(), &impb.PushReq{
		From: env.users.members[0], To: "g_1", MsgType: 1, Data: "hello group", ReqId: "g-1",
		Wait: true, SenderConnId: "web:" + env.users.members[0],
	})
	if err != nil {
		t.Fatalf("群消息发送失败: %v", err)
	}
	if !resp.GetAccepted() || len(resp.GetFailed()) != 0 {
		t.Fatalf("群消息结果不符: %+v", resp)
	}
	// 5 个成员、批大小 2 -> 3 次分页，每页一次推送调用。
	calls := env.gateway.callsSnapshot()
	if len(calls) != 3 {
		t.Fatalf("应按 3 批推送，实际 %d 次", len(calls))
	}
	for _, call := range calls {
		if len(call.Targets) > 2 {
			t.Fatalf("单批目标不应超过批大小: %d", len(call.Targets))
		}
		if call.Excluded != "web:"+env.users.members[0] {
			t.Fatalf("群推送应排除发送方当前连接: %q", call.Excluded)
		}
	}
	msgs, _ := env.store.Messages().ListByConv(context.Background(), resp.GetConvId(), 0, 10)
	if len(msgs) != 1 {
		t.Fatalf("群消息应只存一份: %d", len(msgs))
	}
}

// TestGroupPartialFailure 校验群成员投递失败进入 failed 列表。
func TestGroupPartialFailure(t *testing.T) {
	env := newTestEnv(t, 3000, 2, 2, true)
	env.register(t, env.users.members[0], "web:"+env.users.members[0])
	env.register(t, env.users.members[1], "web:"+env.users.members[1])
	env.gateway.failUID[env.users.members[1]] = true
	resp, err := env.engine.Push(context.Background(), &impb.PushReq{
		From: env.users.members[0], To: "g_1", MsgType: 1, Data: "x", ReqId: "g-fail", Wait: true,
	})
	if err != nil {
		t.Fatalf("发送失败: %v", err)
	}
	if len(resp.GetFailed()) != 1 || resp.GetFailed()[0].GetUid() != env.users.members[1] {
		t.Fatalf("失败列表不符: %+v", resp.GetFailed())
	}
	rec, _ := env.store.Idem().Get(context.Background(), env.users.members[0], "g-fail")
	if rec.Status != store.IdemStatusFailed {
		t.Fatalf("部分失败应记录为 failed: %+v", rec)
	}
}

// TestPullPermission 校验历史拉取权限。
func TestPullPermission(t *testing.T) {
	env := newTestEnv(t, 100, 2, 0, false)
	// 私聊：非参与者禁止拉取。
	if _, err := env.engine.Pull(context.Background(), &impb.PullReq{
		Uid: "u_x", ConvId: "p:u_a:u_b",
	}); errs.From(err).Code != errs.ErrForbidden {
		t.Fatalf("非参与者拉取应被拒绝: %v", err)
	}
	// 私聊：参与者可以拉取（空结果）。
	if _, err := env.engine.Pull(context.Background(), &impb.PullReq{
		Uid: "u_a", ConvId: "p:u_a:u_b",
	}); err != nil {
		t.Fatalf("参与者拉取失败: %v", err)
	}
	// 群聊：非成员禁止拉取。
	env.users.memberOK = false
	if _, err := env.engine.Pull(context.Background(), &impb.PullReq{
		Uid: "u_a", ConvId: "g:g_1",
	}); errs.From(err).Code != errs.ErrNotGroupMember {
		t.Fatalf("非群成员拉取应被拒绝: %v", err)
	}
}

// TestGroupSenderNotMember 校验非群成员发送被拒绝。
func TestGroupSenderNotMember(t *testing.T) {
	env := newTestEnv(t, 100, 2, 1, false)
	env.users.memberOK = false
	_, err := env.engine.Push(context.Background(), &impb.PushReq{
		From: "u_a", To: "g_1", MsgType: 1, Data: "x", ReqId: "g-denied",
	})
	if errs.From(err).Code != errs.ErrNotGroupMember {
		t.Fatalf("非群成员发送应被拒绝: %v", err)
	}
}

// TestDeliveryTaskRoundTrip 校验入队任务可被正确反序列化（保证队列负载格式稳定）。
func TestDeliveryTaskRoundTrip(t *testing.T) {
	task := &deliveryTask{MsgID: "m1", ConvID: "p:a:b", From: "a", To: "b", MsgType: 1, Data: "x", TS: 1}
	raw, err := json.Marshal(task)
	if err != nil {
		t.Fatal(err)
	}
	var back deliveryTask
	if err := json.Unmarshal(raw, &back); err != nil || back.MsgID != task.MsgID {
		t.Fatalf("任务序列化往返失败: %v %+v", err, back)
	}
}

// deliveredEnvelope 取出最近一次推送的 Envelope。
func (e *testEnv) deliveredEnvelope(t *testing.T) *protocol.Envelope {
	t.Helper()
	calls := e.gateway.callsSnapshot()
	if len(calls) == 0 {
		t.Fatal("网关没有收到推送")
	}
	var env protocol.Envelope
	if err := json.Unmarshal(calls[len(calls)-1].Payload, &env); err != nil {
		t.Fatalf("推送帧解析失败: %v", err)
	}
	return &env
}

// TestPushImageMedia 校验图片消息：落库媒体字段、投递与历史都带签名 URL。
func TestPushImageMedia(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, 2000, 2, 0, true)
	env.register(t, "u_b", "web:1")
	key := "im/u_a/2026/12/a.png"
	content := []byte("png-bytes")
	if err := env.media.Storage().Put(ctx, key, bytes.NewReader(content), int64(len(content)), "image/png"); err != nil {
		t.Fatalf("预置对象失败: %v", err)
	}
	data := `{"key":"` + key + `","name":"a.png","size":9,"mime":"image/png"}`
	resp, err := env.engine.Push(ctx, &impb.PushReq{
		From: "u_a", To: "u_b", MsgType: protocol.MsgTypeImage, Data: data, ReqId: "img-1", Wait: true,
	})
	if err != nil || !resp.GetAccepted() {
		t.Fatalf("图片消息发送失败: %v %+v", err, resp)
	}
	env2 := env.deliveredEnvelope(t)
	if env2.MsgType != protocol.MsgTypeImage {
		t.Fatalf("投递消息类型不符: %+v", env2)
	}
	var payload media.Payload
	if err := json.Unmarshal([]byte(env2.Data), &payload); err != nil {
		t.Fatalf("投递 data 不是媒体 JSON: %v (%s)", err, env2.Data)
	}
	if payload.Key != key || payload.URL == "" || !strings.Contains(payload.URL, key) {
		t.Fatalf("投递媒体 JSON 不合预期: %+v", payload)
	}
	msgs, err := env.store.Messages().ListByConv(ctx, resp.GetConvId(), 0, 10)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("媒体消息应落库 1 条: %v %d", err, len(msgs))
	}
	stored := msgs[0]
	if stored.MediaKey != key || stored.MediaSize != int64(len(content)) ||
		stored.MediaMime != "image/png" || stored.MediaName != "a.png" || stored.Data != "" {
		t.Fatalf("媒体字段落库不符: %+v", stored)
	}
	// 历史拉取同样应生成新鲜 URL。
	pulled, err := env.engine.Pull(ctx, &impb.PullReq{Uid: "u_b", ConvId: resp.GetConvId()})
	if err != nil || len(pulled.GetMsgs()) != 1 {
		t.Fatalf("历史拉取失败: %v %+v", err, pulled)
	}
	var historyPayload media.Payload
	if err := json.Unmarshal([]byte(pulled.GetMsgs()[0].GetData()), &historyPayload); err != nil {
		t.Fatalf("历史 data 不是媒体 JSON: %v", err)
	}
	if historyPayload.Key != key || historyPayload.URL == "" {
		t.Fatalf("历史媒体 JSON 不符: %+v", historyPayload)
	}
}

// TestPushMediaExternalURL 校验外部 URL 媒体消息（不经过本服务对象存储）。
func TestPushMediaExternalURL(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, 2000, 2, 0, true)
	env.register(t, "u_b", "web:1")
	url := "https://example.com/pic/file.png"
	resp, err := env.engine.Push(ctx, &impb.PushReq{
		From: "u_a", To: "u_b", MsgType: protocol.MsgTypeFile, Data: url, ReqId: "file-ext", Wait: true,
	})
	if err != nil || !resp.GetAccepted() {
		t.Fatalf("外部 URL 媒体消息发送失败: %v %+v", err, resp)
	}
	env2 := env.deliveredEnvelope(t)
	if env2.MsgType != protocol.MsgTypeFile {
		t.Fatalf("消息类型不符: %+v", env2)
	}
	var payload media.Payload
	if err := json.Unmarshal([]byte(env2.Data), &payload); err != nil {
		t.Fatalf("投递 data 解析失败: %v", err)
	}
	if payload.URL != url {
		t.Fatalf("外部 URL 应原样下发: %+v", payload)
	}
	msgs, _ := env.store.Messages().ListByConv(ctx, resp.GetConvId(), 0, 10)
	if len(msgs) != 1 || msgs[0].MediaKey != "" || msgs[0].Data != url {
		t.Fatalf("外部 URL 落库不符: %+v", msgs)
	}
}

// TestPushMediaInvalid 校验非法媒体内容与越权 key 被拒绝。
func TestPushMediaInvalid(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, 100, 2, 0, false)
	cases := []struct {
		name string
		data string
	}{
		{"非 JSON 且非 URL", "not-a-media"},
		{"空 JSON", "{}"},
		{"越权 key", `{"key":"evil/abc.png"}`},
		{"非法 URL", `{"url":"ftp://example.com/a.png"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := env.engine.Push(ctx, &impb.PushReq{
				From: "u_a", To: "u_b", MsgType: protocol.MsgTypeImage, Data: tc.data, ReqId: "bad-" + tc.name,
			})
			if code := errs.From(err).Code; code != errs.ErrMediaInvalid {
				t.Fatalf("期望 ErrMediaInvalid，实际 %d (%v)", code, err)
			}
		})
	}
}
