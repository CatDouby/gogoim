// Package engine 是 im 服务的消息核心：幂等落库、入队、消费投递（读扩散）与离线拉取。
//
// 并发控制：
//   - waiter 使用一把互斥锁保护 msgId -> channel 的映射（见 waiter.go）；
//   - 群 key 注册表使用读写锁，临界区仅读写 map；
//   - 队列驱动自身负责并发安全（见 internal/queue）；
//   - 消费者按分片/群 key 独立串行，互不阻塞。
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc"

	gatewaypb "gogoim/app/gateway/rpc/pb"
	impb "gogoim/app/im/rpc/pb"
	userpb "gogoim/app/user/rpc/pb"
	"gogoim/internal/config"
	"gogoim/internal/conv"
	"gogoim/internal/errs"
	"gogoim/internal/idgen"
	"gogoim/internal/media"
	"gogoim/internal/protocol"
	"gogoim/internal/queue"
	"gogoim/internal/route"
	"gogoim/internal/safego"
	"gogoim/internal/store"
)

const (
	// groupQueuePrefix 是群消息队列 key 前缀。
	groupQueuePrefix = "im:q:g:"
	// shardQueuePrefix 是私聊分片队列 key 前缀。
	shardQueuePrefix = "im:q:p:"
	// systemSender 是系统消息的发送者标识（管理推送允许使用）。
	systemSender = "system"
	// popWait 是单次出队阻塞时长。
	popWait = 200 * time.Millisecond
	// maxFailedReport 是返回给调用方的失败成员上限。
	maxFailedReport = 100
	// stopTimeout 是消费者退出等待上限。
	stopTimeout = 5 * time.Second
)

// UserDirectory 是 im 依赖的 user 服务窄接口：群信息与群成员由 user 服务拥有，
// im 不直接读取群表（内存存储模式下也能跨进程正确工作）。
type UserDirectory interface {
	GetGroup(ctx context.Context, in *userpb.GroupReq, opts ...grpc.CallOption) (*userpb.GroupInfo, error)
	IsGroupMember(ctx context.Context, in *userpb.GroupMemberReq, opts ...grpc.CallOption) (*userpb.BoolResp, error)
	ListGroupMembersPage(ctx context.Context, in *userpb.MembersPageReq, opts ...grpc.CallOption) (*userpb.MembersPage, error)
}

// GatewayPusher 是 im 依赖的 gateway 推送窄接口。
type GatewayPusher interface {
	Push(ctx context.Context, addr string, payload []byte, targets []*gatewaypb.Target, excludeConnID string) (*gatewaypb.PushResp, error)
}

// deliveryTask 是入队的投递任务（JSON 序列化后存队列）。
type deliveryTask struct {
	MsgID        string `json:"msgId"`
	ConvID       string `json:"convId"`
	From         string `json:"from"`
	To           string `json:"to"` // 私聊为接收人 UID，群聊为群 GID
	GroupID      string `json:"groupId,omitempty"`
	MsgType      int    `json:"msgType"`
	Data         string `json:"data"`
	MediaKey     string `json:"mediaKey,omitempty"`  // 对象存储 key
	MediaName    string `json:"mediaName,omitempty"` // 文件名
	MediaSize    int64  `json:"mediaSize,omitempty"` // 字节数
	MediaMime    string `json:"mediaMime,omitempty"` // MIME 类型
	MediaURL     string `json:"mediaUrl,omitempty"`  // 外部 URL（无 key 时）
	TS           int64  `json:"ts"`
	ReqID        string `json:"reqId,omitempty"`
	SenderConnID string `json:"senderConnId,omitempty"`
}

// Engine 是 im 消息引擎。
type Engine struct {
	cfg     *config.Config
	store   store.Store
	routes  *route.Store
	users   UserDirectory
	gateway GatewayPusher
	media   *media.Service
	now     func() time.Time

	groupQueue queue.Queue
	shardQueue queue.Queue
	waiter     *waiter

	groupMu   sync.RWMutex
	groupKeys map[string]struct{}

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// New 创建消息引擎；mediaSvc 用于媒体消息（图片/语音/文件）的校验与签名 URL 生成。
func New(cfg *config.Config, st store.Store, routes *route.Store, users UserDirectory, gateway GatewayPusher, mediaSvc *media.Service, groupQueue, shardQueue queue.Queue) *Engine {
	return &Engine{
		cfg:        cfg,
		store:      st,
		routes:     routes,
		users:      users,
		gateway:    gateway,
		media:      mediaSvc,
		now:        time.Now,
		groupQueue: groupQueue,
		shardQueue: shardQueue,
		waiter:     newWaiter(),
		groupKeys:  make(map[string]struct{}),
	}
}

// Start 启动私聊分片消费者与群消息消费者。
func (e *Engine) Start(ctx context.Context) error {
	e.ctx, e.cancel = context.WithCancel(ctx)
	shards := e.cfg.Im.PrivateShards
	if shards <= 0 {
		shards = 16
	}
	for i := 0; i < shards; i++ {
		idx := i
		e.wg.Add(1)
		safego.Go(fmt.Sprintf("im.privateWorker.%d", idx), func() { e.privateWorker(idx) })
	}
	workers := e.cfg.Im.GroupQueueWorkers
	if workers <= 0 {
		workers = 4
	}
	for i := 0; i < workers; i++ {
		idx := i
		e.wg.Add(1)
		safego.Go(fmt.Sprintf("im.groupWorker.%d", idx), func() { e.groupWorker(idx, workers) })
	}
	logx.Infof("im 消息引擎启动：私聊分片 %d，群消费 worker %d", shards, workers)
	return nil
}

// Stop 停止消费者：取消上下文后不再取新消息，等待当前投递完成后退出。
func (e *Engine) Stop() error {
	if e.cancel != nil {
		e.cancel()
	}
	done := make(chan struct{})
	safego.Go("im.waitWorkers", func() {
		e.wg.Wait()
		close(done)
	})
	select {
	case <-done:
	case <-time.After(stopTimeout):
		logx.Errorf("im 消费者退出超时")
	}
	for _, q := range []queue.Queue{e.groupQueue, e.shardQueue} {
		if q != nil {
			if err := q.Close(); err != nil {
				logx.Errorf("关闭队列失败: %v", err)
			}
		}
	}
	return nil
}

// groupKey 返回群消息队列 key。
func groupKey(gid string) string { return groupQueuePrefix + gid }

// shardKey 返回私聊分片队列 key。
func shardKey(shard int) string { return shardQueuePrefix + strconv.Itoa(shard) }

// shardOf 依据接收人 UID 计算分片（同一接收人的消息固定在同一分片）。
func (e *Engine) shardOf(uid string) int {
	shards := e.cfg.Im.PrivateShards
	if shards <= 0 {
		shards = 16
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(uid))
	return int(h.Sum32() % uint32(shards))
}

// addGroupKey 记录一个活跃群队列 key。
func (e *Engine) addGroupKey(key string) {
	e.groupMu.Lock()
	e.groupKeys[key] = struct{}{}
	e.groupMu.Unlock()
}

// keysForWorker 返回哈希到指定 worker 的群队列 key 快照。
func (e *Engine) keysForWorker(worker, workers int) []string {
	e.groupMu.RLock()
	defer e.groupMu.RUnlock()
	out := make([]string, 0, len(e.groupKeys))
	for key := range e.groupKeys {
		h := fnv.New32a()
		_, _ = h.Write([]byte(key))
		if int(h.Sum32()%uint32(workers)) == worker {
			out = append(out, key)
		}
	}
	return out
}

// resolveConv 解析消息目标会话，返回 convID 与群 ID（私聊为空）。
//
// 群的存在性与成员关系通过 user rpc 校验，保证群数据的单一归属。
func (e *Engine) resolveConv(ctx context.Context, from, to string) (convID, gid string, err error) {
	if strings.HasPrefix(to, "g_") {
		if _, gErr := e.users.GetGroup(ctx, &userpb.GroupReq{Gid: to}); gErr != nil {
			return "", "", errs.New(errs.ErrGroupNotFound, "")
		}
		if from != systemSender {
			resp, mErr := e.users.IsGroupMember(ctx, &userpb.GroupMemberReq{Gid: to, Uid: from})
			if mErr != nil {
				return "", "", errs.New(errs.ErrInternal, "校验群成员失败")
			}
			if !resp.GetOk() {
				return "", "", errs.New(errs.ErrNotGroupMember, "")
			}
		}
		return conv.Group(to), to, nil
	}
	return conv.Private(from, to), "", nil
}

// prepareMedia 解析并校验媒体消息内容，返回媒体载荷与需要落库的 data 字段。
//
// 规则：
//   - 媒体消息必须能解析为媒体 JSON 或 http(s) URL；
//   - 引用本服务对象时 key 必须位于配置的 keyPrefix 下（可选 Stat 校验存在性）；
//   - 引用本服务对象时 data 落库为空串（读取时按 key 重新签名）；
//   - 外部 URL 时 data 落库为 URL 本身，便于历史与投递还原。
func (e *Engine) prepareMedia(ctx context.Context, data string) (*media.Payload, string, error) {
	if e.media == nil {
		return nil, "", errs.New(errs.ErrMediaUnavailable, "对象存储未初始化")
	}
	p, err := media.Parse(data)
	if err != nil {
		return nil, "", err
	}
	if p.Key != "" {
		if err := e.media.ValidateKey(p.Key); err != nil {
			return nil, "", err
		}
		if err := e.media.CheckObject(ctx, p.Key); err != nil {
			return nil, "", err
		}
		return p, "", nil
	}
	return p, p.URL, nil
}

// Push 处理发送消息请求。
//
// 流程：参数校验 → 解析会话 → 幂等事务（登记 + 落库）→ 入队 → 可选同步等待投递结果。
// 重复的 (from, reqId) 直接返回首次结果且不重复投递。
func (e *Engine) Push(ctx context.Context, in *impb.PushReq) (*impb.PushResp, error) {
	if in.GetFrom() == "" {
		return nil, errs.New(errs.ErrInvalidParam, "from 不能为空")
	}
	if in.GetTo() == "" {
		return nil, errs.New(errs.ErrInvalidParam, "to 不能为空")
	}
	if in.GetMsgType() < protocol.MsgTypeText || in.GetMsgType() > protocol.MsgTypeFile {
		return nil, errs.New(errs.ErrUnsupported, "msgType 只支持 1-4")
	}
	if e.cfg.Im.MaxDataBytes > 0 && len(in.GetData()) > e.cfg.Im.MaxDataBytes {
		return nil, errs.New(errs.ErrMessageTooBig, "")
	}
	reqID := in.GetReqId()
	if reqID == "" {
		// 管理推送未带 reqid 时生成一个，保证每次都是独立消息（不做去重）。
		reqID = idgen.MessageID()
	}
	convID, gid, err := e.resolveConv(ctx, in.GetFrom(), in.GetTo())
	if err != nil {
		return nil, err
	}
	msgType := int(in.GetMsgType())
	data := in.GetData()
	var mediaPayload *media.Payload
	if msgType != protocol.MsgTypeText {
		mediaPayload, data, err = e.prepareMedia(ctx, data)
		if err != nil {
			return nil, err
		}
	}
	msgID := idgen.MessageID()
	receiver := ""
	if gid == "" {
		receiver = in.GetTo()
	}
	rec := &store.IdemRecord{
		SenderID: in.GetFrom(),
		ReqID:    reqID,
		MsgID:    msgID,
		Status:   store.IdemStatusAccepted,
	}
	msg := &store.Message{
		MsgID:      msgID,
		ConvID:     convID,
		SenderID:   in.GetFrom(),
		ReceiverID: receiver,
		GroupID:    gid,
		MsgType:    msgType,
		Data:       data,
	}
	if mediaPayload != nil {
		msg.MediaKey = mediaPayload.Key
		msg.MediaName = mediaPayload.Name
		msg.MediaSize = mediaPayload.Size
		msg.MediaMime = mediaPayload.Mime
	}
	dup, err := e.store.Idem().Begin(ctx, rec, msg)
	if err != nil {
		logx.Errorf("幂等登记/落库失败: %v", err)
		return nil, errs.New(errs.ErrInternal, "消息保存失败")
	}
	if dup != nil {
		logx.Infof("重复消息已去重 from=%s reqid=%s msgid=%s", in.GetFrom(), reqID, dup.MsgID)
		return &impb.PushResp{
			MsgId:     dup.MsgID,
			ConvId:    convID,
			Accepted:  true,
			Duplicate: true,
		}, nil
	}

	task := &deliveryTask{
		MsgID:        msg.MsgID,
		ConvID:       convID,
		From:         in.GetFrom(),
		To:           in.GetTo(),
		GroupID:      gid,
		MsgType:      msgType,
		Data:         data,
		TS:           e.now().Unix(),
		ReqID:        reqID,
		SenderConnID: in.GetSenderConnId(),
	}
	if mediaPayload != nil {
		task.MediaKey = mediaPayload.Key
		task.MediaName = mediaPayload.Name
		task.MediaSize = mediaPayload.Size
		task.MediaMime = mediaPayload.Mime
		task.MediaURL = mediaPayload.URL
	}
	raw, err := json.Marshal(task)
	if err != nil {
		return nil, errs.New(errs.ErrInternal, "任务序列化失败")
	}

	var waitCh chan deliveryResult
	if in.GetWait() {
		waitCh = e.waiter.register(msg.MsgID)
		defer e.waiter.remove(msg.MsgID)
	}

	if gid != "" {
		key := groupKey(gid)
		if _, err := e.groupQueue.Push(ctx, key, raw); err != nil {
			logx.Errorf("群消息入队失败 gid=%s: %v", gid, err)
			_ = e.store.Idem().UpdateStatus(ctx, in.GetFrom(), reqID, store.IdemStatusFailed, "enqueue failed")
			return nil, errs.New(errs.ErrBusy, "消息队列繁忙，请稍后重试")
		}
		e.addGroupKey(key)
	} else {
		key := shardKey(e.shardOf(in.GetTo()))
		if _, err := e.shardQueue.Push(ctx, key, raw); err != nil {
			logx.Errorf("私聊消息入队失败 to=%s: %v", in.GetTo(), err)
			_ = e.store.Idem().UpdateStatus(ctx, in.GetFrom(), reqID, store.IdemStatusFailed, "enqueue failed")
			return nil, errs.New(errs.ErrBusy, "消息队列繁忙，请稍后重试")
		}
	}

	resp := &impb.PushResp{MsgId: msg.MsgID, ConvId: convID, Seq: msg.ID, Accepted: true}
	if waitCh == nil {
		resp.Pending = true
		return resp, nil
	}
	wait := time.Duration(e.cfg.Im.DeliveryWait) * time.Millisecond
	if wait <= 0 {
		wait = 2 * time.Second
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case result := <-waitCh:
		resp.Failed = result.Failed
		if len(result.Failed) > 0 {
			resp.Msg = errs.Message(errs.ErrDeliveryFailed)
		}
		return resp, nil
	case <-timer.C:
		resp.Pending = true
		return resp, nil
	case <-ctx.Done():
		resp.Pending = true
		return resp, nil
	}
}

// Pull 拉取历史消息（离线补偿）。
func (e *Engine) Pull(ctx context.Context, in *impb.PullReq) (*impb.PullResp, error) {
	if in.GetUid() == "" || in.GetConvId() == "" {
		return nil, errs.New(errs.ErrInvalidParam, "uid/convId 不能为空")
	}
	if conv.IsGroup(in.GetConvId()) {
		gid, ok := conv.GroupID(in.GetConvId())
		if !ok {
			return nil, errs.New(errs.ErrInvalidParam, "convId 非法")
		}
		resp, err := e.users.IsGroupMember(ctx, &userpb.GroupMemberReq{Gid: gid, Uid: in.GetUid()})
		if err != nil {
			if mapped := errs.FromGRPC(err); mapped.Code == errs.ErrGroupNotFound {
				return nil, mapped
			}
			return nil, errs.New(errs.ErrInternal, "校验群成员失败")
		}
		if !resp.GetOk() {
			return nil, errs.New(errs.ErrNotGroupMember, "")
		}
	} else {
		a, b, ok := conv.Peers(in.GetConvId())
		if !ok {
			return nil, errs.New(errs.ErrInvalidParam, "convId 非法")
		}
		if in.GetUid() != a && in.GetUid() != b {
			return nil, errs.New(errs.ErrForbidden, "无权查看该会话")
		}
	}
	limit := int(in.GetLimit())
	if limit <= 0 {
		limit = 50
	}
	if limit > 100 {
		limit = 100
	}
	msgs, err := e.store.Messages().ListByConv(ctx, in.GetConvId(), in.GetAfterId(), limit)
	if err != nil {
		logx.Errorf("查询历史消息失败: %v", err)
		return nil, errs.New(errs.ErrInternal, "查询历史消息失败")
	}
	out := make([]*impb.StoredMsg, 0, len(msgs))
	for _, m := range msgs {
		to := m.ReceiverID
		if m.GroupID != "" {
			to = m.GroupID
		}
		out = append(out, &impb.StoredMsg{
			Id:      m.ID,
			MsgId:   m.MsgID,
			ConvId:  m.ConvID,
			From:    m.SenderID,
			To:      to,
			MsgType: int32(m.MsgType),
			Data:    e.historyData(ctx, m),
			Ts:      m.CreatedAt.Unix(),
		})
	}
	return &impb.PullResp{Msgs: out}, nil
}

// historyData 构造历史消息的 data：媒体消息按存储对象重新生成带有效期的 URL。
func (e *Engine) historyData(ctx context.Context, m *store.Message) string {
	if m.MsgType == protocol.MsgTypeText {
		return m.Data
	}
	p := media.Payload{
		Key:  m.MediaKey,
		Name: m.MediaName,
		Size: m.MediaSize,
		Mime: m.MediaMime,
	}
	if p.Key == "" {
		p.URL = m.Data
	}
	if e.media == nil {
		return m.Data
	}
	data, err := e.media.Resolve(ctx, &p)
	if err != nil {
		logx.Errorf("历史媒体 URL 生成失败 msgId=%s: %v", m.MsgID, err)
		if encoded, encErr := p.Encode(); encErr == nil {
			return encoded
		}
		return m.Data
	}
	return data
}

// messageData 构造投递任务的 data：媒体消息按对象 key 生成新的签名 URL。
func (e *Engine) messageData(ctx context.Context, task *deliveryTask) string {
	if task.MsgType == protocol.MsgTypeText {
		return task.Data
	}
	p := media.Payload{
		Key:  task.MediaKey,
		URL:  task.MediaURL,
		Name: task.MediaName,
		Size: task.MediaSize,
		Mime: task.MediaMime,
	}
	if e.media == nil {
		return task.Data
	}
	data, err := e.media.Resolve(ctx, &p)
	if err != nil {
		logx.Errorf("投递媒体 URL 生成失败 msgId=%s: %v", task.MsgID, err)
		if encoded, encErr := p.Encode(); encErr == nil {
			return encoded
		}
		return task.Data
	}
	return data
}

// envelopePayload 构造下发给客户端的消息帧。
func (e *Engine) envelopePayload(ctx context.Context, task *deliveryTask) []byte {
	env := protocol.NewMessage(task.MsgID, task.From, task.To, task.MsgType, e.messageData(ctx, task), task.TS)
	raw, err := env.Marshal()
	if err != nil {
		logx.Errorf("序列化消息帧失败: %v", err)
		return nil
	}
	return raw
}

// groupTargets 把路由连接按网关地址分组为推送目标。
func groupTargets(conns []route.Conn) map[string][]*gatewaypb.Target {
	out := make(map[string][]*gatewaypb.Target)
	for _, c := range conns {
		if c.RpcAddr == "" {
			continue
		}
		out[c.RpcAddr] = append(out[c.RpcAddr], &gatewaypb.Target{Uid: c.UID, ConnId: c.ConnID})
	}
	return out
}

// errQueueEmpty 判断是否为队列空错误。
func errQueueEmpty(err error) bool {
	return errors.Is(err, queue.ErrEmpty)
}
