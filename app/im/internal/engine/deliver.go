// 本文件实现 im 消费者与投递逻辑（私聊单发、群聊读扩散分批扇出）。
package engine

import (
	"context"
	"encoding/json"
	"time"

	"github.com/zeromicro/go-zero/core/logx"

	gatewaypb "gogoim/app/gateway/rpc/pb"
	impb "gogoim/app/im/rpc/pb"
	userpb "gogoim/app/user/rpc/pb"
	"gogoim/internal/queue"
	"gogoim/internal/store"
)

// privateWorker 消费单个私聊分片队列。
func (e *Engine) privateWorker(idx int) {
	defer e.wg.Done()
	key := shardKey(idx)
	for {
		if e.ctx.Err() != nil {
			return
		}
		item, err := e.shardQueue.Pop(e.ctx, key, popWait)
		if err != nil {
			if e.ctx.Err() != nil {
				return
			}
			if errQueueEmpty(err) {
				continue
			}
			logx.Errorf("私聊队列 %s 出队失败: %v", key, err)
			continue
		}
		e.consume(e.shardQueue, item)
	}
}

// groupWorker 消费分配给自己的群队列；群 key 按 hash 稳定分配到固定 worker，
// 避免"每群一个 goroutine"造成的 worker 暴增。
func (e *Engine) groupWorker(idx, workers int) {
	defer e.wg.Done()
	for {
		if e.ctx.Err() != nil {
			return
		}
		keys := e.keysForWorker(idx, workers)
		if len(keys) == 0 {
			select {
			case <-e.ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
			continue
		}
		processed := false
		for _, key := range keys {
			item, err := e.groupQueue.Pop(e.ctx, key, 50*time.Millisecond)
			if err != nil {
				if e.ctx.Err() != nil {
					return
				}
				if errQueueEmpty(err) {
					continue
				}
				logx.Errorf("群队列 %s 出队失败: %v", key, err)
				continue
			}
			processed = true
			e.consume(e.groupQueue, item)
			if e.ctx.Err() != nil {
				return
			}
		}
		if !processed {
			select {
			case <-e.ctx.Done():
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
}

// consume 处理一条投递任务：投递 → ACK → 唤醒等待者 → 更新幂等状态。
func (e *Engine) consume(q queue.Queue, item *queue.Item) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var task deliveryTask
	if err := json.Unmarshal(item.Payload, &task); err != nil {
		logx.Errorf("投递任务反序列化失败: %v", err)
		if ackErr := q.Ack(ctx, item.Key, item); ackErr != nil {
			logx.Errorf("ACK 失败: %v", ackErr)
		}
		return
	}
	result := e.deliver(ctx, &task)
	if err := q.Ack(ctx, item.Key, item); err != nil {
		logx.Errorf("ACK 失败 key=%s id=%s: %v", item.Key, item.ID, err)
	}
	e.waiter.complete(task.MsgID, result)
	e.finishIdem(ctx, &task, result)
}

// finishIdem 把投递结果写入幂等记录（状态 + 失败列表摘要）。
func (e *Engine) finishIdem(ctx context.Context, task *deliveryTask, result deliveryResult) {
	if task.ReqID == "" {
		return
	}
	status := store.IdemStatusDelivered
	summary := "{}"
	if len(result.Failed) > 0 {
		status = store.IdemStatusFailed
		if raw, err := json.Marshal(map[string]any{"failed": result.Failed}); err == nil {
			summary = string(raw)
		}
	}
	if err := e.store.Idem().UpdateStatus(ctx, task.From, task.ReqID, status, summary); err != nil {
		logx.Errorf("更新幂等状态失败 from=%s reqid=%s: %v", task.From, task.ReqID, err)
	}
}

// deliver 分发到私聊/群聊投递。
func (e *Engine) deliver(ctx context.Context, task *deliveryTask) deliveryResult {
	if task.GroupID != "" {
		return e.deliverGroup(ctx, task)
	}
	return e.deliverPrivate(ctx, task)
}

// deliverPrivate 私聊投递：查接收人路由，按网关分组推送。
func (e *Engine) deliverPrivate(ctx context.Context, task *deliveryTask) deliveryResult {
	conns, err := e.routes.List(ctx, task.To)
	if err != nil {
		logx.Errorf("查询接收人路由失败 uid=%s: %v", task.To, err)
		return deliveryResult{Failed: []*impb.FailedTarget{{Uid: task.To, Reason: "路由查询失败"}}}
	}
	if len(conns) == 0 {
		// 接收人离线：消息已落库，客户端重连后走历史拉取。
		return deliveryResult{}
	}
	payload := e.envelopePayload(ctx, task)
	if payload == nil {
		return deliveryResult{Failed: []*impb.FailedTarget{{Uid: task.To, Reason: "消息序列化失败"}}}
	}
	var failed []*impb.FailedTarget
	for addr, targets := range groupTargets(conns) {
		resp, err := e.gateway.Push(ctx, addr, payload, targets, "")
		if err != nil {
			logx.Errorf("推送失败 addr=%s uid=%s: %v", addr, task.To, err)
			for _, t := range targets {
				failed = append(failed, &impb.FailedTarget{Uid: t.GetUid(), Reason: "网关不可达"})
			}
			continue
		}
		for _, f := range resp.GetFailed() {
			failed = append(failed, &impb.FailedTarget{Uid: f.GetUid(), Reason: f.GetReason()})
		}
	}
	return deliveryResult{Failed: failed}
}

// deliverGroup 群聊投递：按 groupMemberBatchNum 分批拉取成员并扇出（读扩散，在线推、离线拉）。
func (e *Engine) deliverGroup(ctx context.Context, task *deliveryTask) deliveryResult {
	batch := e.cfg.Im.GroupMemberBatchNum
	if batch <= 0 {
		batch = 200
	}
	payload := e.envelopePayload(ctx, task)
	if payload == nil {
		return deliveryResult{Failed: []*impb.FailedTarget{{Uid: task.GroupID, Reason: "消息序列化失败"}}}
	}
	var failed []*impb.FailedTarget
	for offset := 0; ; offset += batch {
		page, err := e.users.ListGroupMembersPage(ctx, &userpb.MembersPageReq{
			Gid: task.GroupID, Offset: int32(offset), Limit: int32(batch),
		})
		if err != nil {
			logx.Errorf("查询群成员失败 gid=%s offset=%d: %v", task.GroupID, offset, err)
			failed = append(failed, &impb.FailedTarget{Uid: task.GroupID, Reason: "查询群成员失败"})
			break
		}
		uids := page.GetUids()
		if len(uids) == 0 {
			break
		}
		byGateway := make(map[string][]*gatewaypb.Target)
		for _, uid := range uids {
			conns, listErr := e.routes.List(ctx, uid)
			if listErr != nil {
				failed = append(failed, &impb.FailedTarget{Uid: uid, Reason: "路由查询失败"})
				continue
			}
			for _, c := range conns {
				if c.RpcAddr == "" {
					continue
				}
				byGateway[c.RpcAddr] = append(byGateway[c.RpcAddr], &gatewaypb.Target{Uid: uid, ConnId: c.ConnID})
			}
		}
		for addr, targets := range byGateway {
			// 排除发送方当前连接，避免同一条消息在发送端重复显示（发送端会收到业务 ACK）。
			resp, pushErr := e.gateway.Push(ctx, addr, payload, targets, task.SenderConnID)
			if pushErr != nil {
				logx.Errorf("群推送失败 addr=%s gid=%s: %v", addr, task.GroupID, pushErr)
				for _, t := range targets {
					failed = append(failed, &impb.FailedTarget{Uid: t.GetUid(), Reason: "网关不可达"})
				}
				continue
			}
			for _, f := range resp.GetFailed() {
				failed = append(failed, &impb.FailedTarget{Uid: f.GetUid(), Reason: f.GetReason()})
			}
		}
		if len(uids) < batch {
			break
		}
	}
	if len(failed) > maxFailedReport {
		failed = failed[:maxFailedReport]
	}
	return deliveryResult{Failed: failed}
}
