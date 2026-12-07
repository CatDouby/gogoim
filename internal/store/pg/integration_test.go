// 真实 PostgreSQL 集成测试：仅在设置 GOGOIM_PG_DSN 时执行（默认跳过）。
package pg

import (
	"context"
	"fmt"
	"time"

	"gogoim/internal/config"
	"gogoim/internal/store"
)

// runIntegration 对真实 PG 依次验证迁移、用户、群组、幂等与消息历史。
func runIntegration(dsn string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := New(config.PostgresConf{DSN: dsn, Driver: "postgres", AutoMigrate: true})
	if err != nil {
		return err
	}
	defer s.Close()
	if err := s.Migrate(ctx); err != nil {
		return err
	}
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	owner := &store.User{UID: "u_it_" + suffix, Name: "it_owner_" + suffix, PassHash: "h"}
	member := &store.User{UID: "u_it_m_" + suffix, Name: "it_member_" + suffix, PassHash: "h"}
	for _, u := range []*store.User{owner, member} {
		if err := s.Users().Create(ctx, u); err != nil {
			return fmt.Errorf("建用户: %w", err)
		}
	}
	if err := s.Users().Create(ctx, &store.User{UID: "u_it_dup_" + suffix, Name: owner.Name, PassHash: "h"}); err != store.ErrDuplicate {
		return fmt.Errorf("重名应 ErrDuplicate: %w", err)
	}
	if err := s.Friends().Add(ctx, owner.UID, member.UID); err != nil {
		return fmt.Errorf("加好友: %w", err)
	}
	g := &store.Group{GID: "g_it_" + suffix, Name: "集成测试群", OwnerUID: owner.UID, MemberMax: 3}
	if err := s.Groups().Create(ctx, g, []string{member.UID}); err != nil {
		return fmt.Errorf("建群: %w", err)
	}
	if g.MemberCount != 2 {
		return fmt.Errorf("成员数应为 2: %d", g.MemberCount)
	}
	if err := s.Groups().Quit(ctx, g.GID, member.UID); err != nil {
		return fmt.Errorf("退群: %w", err)
	}
	if err := s.Groups().Join(ctx, g.GID, member.UID); err != nil {
		return fmt.Errorf("加群: %w", err)
	}
	msg := &store.Message{MsgID: "m_it_" + suffix, ConvID: "p:" + owner.UID + ":" + member.UID,
		SenderID: owner.UID, ReceiverID: member.UID, MsgType: 1, Data: "hello"}
	rec := &store.IdemRecord{SenderID: owner.UID, ReqID: "r_it_" + suffix, MsgID: msg.MsgID}
	dup, err := s.Idem().Begin(ctx, rec, msg)
	if err != nil || dup != nil {
		return fmt.Errorf("首次幂等登记: %v %+v", err, dup)
	}
	if msg.ID == 0 {
		return fmt.Errorf("消息主键未分配")
	}
	dup, err = s.Idem().Begin(ctx, &store.IdemRecord{SenderID: rec.SenderID, ReqID: rec.ReqID, MsgID: "m_other"},
		&store.Message{MsgID: "m_other", ConvID: msg.ConvID, SenderID: owner.UID, MsgType: 1})
	if err != nil || dup == nil || dup.MsgID != msg.MsgID {
		return fmt.Errorf("重复请求应返回原记录: %v %+v", err, dup)
	}
	// 媒体消息：验证 media_* 列（旧库通过 ALTER TABLE 幂等补列）可读写。
	mediaMsg := &store.Message{
		MsgID: "m_it_media_" + suffix, ConvID: msg.ConvID, SenderID: owner.UID, ReceiverID: member.UID,
		MsgType: 2, MediaKey: "im/" + owner.UID + "/2026/12/test.png", MediaName: "test.png",
		MediaSize: 1024, MediaMime: "image/png",
	}
	mediaRec := &store.IdemRecord{SenderID: owner.UID, ReqID: "r_it_media_" + suffix, MsgID: mediaMsg.MsgID}
	if dup, err := s.Idem().Begin(ctx, mediaRec, mediaMsg); err != nil || dup != nil {
		return fmt.Errorf("媒体消息落库失败: %v %+v", err, dup)
	}
	if mediaMsg.ID == 0 {
		return fmt.Errorf("媒体消息主键未分配")
	}
	msgs, err := s.Messages().ListByConv(ctx, msg.ConvID, 0, 10)
	if err != nil || len(msgs) != 2 {
		return fmt.Errorf("历史消息应为 2 条: %v %d", err, len(msgs))
	}
	var foundMedia bool
	for _, item := range msgs {
		if item.MsgID != mediaMsg.MsgID {
			continue
		}
		foundMedia = true
		if item.MsgType != 2 || item.MediaKey != mediaMsg.MediaKey || item.MediaName != "test.png" ||
			item.MediaSize != 1024 || item.MediaMime != "image/png" {
			return fmt.Errorf("媒体字段不一致: %+v", item)
		}
	}
	if !foundMedia {
		return fmt.Errorf("历史消息中未找到媒体消息")
	}
	if err := s.Users().Delete(ctx, member.UID); err != nil {
		return fmt.Errorf("删用户: %w", err)
	}
	return nil
}
