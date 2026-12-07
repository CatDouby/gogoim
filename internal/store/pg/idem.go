// 本文件实现幂等仓储的 PostgreSQL 版本。
//
// 核心语义：Begin 在**同一个事务**里先登记幂等键（主键冲突即重复），只有首次请求才会
// 写入消息，从而保证"重复发送相同消息只成功一次、不重复投递"。
package pg

import (
	"context"
	"database/sql"
	"time"

	"gogoim/internal/store"
)

// idemRepo 是幂等仓储的 PG 实现。
type idemRepo struct{ db *sql.DB }

// idemColumns 是幂等表查询列。
const idemColumns = `sender_id, reqid, msg_id, status, result, created_at, updated_at`

// scanIdem 把一行幂等记录扫描为模型。
func scanIdem(sc scanner) (*store.IdemRecord, error) {
	var rec store.IdemRecord
	if err := sc.Scan(&rec.SenderID, &rec.ReqID, &rec.MsgID, &rec.Status, &rec.Result, &rec.CreatedAt, &rec.UpdatedAt); err != nil {
		return nil, mapError(err)
	}
	return &rec, nil
}

// Begin 在单事务内登记幂等键并写入消息。
func (r *idemRepo) Begin(ctx context.Context, rec *store.IdemRecord, msg *store.Message) (*store.IdemRecord, error) {
	ts := time.Now()
	rec.CreatedAt, rec.UpdatedAt = ts, ts
	if rec.Status == 0 {
		rec.Status = store.IdemStatusAccepted
	}
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = ts
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, mapError(err)
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, `INSERT INTO idempotency (sender_id, reqid, msg_id, status, result, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (sender_id, reqid) DO NOTHING`,
		rec.SenderID, rec.ReqID, rec.MsgID, rec.Status, rec.Result, rec.CreatedAt, rec.UpdatedAt)
	if err != nil {
		return nil, mapError(err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return nil, err
	}
	if affected == 0 {
		// 已存在：读取首个请求的记录，调用方据此返回原结果且不重复投递。
		dup, err := scanIdem(tx.QueryRowContext(ctx,
			`SELECT `+idemColumns+` FROM idempotency WHERE sender_id = $1 AND reqid = $2`,
			rec.SenderID, rec.ReqID))
		if err != nil {
			return nil, err
		}
		return dup, nil
	}
	if err := tx.QueryRowContext(ctx, `INSERT INTO messages
			(msg_id, conv_id, sender_id, receiver_id, group_id, msg_type, data,
			 media_key, media_name, media_size, media_mime, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $12) RETURNING id`,
		msg.MsgID, msg.ConvID, msg.SenderID, msg.ReceiverID, msg.GroupID, msg.MsgType, msg.Data,
		msg.MediaKey, msg.MediaName, msg.MediaSize, msg.MediaMime, msg.CreatedAt).
		Scan(&msg.ID); err != nil {
		return nil, mapError(err)
	}
	if err := tx.Commit(); err != nil {
		return nil, mapError(err)
	}
	return nil, nil
}

// UpdateStatus 更新幂等记录状态与结果摘要。
func (r *idemRepo) UpdateStatus(ctx context.Context, senderID, reqID string, status int, result string) error {
	res, err := r.db.ExecContext(ctx, `UPDATE idempotency
		SET status = $3, result = $4, updated_at = now()
		WHERE sender_id = $1 AND reqid = $2`, senderID, reqID, status, result)
	if err != nil {
		return mapError(err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return store.ErrNotFound
	}
	return nil
}

// Get 查询幂等记录。
func (r *idemRepo) Get(ctx context.Context, senderID, reqID string) (*store.IdemRecord, error) {
	return scanIdem(r.db.QueryRowContext(ctx,
		`SELECT `+idemColumns+` FROM idempotency WHERE sender_id = $1 AND reqid = $2`, senderID, reqID))
}
