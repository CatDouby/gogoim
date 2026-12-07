// 本文件实现消息仓储的 PostgreSQL 版本。
package pg

import (
	"context"
	"database/sql"

	"gogoim/internal/store"
)

// messageRepo 是消息仓储的 PG 实现。
type messageRepo struct{ db *sql.DB }

// listByConvSQL 是历史消息拉取语句；id 为全局自增主键，作为会话内的游标。
const listByConvSQL = `SELECT id, msg_id, conv_id, sender_id, receiver_id, group_id, msg_type, data,
	media_key, media_name, media_size, media_mime, created_at
	FROM messages WHERE conv_id = $1 AND id > $2 ORDER BY id LIMIT $3`

// ListByConv 按会话与游标（id > afterID）升序拉取历史消息。
func (r *messageRepo) ListByConv(ctx context.Context, convID string, afterID int64, limit int) ([]*store.Message, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := r.db.QueryContext(ctx, listByConvSQL, convID, afterID, limit)
	if err != nil {
		return nil, mapError(err)
	}
	defer rows.Close()
	var out []*store.Message
	for rows.Next() {
		var m store.Message
		if err := rows.Scan(&m.ID, &m.MsgID, &m.ConvID, &m.SenderID, &m.ReceiverID, &m.GroupID,
			&m.MsgType, &m.Data, &m.MediaKey, &m.MediaName, &m.MediaSize, &m.MediaMime, &m.CreatedAt); err != nil {
			return nil, mapError(err)
		}
		out = append(out, &m)
	}
	return out, mapError(rows.Err())
}
