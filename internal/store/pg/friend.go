// 本文件实现好友关系仓储的 PostgreSQL 版本。
package pg

import (
	"context"
	"database/sql"

	"gogoim/internal/store"
)

// friendRepo 是好友仓储的 PG 实现。
type friendRepo struct{ db *sql.DB }

// Add 建立双向好友关系；已存在返回 ErrDuplicate，用户不存在返回 ErrNotFound。
func (r *friendRepo) Add(ctx context.Context, userID, friendID string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return mapError(err)
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, `INSERT INTO friendships (user_id, friend_id, status)
		VALUES ($1, $2, 1), ($2, $1, 1) ON CONFLICT DO NOTHING`, userID, friendID)
	if err != nil {
		return mapError(err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return store.ErrDuplicate
	}
	return mapError(tx.Commit())
}

// Remove 解除双向好友关系；不存在返回 ErrNotFound。
func (r *friendRepo) Remove(ctx context.Context, userID, friendID string) error {
	res, err := r.db.ExecContext(ctx, `DELETE FROM friendships
		WHERE (user_id = $1 AND friend_id = $2) OR (user_id = $2 AND friend_id = $1)`, userID, friendID)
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

// List 返回好友用户信息。
func (r *friendRepo) List(ctx context.Context, userID string) ([]*store.User, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT u.uid, u.name, u.pass_hash, u.phone, u.email, u.avatar,
			u.status, u.online, u.created_at, u.updated_at, u.last_login_at
		FROM users u JOIN friendships f ON u.uid = f.friend_id
		WHERE f.user_id = $1 ORDER BY u.name`, userID)
	if err != nil {
		return nil, mapError(err)
	}
	defer rows.Close()
	var out []*store.User
	for rows.Next() {
		u, err := scanUser(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, mapError(rows.Err())
}

// ListIDs 返回好友 UID 列表。
func (r *friendRepo) ListIDs(ctx context.Context, userID string) ([]string, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT friend_id FROM friendships WHERE user_id = $1 ORDER BY friend_id`, userID)
	if err != nil {
		return nil, mapError(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, mapError(err)
		}
		out = append(out, id)
	}
	return out, mapError(rows.Err())
}

// AreFriends 判断两人是否为好友。
func (r *friendRepo) AreFriends(ctx context.Context, a, b string) (bool, error) {
	var exists bool
	err := r.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM friendships WHERE user_id = $1 AND friend_id = $2)`, a, b).Scan(&exists)
	if err != nil {
		return false, mapError(err)
	}
	return exists, nil
}
