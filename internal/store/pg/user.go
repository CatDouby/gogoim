// 本文件实现用户仓储的 PostgreSQL 版本。
package pg

import (
	"context"
	"database/sql"
	"time"

	"gogoim/internal/store"
)

// userColumns 是用户表查询列，保持 Create/Get/List 一致。
const userColumns = `uid, name, pass_hash, phone, email, avatar, status, online, created_at, updated_at, last_login_at`

// userRepo 是用户仓储的 PG 实现。
type userRepo struct{ db *sql.DB }

// scanner 抽象 QueryRow 与 Rows，便于复用扫描逻辑。
type scanner interface {
	Scan(dest ...any) error
}

// scanUser 把一行用户数据扫描为模型。
func scanUser(sc scanner) (*store.User, error) {
	var (
		u    store.User
		last sql.NullTime
	)
	err := sc.Scan(&u.UID, &u.Name, &u.PassHash, &u.Phone, &u.Email, &u.Avatar,
		&u.Status, &u.Online, &u.CreatedAt, &u.UpdatedAt, &last)
	if err != nil {
		return nil, mapError(err)
	}
	if last.Valid {
		u.LastLoginAt = last.Time
	}
	return &u, nil
}

// Create 创建用户；用户名或 UID 重复返回 ErrDuplicate。
func (r *userRepo) Create(ctx context.Context, u *store.User) error {
	ts := time.Now()
	u.CreatedAt, u.UpdatedAt = ts, ts
	_, err := r.db.ExecContext(ctx, `INSERT INTO users (uid, name, pass_hash, phone, email, avatar, status, online, created_at, updated_at, last_login_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
		u.UID, u.Name, u.PassHash, u.Phone, u.Email, u.Avatar, u.Status, u.Online,
		u.CreatedAt, u.UpdatedAt, nullableTime(u.LastLoginAt))
	return mapError(err)
}

// Delete 删除用户（好友与群成员关系由外键级联删除）。
func (r *userRepo) Delete(ctx context.Context, uid string) error {
	res, err := r.db.ExecContext(ctx, `DELETE FROM users WHERE uid = $1`, uid)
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

// GetByUID 按 UID 查询用户。
func (r *userRepo) GetByUID(ctx context.Context, uid string) (*store.User, error) {
	row := r.db.QueryRowContext(ctx, `SELECT `+userColumns+` FROM users WHERE uid = $1`, uid)
	return scanUser(row)
}

// GetByName 按用户名查询用户。
func (r *userRepo) GetByName(ctx context.Context, name string) (*store.User, error) {
	row := r.db.QueryRowContext(ctx, `SELECT `+userColumns+` FROM users WHERE name = $1`, name)
	return scanUser(row)
}

// List 按用户名关键字模糊查询（ILIKE），按创建时间倒序。
func (r *userRepo) List(ctx context.Context, keyword string, offset, limit int) ([]*store.User, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT `+userColumns+` FROM users
		WHERE ($1 = '' OR name ILIKE '%' || $1 || '%')
		ORDER BY created_at DESC LIMIT $2 OFFSET $3`, keyword, limit, offset)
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

// UpdateOnline 更新在线状态，可选更新最后登录时间。
func (r *userRepo) UpdateOnline(ctx context.Context, uid string, online int, lastLoginAt *time.Time) error {
	var last any
	if lastLoginAt != nil {
		last = *lastLoginAt
	}
	res, err := r.db.ExecContext(ctx, `UPDATE users
		SET online = $2, last_login_at = COALESCE($3, last_login_at), updated_at = now()
		WHERE uid = $1`, uid, online, last)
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

// UpdateStatus 更新用户控制状态。
func (r *userRepo) UpdateStatus(ctx context.Context, uid string, status int) error {
	res, err := r.db.ExecContext(ctx, `UPDATE users SET status = $2, updated_at = now() WHERE uid = $1`, uid, status)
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
