// 本文件实现群组仓储的 PostgreSQL 版本。
package pg

import (
	"context"
	"database/sql"
	"time"

	"gogoim/internal/store"
)

// groupColumns 是群组表查询列。
const groupColumns = `gid, name, owner_uid, member_max, member_count, created_at, updated_at`

// groupRepo 是群组仓储的 PG 实现。
type groupRepo struct{ db *sql.DB }

// scanGroup 把一行群组数据扫描为模型。
func scanGroup(sc scanner) (*store.Group, error) {
	var g store.Group
	if err := sc.Scan(&g.GID, &g.Name, &g.OwnerUID, &g.MemberMax, &g.MemberCount, &g.CreatedAt, &g.UpdatedAt); err != nil {
		return nil, mapError(err)
	}
	return &g, nil
}

// Create 创建群组并写入成员（owner 自动加入），事务内重算成员数量。
func (r *groupRepo) Create(ctx context.Context, g *store.Group, memberIDs []string) error {
	ts := time.Now()
	g.CreatedAt, g.UpdatedAt = ts, ts
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return mapError(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `INSERT INTO groups (gid, name, owner_uid, member_max, member_count, created_at, updated_at)
		VALUES ($1, $2, $3, $4, 0, $5, $6)`, g.GID, g.Name, g.OwnerUID, g.MemberMax, ts, ts); err != nil {
		return mapError(err)
	}
	seen := make(map[string]struct{}, len(memberIDs)+1)
	members := make([]string, 0, len(memberIDs)+1)
	appendMember := func(uid string) {
		if uid == "" {
			return
		}
		if _, ok := seen[uid]; ok {
			return
		}
		seen[uid] = struct{}{}
		members = append(members, uid)
	}
	appendMember(g.OwnerUID)
	for _, uid := range memberIDs {
		appendMember(uid)
	}
	for _, uid := range members {
		if _, err := tx.ExecContext(ctx, `INSERT INTO group_members (group_id, uid, role)
			VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, g.GID, uid, memberRole(uid, g.OwnerUID)); err != nil {
			return mapError(err)
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE groups
		SET member_count = (SELECT count(*) FROM group_members WHERE group_id = $1)
		WHERE gid = $1`, g.GID); err != nil {
		return mapError(err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT member_count FROM groups WHERE gid = $1`, g.GID).Scan(&g.MemberCount); err != nil {
		return mapError(err)
	}
	return mapError(tx.Commit())
}

// memberRole 返回成员角色：群主为 1，其余为 0。
func memberRole(uid, ownerUID string) int {
	if uid == ownerUID {
		return 1
	}
	return 0
}

// Get 查询群组信息。
func (r *groupRepo) Get(ctx context.Context, gid string) (*store.Group, error) {
	row := r.db.QueryRowContext(ctx, `SELECT `+groupColumns+` FROM groups WHERE gid = $1`, gid)
	return scanGroup(row)
}

// Delete 删除群组（群成员由外键级联删除）。
func (r *groupRepo) Delete(ctx context.Context, gid string) error {
	res, err := r.db.ExecContext(ctx, `DELETE FROM groups WHERE gid = $1`, gid)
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

// Join 加入群组：行锁住群组行后校验人数上限，避免并发超员。
func (r *groupRepo) Join(ctx context.Context, gid, uid string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return mapError(err)
	}
	defer func() { _ = tx.Rollback() }()
	var memberCount, memberMax int
	if err := tx.QueryRowContext(ctx, `SELECT member_count, member_max FROM groups WHERE gid = $1 FOR UPDATE`, gid).
		Scan(&memberCount, &memberMax); err != nil {
		return mapError(err)
	}
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM group_members WHERE group_id = $1 AND uid = $2)`, gid, uid).
		Scan(&exists); err != nil {
		return mapError(err)
	}
	if exists {
		return mapError(tx.Commit())
	}
	if memberCount >= memberMax {
		return store.ErrGroupFull
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO group_members (group_id, uid, role) VALUES ($1, $2, 0)`, gid, uid); err != nil {
		return mapError(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE groups SET member_count = member_count + 1, updated_at = now() WHERE gid = $1`, gid); err != nil {
		return mapError(err)
	}
	return mapError(tx.Commit())
}

// Quit 退出群组。
func (r *groupRepo) Quit(ctx context.Context, gid, uid string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return mapError(err)
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, `DELETE FROM group_members WHERE group_id = $1 AND uid = $2`, gid, uid)
	if err != nil {
		return mapError(err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return store.ErrNotMember
	}
	if _, err := tx.ExecContext(ctx, `UPDATE groups SET member_count = GREATEST(member_count - 1, 0), updated_at = now() WHERE gid = $1`, gid); err != nil {
		return mapError(err)
	}
	return mapError(tx.Commit())
}

// IsMember 判断是否群成员。
func (r *groupRepo) IsMember(ctx context.Context, gid, uid string) (bool, error) {
	var exists bool
	err := r.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM group_members WHERE group_id = $1 AND uid = $2)`, gid, uid).
		Scan(&exists)
	if err != nil {
		return false, mapError(err)
	}
	return exists, nil
}

// ListMembersPage 按加入时间分页返回成员 UID。
func (r *groupRepo) ListMembersPage(ctx context.Context, gid string, offset, limit int) ([]string, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT uid FROM group_members
		WHERE group_id = $1 ORDER BY created_at, uid LIMIT $2 OFFSET $3`, gid, limit, offset)
	if err != nil {
		return nil, mapError(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var uid string
		if err := rows.Scan(&uid); err != nil {
			return nil, mapError(err)
		}
		out = append(out, uid)
	}
	return out, mapError(rows.Err())
}

// ListByUser 返回用户加入的群组。
func (r *groupRepo) ListByUser(ctx context.Context, uid string) ([]*store.Group, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT g.gid, g.name, g.owner_uid, g.member_max, g.member_count, g.created_at, g.updated_at
		FROM groups g JOIN group_members m ON g.gid = m.group_id
		WHERE m.uid = $1 ORDER BY g.created_at`, uid)
	if err != nil {
		return nil, mapError(err)
	}
	defer rows.Close()
	var out []*store.Group
	for rows.Next() {
		g, err := scanGroup(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, mapError(rows.Err())
}
