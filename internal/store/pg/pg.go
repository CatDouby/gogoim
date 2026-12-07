// Package pg 提供 store 的 PostgreSQL 实现。
//
// 由于 go-zero 的 sqlx 不支持 PostgreSQL 的 $n 占位符与批量语句，本实现直接使用
// database/sql + pgx v5 stdlib 驱动，SQL 全部显式书写，便于用 sqlmock 做单元测试。
//
// 并发控制：进程内不加锁，并发正确性由数据库事务（幂等登记 + 消息落库）与
// 唯一索引、行锁（SELECT ... FOR UPDATE）保证。
package pg

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"time"

	// 注册 pgx 的 database/sql 驱动（驱动名 "pgx"）。
	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib"

	"gogoim/internal/config"
	"gogoim/internal/store"
)

// schemaSQL 是内嵌的建表脚本，随二进制发布，启动时按需执行。
//
//go:embed schema.sql
var schemaSQL string

// Store 是 PostgreSQL 仓储实现。
type Store struct {
	db      *sql.DB
	users   *userRepo
	friends *friendRepo
	groups  *groupRepo
	msgs    *messageRepo
	idem    *idemRepo
}

// 编译期断言：PG 实现满足 store.Store 接口。
var _ store.Store = (*Store)(nil)

// New 创建 PostgreSQL 仓储并校验连接。
func New(cfg config.PostgresConf) (*Store, error) {
	db, err := sql.Open("pgx", cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("打开 PostgreSQL 连接失败: %w", err)
	}
	if cfg.MaxOpen > 0 {
		db.SetMaxOpenConns(cfg.MaxOpen)
	}
	if cfg.MaxIdle > 0 {
		db.SetMaxIdleConns(cfg.MaxIdle)
	}
	if cfg.ConnMaxLifetime > 0 {
		db.SetConnMaxLifetime(time.Duration(cfg.ConnMaxLifetime) * time.Second)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("连接 PostgreSQL 失败: %w", err)
	}
	s := &Store{db: db}
	s.users = &userRepo{db: db}
	s.friends = &friendRepo{db: db}
	s.groups = &groupRepo{db: db}
	s.msgs = &messageRepo{db: db}
	s.idem = &idemRepo{db: db}
	return s, nil
}

// Users 返回用户仓储。
func (s *Store) Users() store.UserStore { return s.users }

// Friends 返回好友仓储。
func (s *Store) Friends() store.FriendStore { return s.friends }

// Groups 返回群组仓储。
func (s *Store) Groups() store.GroupStore { return s.groups }

// Messages 返回消息仓储。
func (s *Store) Messages() store.MessageStore { return s.msgs }

// Idem 返回幂等仓储。
func (s *Store) Idem() store.IdemStore { return s.idem }

// Migrate 执行内嵌的建表脚本（语句幂等，可重复执行）。
func (s *Store) Migrate(ctx context.Context) error {
	for _, stmt := range splitStatements(schemaSQL) {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("执行迁移失败: %w; SQL: %s", err, stmt)
		}
	}
	return nil
}

// Close 关闭数据库连接池。
func (s *Store) Close() error { return s.db.Close() }

// splitStatements 按行把 schema 脚本拆成单条语句。
//
// 说明：脚本中不含存储过程/函数（无 $$ 引用），因此以"行尾分号"判断语句结束是安全的；
// 同时过滤 "--" 注释行，避免注释中的分号干扰。
func splitStatements(script string) []string {
	var (
		out []string
		cur strings.Builder
	)
	for _, line := range strings.Split(script, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "--") {
			continue
		}
		cur.WriteString(line)
		cur.WriteString("\n")
		if strings.HasSuffix(trimmed, ";") {
			out = append(out, strings.TrimSpace(cur.String()))
			cur.Reset()
		}
	}
	if rest := strings.TrimSpace(cur.String()); rest != "" {
		out = append(out, rest)
	}
	return out
}

// mapError 把数据库错误映射为仓储层语义错误。
func mapError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return store.ErrNotFound
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "23505": // unique_violation
			return store.ErrDuplicate
		case "23503": // foreign_key_violation
			return store.ErrNotFound
		case "23514", "22001": // check_violation / string_data_right_truncation
			return fmt.Errorf("数据校验失败: %w", err)
		}
	}
	return err
}

// nullableTime 把 time.Time 转为可空参数（零值 -> nil）。
func nullableTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}
