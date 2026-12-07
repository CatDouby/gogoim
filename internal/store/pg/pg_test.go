// Package pg 的单元测试：使用 sqlmock 校验 SQL 形状与错误映射，不依赖真实 PostgreSQL。
package pg

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jackc/pgx/v5/pgconn"

	"gogoim/internal/store"
)

// newMock 创建 sqlmock 与仅含 mock 连接的 Store。
func newMock(t *testing.T) (*Store, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("创建 sqlmock 失败: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	s := &Store{db: db}
	s.users = &userRepo{db: db}
	s.friends = &friendRepo{db: db}
	s.groups = &groupRepo{db: db}
	s.msgs = &messageRepo{db: db}
	s.idem = &idemRepo{db: db}
	return s, mock
}

// TestSplitStatements 校验建表脚本拆分逻辑。
func TestSplitStatements(t *testing.T) {
	stmts := splitStatements(schemaSQL)
	if len(stmts) < 10 {
		t.Fatalf("建表语句数量异常: %d", len(stmts))
	}
	for _, stmt := range stmts {
		if strings.HasPrefix(strings.TrimSpace(stmt), "--") {
			t.Fatalf("整行注释不应作为独立语句: %s", stmt)
		}
		if !strings.HasSuffix(stmt, ";") {
			t.Fatalf("语句未以分号结尾: %s", stmt)
		}
	}
	if got := splitStatements("\n-- 注释\nSELECT 1;\n\nSELECT 2;\n"); len(got) != 2 {
		t.Fatalf("拆分结果不符: %v", got)
	}
}

// TestSchemaMatchesDeploySQL 校验内嵌 schema 与部署 SQL 副本一致。
func TestSchemaMatchesDeploySQL(t *testing.T) {
	path := filepath.Join("..", "..", "..", "deploy", "sql", "001_init.sql")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("读取部署 SQL 失败: %v", err)
	}
	normalize := func(s string) string {
		s = strings.ReplaceAll(s, "\r\n", "\n")
		return strings.TrimSpace(s)
	}
	if normalize(string(raw)) != normalize(schemaSQL) {
		t.Fatal("deploy/sql/001_init.sql 与 internal/store/pg/schema.sql 不一致，请运行 make sql 同步")
	}
}

// TestMigrate 校验按语句逐条执行迁移。
func TestMigrate(t *testing.T) {
	s, mock := newMock(t)
	stmts := splitStatements(schemaSQL)
	for _, stmt := range stmts {
		mock.ExpectExec(regexp.QuoteMeta(stmt)).WillReturnResult(sqlmock.NewResult(0, 0))
	}
	if err := s.Migrate(context.Background()); err != nil {
		t.Fatalf("迁移失败: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("SQL 期望未满足: %v", err)
	}
}

// TestBeginNewMessage 校验首次请求会登记幂等并写入消息。
func TestBeginNewMessage(t *testing.T) {
	s, mock := newMock(t)
	mock.ExpectBegin()
	mock.ExpectExec("INSERT INTO idempotency").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("INSERT INTO messages").
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(7)))
	mock.ExpectCommit()
	rec := &store.IdemRecord{SenderID: "u_a", ReqID: "r1", MsgID: "m1"}
	msg := &store.Message{MsgID: "m1", ConvID: "p:u_a:u_b", SenderID: "u_a", ReceiverID: "u_b", MsgType: 1, Data: "hi"}
	dup, err := s.Idem().Begin(context.Background(), rec, msg)
	if err != nil || dup != nil {
		t.Fatalf("期望首次登记成功: %v %+v", err, dup)
	}
	if msg.ID != 7 {
		t.Fatalf("消息主键应为 7: %d", msg.ID)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("SQL 期望未满足: %v", err)
	}
}

// TestBeginDuplicate 校验重复请求返回原记录且不再写消息。
func TestBeginDuplicate(t *testing.T) {
	s, mock := newMock(t)
	mock.ExpectBegin()
	mock.ExpectExec("INSERT INTO idempotency").
		WillReturnResult(sqlmock.NewResult(0, 0))
	ts := time.Now()
	mock.ExpectQuery("SELECT sender_id, reqid, msg_id").
		WillReturnRows(sqlmock.NewRows([]string{
			"sender_id", "reqid", "msg_id", "status", "result", "created_at", "updated_at",
		}).AddRow("u_a", "r1", "m_original", store.IdemStatusDelivered, "", ts, ts))
	mock.ExpectRollback()
	dup, err := s.Idem().Begin(context.Background(),
		&store.IdemRecord{SenderID: "u_a", ReqID: "r1", MsgID: "m2"},
		&store.Message{MsgID: "m2", ConvID: "p:u_a:u_b", SenderID: "u_a", MsgType: 1})
	if err != nil || dup == nil {
		t.Fatalf("期望返回重复记录: %v %+v", err, dup)
	}
	if dup.MsgID != "m_original" {
		t.Fatalf("应返回原消息 ID: %s", dup.MsgID)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("SQL 期望未满足: %v", err)
	}
}

// TestUpdateStatus 校验状态更新与不存在错误。
func TestUpdateStatus(t *testing.T) {
	s, mock := newMock(t)
	mock.ExpectExec("UPDATE idempotency").WillReturnResult(sqlmock.NewResult(0, 1))
	if err := s.Idem().UpdateStatus(context.Background(), "u_a", "r1", store.IdemStatusFailed, ""); err != nil {
		t.Fatalf("更新状态失败: %v", err)
	}
	mock.ExpectExec("UPDATE idempotency").WillReturnResult(sqlmock.NewResult(0, 0))
	if err := s.Idem().UpdateStatus(context.Background(), "u_a", "r1", 0, ""); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("期望 ErrNotFound: %v", err)
	}
}

// TestListByConv 校验历史消息查询与扫描（含媒体字段）。
func TestListByConv(t *testing.T) {
	s, mock := newMock(t)
	ts := time.Now()
	mock.ExpectQuery("SELECT id, msg_id, conv_id").
		WithArgs("p:u_a:u_b", int64(5), 10).
		WillReturnRows(sqlmock.NewRows([]string{
			"id", "msg_id", "conv_id", "sender_id", "receiver_id", "group_id", "msg_type", "data",
			"media_key", "media_name", "media_size", "media_mime", "created_at",
		}).AddRow(int64(6), "m6", "p:u_a:u_b", "u_a", "u_b", "", 2, "", "im/u_a/2026/12/a.png", "a.png", int64(1024), "image/png", ts))
	msgs, err := s.Messages().ListByConv(context.Background(), "p:u_a:u_b", 5, 10)
	if err != nil || len(msgs) != 1 || msgs[0].MsgID != "m6" {
		t.Fatalf("查询历史失败: %v %+v", err, msgs)
	}
	if msgs[0].MediaKey != "im/u_a/2026/12/a.png" || msgs[0].MediaSize != 1024 || msgs[0].MediaMime != "image/png" {
		t.Fatalf("媒体字段扫描不符: %+v", msgs[0])
	}
}

// TestCreateUserDuplicate 校验唯一键冲突映射为 ErrDuplicate。
func TestCreateUserDuplicate(t *testing.T) {
	s, mock := newMock(t)
	mock.ExpectExec("INSERT INTO users").
		WillReturnError(&pgconn.PgError{Code: "23505", Message: "duplicate key"})
	err := s.Users().Create(context.Background(), &store.User{UID: "u_a", Name: "a", PassHash: "h"})
	if !errors.Is(err, store.ErrDuplicate) {
		t.Fatalf("期望 ErrDuplicate: %v", err)
	}
}

// TestDeleteUserNotFound 校验删除不存在用户映射为 ErrNotFound。
func TestDeleteUserNotFound(t *testing.T) {
	s, mock := newMock(t)
	mock.ExpectExec("DELETE FROM users").WillReturnResult(sqlmock.NewResult(0, 0))
	if err := s.Users().Delete(context.Background(), "u_x"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("期望 ErrNotFound: %v", err)
	}
}

// TestIntegrationPostgres 在提供 GOGOIM_PG_DSN 时对真实 PG 跑一遍核心流程，否则跳过。
func TestIntegrationPostgres(t *testing.T) {
	dsn := os.Getenv("GOGOIM_PG_DSN")
	if dsn == "" {
		t.Skip("未设置 GOGOIM_PG_DSN，跳过真实 PostgreSQL 集成测试")
	}
	if err := runIntegration(dsn); err != nil {
		t.Fatalf("集成测试失败: %v", err)
	}
}
