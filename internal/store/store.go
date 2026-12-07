// Package store 定义 gogoim 的持久化仓储接口与领域模型。
//
// 实现有两套：
//   - store/pg：PostgreSQL 实现（默认，生产使用）；
//   - store/mem：内存实现（单元测试与 dev 演示使用，单实例、重启即丢）。
//
// 时间字段统一为 created_at/updated_at/last_login_at，Go 侧为 CreatedAt/UpdatedAt/LastLoginAt。
package store

import (
	"context"
	"errors"
	"time"
)

// 仓储层错误。上层需要把它们映射为业务错误码。
var (
	ErrNotFound  = errors.New("记录不存在")
	ErrDuplicate = errors.New("记录已存在")
	ErrGroupFull = errors.New("群成员已满")
	ErrNotMember = errors.New("不是群成员")
)

// 用户控制状态。
const (
	UserStatusNormal   = 0
	UserStatusDisabled = 1
)

// 幂等记录状态。
const (
	IdemStatusAccepted  = 0
	IdemStatusDelivered = 1
	IdemStatusFailed    = 2
)

// User 是用户基础信息。
type User struct {
	UID         string
	Name        string
	PassHash    string
	Phone       string
	Email       string
	Avatar      string
	Status      int // 0 正常 1 禁用
	Online      int // 0 离线 1 在线
	CreatedAt   time.Time
	UpdatedAt   time.Time
	LastLoginAt time.Time // 零值表示从未登录
}

// Group 是群组信息。
type Group struct {
	GID         string
	Name        string
	OwnerUID    string
	MemberMax   int
	MemberCount int
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// Message 是持久化后的消息，只存一份（群聊不按成员复制）。
//
// 媒体消息（msgType=2/3/4）：Data 为文本消息内容或外部 URL；对象存储的元数据
// 存放在 MediaKey/MediaName/MediaSize/MediaMime 列，下发时按 key 生成带有效期的 URL。
type Message struct {
	ID         int64 // 自增主键，作为历史拉取游标
	MsgID      string
	ConvID     string
	SenderID   string
	ReceiverID string
	GroupID    string
	MsgType    int
	Data       string
	MediaKey   string // 对象存储 key（为空表示非本服务存储的媒体/文本）
	MediaName  string // 原始文件名
	MediaSize  int64  // 字节数
	MediaMime  string // MIME 类型
	CreatedAt  time.Time
}

// IdemRecord 是幂等记录，主键为 (SenderID, ReqID)。
type IdemRecord struct {
	SenderID  string
	ReqID     string
	MsgID     string
	Status    int
	Result    string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// Store 聚合所有仓储。
type Store interface {
	// Users 返回用户仓储。
	Users() UserStore
	// Friends 返回好友关系仓储。
	Friends() FriendStore
	// Groups 返回群组仓储。
	Groups() GroupStore
	// Messages 返回消息仓储。
	Messages() MessageStore
	// Idem 返回幂等仓储。
	Idem() IdemStore
	// Migrate 执行建表迁移（幂等）。
	Migrate(ctx context.Context) error
	// Close 关闭底层连接。
	Close() error
}

// UserStore 是用户仓储。
type UserStore interface {
	// Create 创建用户，用户名重复返回 ErrDuplicate。
	Create(ctx context.Context, u *User) error
	// Delete 删除用户，并级联删除好友关系与群成员关系。
	Delete(ctx context.Context, uid string) error
	// GetByUID 按 UID 查询，不存在返回 ErrNotFound。
	GetByUID(ctx context.Context, uid string) (*User, error)
	// GetByName 按用户名查询，不存在返回 ErrNotFound。
	GetByName(ctx context.Context, name string) (*User, error)
	// List 按关键字模糊查询（name），offset/limit 分页。
	List(ctx context.Context, keyword string, offset, limit int) ([]*User, error)
	// UpdateOnline 更新在线状态；lastLoginAt 非空时同时更新最后登录时间。
	UpdateOnline(ctx context.Context, uid string, online int, lastLoginAt *time.Time) error
	// UpdateStatus 更新控制状态（0 正常 1 禁用）。
	UpdateStatus(ctx context.Context, uid string, status int) error
}

// FriendStore 是好友关系仓储；关系双向保存。
type FriendStore interface {
	// Add 建立双向好友关系；已存在返回 ErrDuplicate。
	Add(ctx context.Context, userID, friendID string) error
	// Remove 解除双向好友关系；不存在返回 ErrNotFound。
	Remove(ctx context.Context, userID, friendID string) error
	// List 返回好友用户信息。
	List(ctx context.Context, userID string) ([]*User, error)
	// ListIDs 返回好友 UID 列表。
	ListIDs(ctx context.Context, userID string) ([]string, error)
	// AreFriends 判断两者是否为好友。
	AreFriends(ctx context.Context, a, b string) (bool, error)
}

// GroupStore 是群组仓储。
type GroupStore interface {
	// Create 创建群组并批量写入成员（含 owner），member_count 自动计算。
	Create(ctx context.Context, g *Group, memberIDs []string) error
	// Get 查询群组，不存在返回 ErrNotFound。
	Get(ctx context.Context, gid string) (*Group, error)
	// Delete 删除群组（级联删除成员关系）。
	Delete(ctx context.Context, gid string) error
	// Join 加入群组；已满返回 ErrGroupFull，已在群内幂等成功。
	Join(ctx context.Context, gid, uid string) error
	// Quit 退出群组；不是成员返回 ErrNotMember。
	Quit(ctx context.Context, gid, uid string) error
	// IsMember 判断是否群成员。
	IsMember(ctx context.Context, gid, uid string) (bool, error)
	// ListMembersPage 按加入时间顺序分页返回成员 UID。
	ListMembersPage(ctx context.Context, gid string, offset, limit int) ([]string, error)
	// ListByUser 返回用户加入的群组列表。
	ListByUser(ctx context.Context, uid string) ([]*Group, error)
}

// MessageStore 是消息仓储。
type MessageStore interface {
	// ListByConv 按会话与游标（id > afterID）升序分页拉取历史消息。
	ListByConv(ctx context.Context, convID string, afterID int64, limit int) ([]*Message, error)
}

// IdemStore 是幂等仓储。
type IdemStore interface {
	// Begin 在单个事务内原子地登记幂等键并写入消息。
	//
	// 返回 dup 非空表示 (sender, reqid) 已存在：此时不写消息，dup 为第一条记录，
	// 调用方应直接返回原结果而不重复投递。
	Begin(ctx context.Context, rec *IdemRecord, msg *Message) (dup *IdemRecord, err error)
	// UpdateStatus 更新幂等记录的状态与结果摘要。
	UpdateStatus(ctx context.Context, senderID, reqID string, status int, result string) error
	// Get 查询幂等记录，不存在返回 ErrNotFound。
	Get(ctx context.Context, senderID, reqID string) (*IdemRecord, error)
}
