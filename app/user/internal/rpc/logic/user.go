// Package logic 实现 user 服务的 RPC 业务逻辑。
//
// 设计说明：goctl 默认按 RPC 方法各生成一个 logic 文件，这里改用单一 Service 聚合
// 全部方法，减少样板代码并集中校验/错误映射；需要恢复 goctl 默认结构时可重新生成。
package logic

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/zeromicro/go-zero/core/logx"
	"golang.org/x/crypto/bcrypt"

	gatewaypb "gogoim/app/gateway/rpc/pb"
	"gogoim/app/user/internal/rpc/svc"
	"gogoim/app/user/rpc/pb"
	"gogoim/internal/config"
	"gogoim/internal/errs"
	"gogoim/internal/idgen"
	"gogoim/internal/route"
	"gogoim/internal/session"
	"gogoim/internal/store"
	"gogoim/internal/xjwt"
)

const (
	// defaultDevice 是客户端未指定端类型时的默认值。
	defaultDevice = "web"
	// minPasswordLen / maxPasswordLen 限制密码长度（bcrypt 上限 72 字节）。
	minPasswordLen = 6
	maxPasswordLen = 72
	// maxUserNameLen 限制用户名长度（按 rune 计）。
	maxUserNameLen = 32
	// maxGroupNameLen 限制群名长度（按 rune 计）。
	maxGroupNameLen = 64
	// defaultListLimit 是列表查询默认条数。
	defaultListLimit = 20
	// maxListLimit 是列表查询最大条数。
	maxListLimit = 100
)

// Kicker 抽象"按网关地址踢人"，便于单元测试使用假实现替换真实 rpc。
type Kicker interface {
	Kick(ctx context.Context, addr, uid string, connIDs []string, reason string, code int32) (*gatewaypb.KickResp, error)
}

// Service 是 user 服务业务逻辑。
//
// 并发安全：Service 自身只读配置与依赖，可被并发调用；状态一致性由 store 与 Redis 保证。
type Service struct {
	cfg      *config.Config
	users    store.UserStore
	friends  store.FriendStore
	groups   store.GroupStore
	jwt      *xjwt.Manager
	sessions *session.Store
	routes   *route.Store
	kicker   Kicker
	now      func() time.Time
}

// New 创建业务逻辑实例。
func New(svcCtx *svc.ServiceContext) *Service {
	d := svcCtx.Deps
	return &Service{
		cfg:      d.Config,
		users:    d.Store.Users(),
		friends:  d.Store.Friends(),
		groups:   d.Store.Groups(),
		jwt:      d.JWT,
		sessions: d.Sessions,
		routes:   d.Routes,
		kicker:   d.Gateway,
		now:      time.Now,
	}
}

// validateUserName 校验用户名：非空、不超长、不含空白字符。
func validateUserName(name string) error {
	if name == "" {
		return errs.New(errs.ErrInvalidParam, "用户名不能为空")
	}
	if utf8.RuneCountInString(name) > maxUserNameLen {
		return errs.New(errs.ErrInvalidParam, "用户名过长")
	}
	if strings.ContainsAny(name, " \t\r\n") {
		return errs.New(errs.ErrInvalidParam, "用户名不能包含空白字符")
	}
	return nil
}

// validatePassword 校验密码长度。
func validatePassword(pass string) error {
	if len(pass) < minPasswordLen {
		return errs.Newf(errs.ErrInvalidParam, "密码至少 %d 位", minPasswordLen)
	}
	if len(pass) > maxPasswordLen {
		return errs.Newf(errs.ErrInvalidParam, "密码不能超过 %d 字节", maxPasswordLen)
	}
	return nil
}

// normalizeDevice 归一化端类型。
func normalizeDevice(device string) string {
	device = strings.TrimSpace(device)
	if device == "" {
		return defaultDevice
	}
	return device
}

// normalizeLimit 归一化分页参数。
func normalizeLimit(offset, limit int32) (int, int) {
	off := int(offset)
	if off < 0 {
		off = 0
	}
	lim := int(limit)
	if lim <= 0 {
		lim = defaultListLimit
	}
	if lim > maxListLimit {
		lim = maxListLimit
	}
	return off, lim
}

// toUserInfo 把存储模型转换为 RPC 模型。
func toUserInfo(u *store.User) *pb.UserInfo {
	if u == nil {
		return nil
	}
	info := &pb.UserInfo{
		Uid:       u.UID,
		Name:      u.Name,
		Phone:     u.Phone,
		Email:     u.Email,
		Avatar:    u.Avatar,
		Status:    int32(u.Status),
		Online:    int32(u.Online),
		CreatedAt: u.CreatedAt.Unix(),
		UpdatedAt: u.UpdatedAt.Unix(),
	}
	if !u.LastLoginAt.IsZero() {
		info.LastLoginAt = u.LastLoginAt.Unix()
	}
	return info
}

// toGroupInfo 把存储模型转换为 RPC 模型。
func toGroupInfo(g *store.Group) *pb.GroupInfo {
	if g == nil {
		return nil
	}
	return &pb.GroupInfo{
		Gid:         g.GID,
		Name:        g.Name,
		OwnerUid:    g.OwnerUID,
		MemberCount: int32(g.MemberCount),
		MemberMax:   int32(g.MemberMax),
		CreatedAt:   g.CreatedAt.Unix(),
		UpdatedAt:   g.UpdatedAt.Unix(),
	}
}

// mapUserStoreError 把仓储错误映射为业务错误。
func mapUserStoreError(err error, notFound errs.Code) *errs.Error {
	switch {
	case err == nil:
		return nil
	case isStoreErr(err, store.ErrNotFound):
		return errs.New(notFound, "")
	case isStoreErr(err, store.ErrDuplicate):
		return errs.New(errs.ErrUserExists, "")
	default:
		logx.Errorf("用户仓储错误: %v", err)
		return errs.New(errs.ErrInternal, "存储错误")
	}
}

// isStoreErr 判断错误是否为指定仓储错误（兼容包装错误）。
func isStoreErr(err, target error) bool {
	return errors.Is(err, target)
}

// Login 校验用户名密码并签发 access/refresh token。
//
// 同类型端点只允许一个登录：写入新的设备 jti 后，旧 token 在 AuthCheck 时失效，
// 并主动踢掉该端点上的旧连接。
func (s *Service) Login(ctx context.Context, in *pb.LoginReq) (*pb.LoginResp, error) {
	name := strings.TrimSpace(in.Name)
	if name == "" || in.Pass == "" {
		return nil, errs.ToGRPC(errs.New(errs.ErrInvalidParam, "用户名和密码不能为空"))
	}
	device := normalizeDevice(in.Device)
	u, err := s.users.GetByName(ctx, name)
	if err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrBadCredentials, ""))
	}
	if bcrypt.CompareHashAndPassword([]byte(u.PassHash), []byte(in.Pass)) != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrBadCredentials, ""))
	}
	if u.Status == store.UserStatusDisabled {
		return nil, errs.ToGRPC(errs.New(errs.ErrUserDisabled, ""))
	}
	token, jti, expireAt, err := s.jwt.IssueAccess(u.UID, device)
	if err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "签发 token 失败"))
	}
	refresh, refreshJTI, err := s.jwt.IssueRefresh(u.UID, device)
	if err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "签发 refresh token 失败"))
	}
	// 先踢掉同端旧连接与旧会话，再写入新会话；
	// 顺序不能颠倒，否则 kick 会把刚写入的 jti 删除导致新 token 立即失效。
	if _, err := s.kick(ctx, u.UID, device, "账号在其它地方登录", errs.ErrSessionTaken); err != nil {
		logx.Errorf("踢掉同端旧连接失败: %v", err)
	}
	if err := s.sessions.Set(ctx, u.UID, device, jti, refreshJTI, s.cfg.RefreshExpire); err != nil {
		logx.Errorf("写入设备会话失败: %v", err)
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "会话存储失败"))
	}
	loginAt := s.now()
	if err := s.users.UpdateOnline(ctx, u.UID, u.Online, &loginAt); err != nil {
		logx.Errorf("更新最后登录时间失败: %v", err)
	}
	u.LastLoginAt = loginAt
	return &pb.LoginResp{
		Uid:          u.UID,
		Token:        token,
		RefreshToken: refresh,
		ExpireAt:     expireAt,
		User:         toUserInfo(u),
	}, nil
}

// Refresh 用 refresh token 换取新的 access token（并轮换 refresh token）。
func (s *Service) Refresh(ctx context.Context, in *pb.RefreshReq) (*pb.RefreshResp, error) {
	if in.RefreshToken == "" {
		return nil, errs.ToGRPC(errs.New(errs.ErrUnauthorized, "缺少 refresh token"))
	}
	claims, err := s.jwt.VerifyRefresh(in.RefreshToken)
	if err != nil {
		if err == xjwt.ErrExpired {
			return nil, errs.ToGRPC(errs.New(errs.ErrTokenExpired, ""))
		}
		return nil, errs.ToGRPC(errs.New(errs.ErrUnauthorized, "refresh token 非法"))
	}
	u, err := s.users.GetByUID(ctx, claims.UID)
	if err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrUserNotFound, ""))
	}
	if u.Status == store.UserStatusDisabled {
		return nil, errs.ToGRPC(errs.New(errs.ErrUserDisabled, ""))
	}
	device := normalizeDevice(claims.Device)
	// 校验 refresh token 与设备会话绑定：被踢下线/被新登录顶替后，旧 refresh token 立即失效。
	storedAccess, storedRefresh, err := s.sessions.Get(ctx, u.UID, device)
	if err != nil {
		logx.Errorf("读取设备会话失败: %v", err)
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "会话校验失败"))
	}
	if storedAccess == "" || storedRefresh != claims.ID {
		return nil, errs.ToGRPC(errs.New(errs.ErrUnauthorized, "会话已失效，请重新登录"))
	}
	token, jti, expireAt, err := s.jwt.IssueAccess(u.UID, device)
	if err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "签发 token 失败"))
	}
	refresh, refreshJTI, err := s.jwt.IssueRefresh(u.UID, device)
	if err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "签发 refresh token 失败"))
	}
	if err := s.sessions.Set(ctx, u.UID, device, jti, refreshJTI, s.cfg.RefreshExpire); err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "会话存储失败"))
	}
	return &pb.RefreshResp{
		Token:        token,
		RefreshToken: refresh,
		ExpireAt:     expireAt,
		Uid:          u.UID,
		Device:       device,
	}, nil
}

// CreateUser 创建用户（管理操作）：密码使用 bcrypt 哈希，禁止明文。
func (s *Service) CreateUser(ctx context.Context, in *pb.CreateUserReq) (*pb.UserInfo, error) {
	name := strings.TrimSpace(in.Name)
	if err := validateUserName(name); err != nil {
		return nil, errs.ToGRPC(err)
	}
	if err := validatePassword(in.Pass); err != nil {
		return nil, errs.ToGRPC(err)
	}
	uid := strings.TrimSpace(in.Uid)
	if uid == "" {
		uid = idgen.UserID()
	} else if !strings.HasPrefix(uid, "u_") {
		return nil, errs.ToGRPC(errs.New(errs.ErrInvalidParam, "UID 必须以 u_ 开头"))
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(in.Pass), bcrypt.DefaultCost)
	if err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "密码哈希失败"))
	}
	u := &store.User{
		UID:      uid,
		Name:     name,
		PassHash: string(hash),
		Phone:    in.Phone,
		Email:    in.Email,
		Avatar:   in.Avatar,
		Status:   store.UserStatusNormal,
	}
	if err := s.users.Create(ctx, u); err != nil {
		if isStoreErr(err, store.ErrDuplicate) {
			return nil, errs.ToGRPC(errs.New(errs.ErrUserExists, ""))
		}
		logx.Errorf("创建用户失败: %v", err)
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "创建用户失败"))
	}
	return toUserInfo(u), nil
}

// DeleteUser 删除用户，并踢掉其全部连接、清理会话。
func (s *Service) DeleteUser(ctx context.Context, in *pb.UIDReq) (*pb.Empty, error) {
	if _, err := s.users.GetByUID(ctx, in.Uid); err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrUserNotFound, ""))
	}
	if _, err := s.kick(ctx, in.Uid, "", "账号已被删除", errs.ErrKicked); err != nil {
		logx.Errorf("删除用户前踢人失败: %v", err)
	}
	if err := s.users.Delete(ctx, in.Uid); err != nil {
		return nil, errs.ToGRPC(mapUserStoreError(err, errs.ErrUserNotFound))
	}
	return &pb.Empty{}, nil
}

// GetUser 按 UID 查询用户。
func (s *Service) GetUser(ctx context.Context, in *pb.UIDReq) (*pb.UserInfo, error) {
	u, err := s.users.GetByUID(ctx, in.Uid)
	if err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrUserNotFound, ""))
	}
	return toUserInfo(u), nil
}

// GetUserByName 按用户名查询用户。
func (s *Service) GetUserByName(ctx context.Context, in *pb.NameReq) (*pb.UserInfo, error) {
	u, err := s.users.GetByName(ctx, in.Name)
	if err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrUserNotFound, ""))
	}
	return toUserInfo(u), nil
}

// ListUsers 按关键字分页查询用户。
func (s *Service) ListUsers(ctx context.Context, in *pb.ListUsersReq) (*pb.UserList, error) {
	offset, limit := normalizeLimit(in.Offset, in.Limit)
	users, err := s.users.List(ctx, in.Keyword, offset, limit)
	if err != nil {
		logx.Errorf("查询用户列表失败: %v", err)
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "查询失败"))
	}
	out := make([]*pb.UserInfo, 0, len(users))
	for _, u := range users {
		out = append(out, toUserInfo(u))
	}
	return &pb.UserList{Users: out}, nil
}

// SetStatus 更新用户控制状态；禁用时踢掉全部连接并清理会话。
func (s *Service) SetStatus(ctx context.Context, in *pb.SetStatusReq) (*pb.Empty, error) {
	if in.Status != store.UserStatusNormal && in.Status != store.UserStatusDisabled {
		return nil, errs.ToGRPC(errs.New(errs.ErrInvalidParam, "status 只支持 0/1"))
	}
	if _, err := s.users.GetByUID(ctx, in.Uid); err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrUserNotFound, ""))
	}
	if err := s.users.UpdateStatus(ctx, in.Uid, int(in.Status)); err != nil {
		return nil, errs.ToGRPC(mapUserStoreError(err, errs.ErrUserNotFound))
	}
	if in.Status == store.UserStatusDisabled {
		if _, err := s.kick(ctx, in.Uid, "", "账号已被禁用", errs.ErrUserDisabled); err != nil {
			logx.Errorf("禁用后踢人失败: %v", err)
		}
	}
	return &pb.Empty{}, nil
}

// SetOnline 依据 Redis 路由表重算并落库在线状态（网关连接/断开后调用）。
func (s *Service) SetOnline(ctx context.Context, in *pb.SetOnlineReq) (*pb.Empty, error) {
	online, err := s.routes.Online(ctx, []string{in.Uid})
	if err != nil {
		logx.Errorf("查询在线状态失败: %v", err)
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "查询在线状态失败"))
	}
	val := 0
	if online[in.Uid] {
		val = 1
	}
	if err := s.users.UpdateOnline(ctx, in.Uid, val, nil); err != nil && !isStoreErr(err, store.ErrNotFound) {
		logx.Errorf("更新在线状态失败: %v", err)
	}
	return &pb.Empty{}, nil
}

// AuthCheck 供 gateway 建连时校验：用户存在、未禁用、设备 jti 未被顶替。
func (s *Service) AuthCheck(ctx context.Context, in *pb.AuthCheckReq) (*pb.AuthCheckResp, error) {
	device := normalizeDevice(in.Device)
	resp := &pb.AuthCheckResp{}
	u, err := s.users.GetByUID(ctx, in.Uid)
	if err != nil {
		resp.Code = int32(errs.ErrUserNotFound)
		resp.Reason = errs.Message(errs.ErrUserNotFound)
		return resp, nil
	}
	resp.User = toUserInfo(u)
	if u.Status == store.UserStatusDisabled {
		resp.Code = int32(errs.ErrUserDisabled)
		resp.Reason = errs.Message(errs.ErrUserDisabled)
		return resp, nil
	}
	storedAccess, _, err := s.sessions.Get(ctx, in.Uid, device)
	if err != nil {
		logx.Errorf("读取设备会话失败: %v", err)
		resp.Code = int32(errs.ErrInternal)
		resp.Reason = "会话校验失败"
		return resp, nil
	}
	if storedAccess == "" {
		resp.Code = int32(errs.ErrUnauthorized)
		resp.Reason = "会话不存在，请重新登录"
		return resp, nil
	}
	if storedAccess != in.Jti {
		resp.Code = int32(errs.ErrSessionTaken)
		resp.Reason = errs.Message(errs.ErrSessionTaken)
		return resp, nil
	}
	resp.Ok = true
	return resp, nil
}

// Kick 踢用户下线：按 device 过滤（空表示全部端点），并清理会话。
func (s *Service) Kick(ctx context.Context, in *pb.KickReq) (*pb.KickResp, error) {
	reason := in.Reason
	if reason == "" {
		reason = errs.Message(errs.ErrKicked)
	}
	code := errs.Code(in.Code)
	if code == 0 {
		code = errs.ErrKicked
	}
	count, err := s.kick(ctx, in.Uid, in.Device, reason, code)
	if err != nil {
		return nil, errs.ToGRPC(err)
	}
	return &pb.KickResp{Count: count}, nil
}

// kick 按网关分组批量踢人，并删除会话与路由。
//
// 返回成功踢掉的连接数；单个网关失败只记录日志，不影响其它网关。
func (s *Service) kick(ctx context.Context, uid, device, reason string, code errs.Code) (int32, error) {
	if uid == "" {
		return 0, errs.New(errs.ErrInvalidParam, "uid 不能为空")
	}
	// 先让 token 失效，避免客户端立刻重连。
	var err error
	if device == "" {
		err = s.sessions.DeleteAll(ctx, uid)
	} else {
		err = s.sessions.Delete(ctx, uid, device)
	}
	if err != nil {
		logx.Errorf("删除设备会话失败 uid=%s: %v", uid, err)
	}
	var conns []route.Conn
	if device == "" {
		conns, err = s.routes.List(ctx, uid)
	} else {
		conns, err = s.routes.ListByDevice(ctx, uid, device)
	}
	if err != nil {
		logx.Errorf("读取路由表失败 uid=%s: %v", uid, err)
		return 0, errs.New(errs.ErrInternal, "读取路由失败")
	}
	byGateway := make(map[string][]route.Conn)
	for _, c := range conns {
		byGateway[c.RpcAddr] = append(byGateway[c.RpcAddr], c)
	}
	var total int32
	for addr, list := range byGateway {
		ids := make([]string, 0, len(list))
		for _, c := range list {
			ids = append(ids, c.ConnID)
		}
		resp, callErr := s.kicker.Kick(ctx, addr, uid, ids, reason, int32(code))
		if callErr != nil {
			logx.Errorf("踢下线调用网关失败 addr=%s uid=%s: %v", addr, uid, callErr)
			continue
		}
		total += resp.GetCount()
		if delErr := s.routes.DeleteAll(ctx, list); delErr != nil {
			logx.Errorf("删除路由失败 addr=%s uid=%s: %v", addr, uid, delErr)
		}
	}
	return total, nil
}

// AddFriend 添加好友（双向）。
func (s *Service) AddFriend(ctx context.Context, in *pb.FriendReq) (*pb.Empty, error) {
	if in.Uid == "" || in.FriendUid == "" {
		return nil, errs.ToGRPC(errs.New(errs.ErrInvalidParam, "uid/friendUid 不能为空"))
	}
	if in.Uid == in.FriendUid {
		return nil, errs.ToGRPC(errs.New(errs.ErrInvalidParam, "不能添加自己为好友"))
	}
	if _, err := s.users.GetByUID(ctx, in.Uid); err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrUserNotFound, ""))
	}
	if _, err := s.users.GetByUID(ctx, in.FriendUid); err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrUserNotFound, ""))
	}
	if err := s.friends.Add(ctx, in.Uid, in.FriendUid); err != nil {
		if isStoreErr(err, store.ErrDuplicate) {
			return nil, errs.ToGRPC(errs.New(errs.ErrFriendExists, ""))
		}
		return nil, errs.ToGRPC(mapUserStoreError(err, errs.ErrUserNotFound))
	}
	return &pb.Empty{}, nil
}

// RemoveFriend 删除好友（双向）。
func (s *Service) RemoveFriend(ctx context.Context, in *pb.FriendReq) (*pb.Empty, error) {
	if err := s.friends.Remove(ctx, in.Uid, in.FriendUid); err != nil {
		if isStoreErr(err, store.ErrNotFound) {
			return nil, errs.ToGRPC(errs.New(errs.ErrFriendNotFound, ""))
		}
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "删除好友失败"))
	}
	return &pb.Empty{}, nil
}

// ListFriends 返回好友信息列表。
func (s *Service) ListFriends(ctx context.Context, in *pb.UIDReq) (*pb.FriendList, error) {
	friends, err := s.friends.List(ctx, in.Uid)
	if err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "查询好友失败"))
	}
	out := make([]*pb.UserInfo, 0, len(friends))
	for _, u := range friends {
		out = append(out, toUserInfo(u))
	}
	return &pb.FriendList{Friends: out}, nil
}

// ListFriendIDs 返回好友 UID 列表（presence 通知使用）。
func (s *Service) ListFriendIDs(ctx context.Context, in *pb.UIDReq) (*pb.UIDList, error) {
	ids, err := s.friends.ListIDs(ctx, in.Uid)
	if err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "查询好友失败"))
	}
	return &pb.UIDList{Uids: ids}, nil
}

// CreateGroup 创建群组，owner 自动成为成员。
func (s *Service) CreateGroup(ctx context.Context, in *pb.CreateGroupReq) (*pb.GroupInfo, error) {
	if in.OwnerUid == "" {
		return nil, errs.ToGRPC(errs.New(errs.ErrInvalidParam, "ownerUid 不能为空"))
	}
	name := strings.TrimSpace(in.Name)
	if name == "" || utf8.RuneCountInString(name) > maxGroupNameLen {
		return nil, errs.ToGRPC(errs.New(errs.ErrInvalidParam, "群名非法"))
	}
	if _, err := s.users.GetByUID(ctx, in.OwnerUid); err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrUserNotFound, ""))
	}
	memberMax := s.cfg.Im.GroupMemberMax
	if memberMax <= 0 {
		memberMax = 2000
	}
	members := make([]string, 0, len(in.Members))
	seen := make(map[string]struct{}, len(in.Members))
	for _, uid := range in.Members {
		if uid == "" || uid == in.OwnerUid {
			continue
		}
		if _, ok := seen[uid]; ok {
			continue
		}
		if _, err := s.users.GetByUID(ctx, uid); err != nil {
			return nil, errs.ToGRPC(errs.Newf(errs.ErrUserNotFound, "成员 %s 不存在", uid))
		}
		seen[uid] = struct{}{}
		members = append(members, uid)
	}
	if len(members)+1 > memberMax {
		return nil, errs.ToGRPC(errs.New(errs.ErrGroupFull, ""))
	}
	g := &store.Group{
		GID:       idgen.GroupID(),
		Name:      name,
		OwnerUID:  in.OwnerUid,
		MemberMax: memberMax,
	}
	if err := s.groups.Create(ctx, g, members); err != nil {
		return nil, errs.ToGRPC(mapUserStoreError(err, errs.ErrUserNotFound))
	}
	return toGroupInfo(g), nil
}

// GetGroup 查询群组信息。
func (s *Service) GetGroup(ctx context.Context, in *pb.GroupReq) (*pb.GroupInfo, error) {
	g, err := s.groups.Get(ctx, in.Gid)
	if err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrGroupNotFound, ""))
	}
	return toGroupInfo(g), nil
}

// IsGroupMember 判断用户是否为群成员；im 服务据此校验发送权限与历史拉取权限。
func (s *Service) IsGroupMember(ctx context.Context, in *pb.GroupMemberReq) (*pb.BoolResp, error) {
	if in.Gid == "" || in.Uid == "" {
		return nil, errs.ToGRPC(errs.New(errs.ErrInvalidParam, "gid/uid 不能为空"))
	}
	ok, err := s.groups.IsMember(ctx, in.Gid, in.Uid)
	if err != nil {
		if isStoreErr(err, store.ErrNotFound) {
			return nil, errs.ToGRPC(errs.New(errs.ErrGroupNotFound, ""))
		}
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "校验群成员失败"))
	}
	return &pb.BoolResp{Ok: ok}, nil
}

// JoinGroup 加入群组。
func (s *Service) JoinGroup(ctx context.Context, in *pb.GroupMemberReq) (*pb.Empty, error) {
	if _, err := s.groups.Get(ctx, in.Gid); err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrGroupNotFound, ""))
	}
	if _, err := s.users.GetByUID(ctx, in.Uid); err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrUserNotFound, ""))
	}
	if err := s.groups.Join(ctx, in.Gid, in.Uid); err != nil {
		switch {
		case isStoreErr(err, store.ErrGroupFull):
			return nil, errs.ToGRPC(errs.New(errs.ErrGroupFull, ""))
		case isStoreErr(err, store.ErrNotFound):
			return nil, errs.ToGRPC(errs.New(errs.ErrGroupNotFound, ""))
		default:
			logx.Errorf("加入群组失败: %v", err)
			return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "加入群组失败"))
		}
	}
	return &pb.Empty{}, nil
}

// QuitGroup 退出群组。
func (s *Service) QuitGroup(ctx context.Context, in *pb.GroupMemberReq) (*pb.Empty, error) {
	if err := s.groups.Quit(ctx, in.Gid, in.Uid); err != nil {
		switch {
		case isStoreErr(err, store.ErrNotMember):
			return nil, errs.ToGRPC(errs.New(errs.ErrNotGroupMember, ""))
		case isStoreErr(err, store.ErrNotFound):
			return nil, errs.ToGRPC(errs.New(errs.ErrGroupNotFound, ""))
		default:
			logx.Errorf("退出群组失败: %v", err)
			return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "退出群组失败"))
		}
	}
	return &pb.Empty{}, nil
}

// ListGroupMembersPage 分页返回群成员（供 im 分批扇出使用）。
func (s *Service) ListGroupMembersPage(ctx context.Context, in *pb.MembersPageReq) (*pb.MembersPage, error) {
	g, err := s.groups.Get(ctx, in.Gid)
	if err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrGroupNotFound, ""))
	}
	offset, limit := normalizeLimit(in.Offset, in.Limit)
	if limit > s.cfg.Im.GroupMemberBatchNum && s.cfg.Im.GroupMemberBatchNum > 0 {
		limit = s.cfg.Im.GroupMemberBatchNum
	}
	uids, err := s.groups.ListMembersPage(ctx, in.Gid, offset, limit)
	if err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "查询群成员失败"))
	}
	return &pb.MembersPage{Uids: uids, MemberCount: int32(g.MemberCount)}, nil
}

// ListGroups 返回用户加入的群组。
func (s *Service) ListGroups(ctx context.Context, in *pb.ListGroupsReq) (*pb.GroupList, error) {
	groups, err := s.groups.ListByUser(ctx, in.Uid)
	if err != nil {
		return nil, errs.ToGRPC(errs.New(errs.ErrInternal, "查询群组失败"))
	}
	out := make([]*pb.GroupInfo, 0, len(groups))
	for _, g := range groups {
		out = append(out, toGroupInfo(g))
	}
	return &pb.GroupList{Groups: out}, nil
}
