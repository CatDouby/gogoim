// Package logic 实现 user HTTP API 层。
//
// 分层：handler 只负责解析/鉴权/序列化，真正的业务通过 user rpc 调用（同一进程），
// 与 go-zero 的 api -> rpc 分层保持一致。
package logic

import (
	"crypto/subtle"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/zeromicro/go-zero/rest/httpx"

	"gogoim/app/user/internal/api/svc"
	"gogoim/app/user/internal/api/types"
	userpb "gogoim/app/user/rpc/pb"
	userclient "gogoim/app/user/rpc/user"
	"gogoim/internal/config"
	"gogoim/internal/errs"
	"gogoim/internal/xjwt"
)

// Service 是 user API 的业务门面。
type Service struct {
	cfg   *config.Config
	rpc   userclient.User
	jwt   *xjwt.Manager
	start time.Time
}

// New 创建 API 服务实例。
func New(svcCtx *svc.ServiceContext) *Service {
	return &Service{
		cfg:   svcCtx.Deps.Config,
		rpc:   svcCtx.UserRpc,
		jwt:   svcCtx.Deps.JWT,
		start: time.Now(),
	}
}

// fail 把错误统一转换为 HTTP 响应（业务错误码 + 文案）。
func (s *Service) fail(w http.ResponseWriter, r *http.Request, err error) {
	httpx.ErrorCtx(r.Context(), w, errs.FromGRPC(err))
}

// currentUser 从 Authorization: Bearer <token> 解析当前用户。
func (s *Service) currentUser(r *http.Request) (uid, device string, err error) {
	header := r.Header.Get("Authorization")
	if !strings.HasPrefix(header, "Bearer ") {
		return "", "", errs.New(errs.ErrUnauthorized, "缺少 Bearer token")
	}
	claims, err := s.jwt.VerifyAccess(strings.TrimSpace(strings.TrimPrefix(header, "Bearer ")))
	if err != nil {
		if err == xjwt.ErrExpired {
			return "", "", errs.New(errs.ErrTokenExpired, "")
		}
		return "", "", errs.New(errs.ErrUnauthorized, "token 非法")
	}
	return claims.UID, claims.Device, nil
}

// requireAdmin 校验管理密钥（X-Admin-Key）。
func (s *Service) requireAdmin(r *http.Request) error {
	got := r.Header.Get("X-Admin-Key")
	if got == "" || subtle.ConstantTimeCompare([]byte(got), []byte(s.cfg.AdminKey)) != 1 {
		return errs.New(errs.ErrForbidden, "管理密钥无效")
	}
	return nil
}

// resolveUID 把路径参数（UID 或用户名）解析为 UID。
func (s *Service) resolveUID(r *http.Request, id string) (string, error) {
	if strings.HasPrefix(id, "u_") {
		return id, nil
	}
	user, err := s.rpc.GetUserByName(r.Context(), &userpb.NameReq{Name: id})
	if err != nil {
		return "", err
	}
	return user.GetUid(), nil
}

// toTypeUser 把 RPC 用户模型转换为 API 模型。
func toTypeUser(u *userpb.UserInfo) types.UserInfo {
	if u == nil {
		return types.UserInfo{}
	}
	return types.UserInfo{
		Uid:         u.GetUid(),
		Name:        u.GetName(),
		Phone:       u.GetPhone(),
		Email:       u.GetEmail(),
		Avatar:      u.GetAvatar(),
		Status:      u.GetStatus(),
		Online:      u.GetOnline(),
		CreatedAt:   u.GetCreatedAt(),
		UpdatedAt:   u.GetUpdatedAt(),
		LastLoginAt: u.GetLastLoginAt(),
	}
}

// toTypeGroup 把 RPC 群组模型转换为 API 模型。
func toTypeGroup(g *userpb.GroupInfo) types.GroupInfo {
	if g == nil {
		return types.GroupInfo{}
	}
	return types.GroupInfo{
		Gid:         g.GetGid(),
		Name:        g.GetName(),
		OwnerUid:    g.GetOwnerUid(),
		MemberCount: g.GetMemberCount(),
		MemberMax:   g.GetMemberMax(),
		CreatedAt:   g.GetCreatedAt(),
		UpdatedAt:   g.GetUpdatedAt(),
	}
}

// Health 返回健康检查结果。
func (s *Service) Health(w http.ResponseWriter, r *http.Request) {
	httpx.OkJsonCtx(r.Context(), w, types.HealthResp{
		Status:  "ok",
		Service: "user-api",
		Uptime:  int64(time.Since(s.start).Seconds()),
	})
}

// Demo 直接返回 demo/index.html，方便在不额外起静态服务器的前提下打开演示页。
func (s *Service) Demo(w http.ResponseWriter, r *http.Request) {
	path := filepath.Join(s.cfg.Demo.Dir, "index.html")
	data, err := os.ReadFile(path)
	if err != nil {
		s.fail(w, r, errs.Newf(errs.ErrInternal, "演示页面不存在: %s", path))
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(data)
}

// Login 用户登录，返回 access/refresh token 与用户信息。
func (s *Service) Login(w http.ResponseWriter, r *http.Request) {
	var req types.LoginReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	resp, err := s.rpc.Login(r.Context(), &userpb.LoginReq{Name: req.Name, Pass: req.Pass, Device: req.Device})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	user := toTypeUser(resp.GetUser())
	httpx.OkJsonCtx(r.Context(), w, types.LoginResp{
		Uid:          resp.GetUid(),
		Name:         user.Name,
		Avatar:       user.Avatar,
		Token:        resp.GetToken(),
		RefreshToken: resp.GetRefreshToken(),
		ExpireAt:     resp.GetExpireAt(),
		User:         user,
	})
}

// Refresh 用 refresh token 换取新的 access token。
func (s *Service) Refresh(w http.ResponseWriter, r *http.Request) {
	var req types.RefreshReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	resp, err := s.rpc.Refresh(r.Context(), &userpb.RefreshReq{RefreshToken: req.RefreshToken})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	httpx.OkJsonCtx(r.Context(), w, types.RefreshResp{
		Token:        resp.GetToken(),
		RefreshToken: resp.GetRefreshToken(),
		ExpireAt:     resp.GetExpireAt(),
	})
}

// CreateUser 创建用户（管理操作）。
func (s *Service) CreateUser(w http.ResponseWriter, r *http.Request) {
	if err := s.requireAdmin(r); err != nil {
		s.fail(w, r, err)
		return
	}
	var req types.CreateUserReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	resp, err := s.rpc.CreateUser(r.Context(), &userpb.CreateUserReq{
		Name: req.Name, Pass: req.Pass, Phone: req.Phone, Email: req.Email, Avatar: req.Avatar, Uid: req.Uid,
	})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	httpx.OkJsonCtx(r.Context(), w, toTypeUser(resp))
}

// DeleteUser 删除用户（管理操作，路径参数可为 UID 或用户名）。
func (s *Service) DeleteUser(w http.ResponseWriter, r *http.Request) {
	if err := s.requireAdmin(r); err != nil {
		s.fail(w, r, err)
		return
	}
	var req types.UserPathReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	uid, err := s.resolveUID(r, req.Uid)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if _, err := s.rpc.DeleteUser(r.Context(), &userpb.UIDReq{Uid: uid}); err != nil {
		s.fail(w, r, err)
		return
	}
	httpx.OkJsonCtx(r.Context(), w, types.OkResp{Ok: true})
}

// GetSelf 返回当前登录用户信息。
func (s *Service) GetSelf(w http.ResponseWriter, r *http.Request) {
	uid, _, err := s.currentUser(r)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	resp, err := s.rpc.GetUser(r.Context(), &userpb.UIDReq{Uid: uid})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	httpx.OkJsonCtx(r.Context(), w, toTypeUser(resp))
}

// GetUser 查询指定用户（路径参数可为 UID 或用户名）。
func (s *Service) GetUser(w http.ResponseWriter, r *http.Request) {
	if _, _, err := s.currentUser(r); err != nil {
		s.fail(w, r, err)
		return
	}
	var req types.UserPathReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	uid, err := s.resolveUID(r, req.Uid)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	resp, err := s.rpc.GetUser(r.Context(), &userpb.UIDReq{Uid: uid})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	httpx.OkJsonCtx(r.Context(), w, toTypeUser(resp))
}

// ListUsers 查询用户列表（管理操作）。
func (s *Service) ListUsers(w http.ResponseWriter, r *http.Request) {
	if err := s.requireAdmin(r); err != nil {
		s.fail(w, r, err)
		return
	}
	var req types.ListUsersReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	resp, err := s.rpc.ListUsers(r.Context(), &userpb.ListUsersReq{
		Keyword: req.Keyword, Offset: int32(req.Offset), Limit: int32(req.Limit),
	})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	users := make([]types.UserInfo, 0, len(resp.GetUsers()))
	for _, u := range resp.GetUsers() {
		users = append(users, toTypeUser(u))
	}
	httpx.OkJsonCtx(r.Context(), w, types.UserList{Users: users})
}

// KickUser 踢用户下线（管理操作）。
func (s *Service) KickUser(w http.ResponseWriter, r *http.Request) {
	if err := s.requireAdmin(r); err != nil {
		s.fail(w, r, err)
		return
	}
	var req types.UserPathReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	uid, err := s.resolveUID(r, req.Uid)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if _, err := s.rpc.Kick(r.Context(), &userpb.KickReq{Uid: uid, Reason: "被管理员踢下线", Code: int32(errs.ErrKicked)}); err != nil {
		s.fail(w, r, err)
		return
	}
	httpx.OkJsonCtx(r.Context(), w, types.OkResp{Ok: true})
}

// setStatus 是禁用/启用的公共实现：解析路径参数、解析 UID 并调用 rpc。
func (s *Service) setStatus(w http.ResponseWriter, r *http.Request, status int32) {
	var req types.UserPathReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	uid, err := s.resolveUID(r, req.Uid)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if _, err := s.rpc.SetStatus(r.Context(), &userpb.SetStatusReq{Uid: uid, Status: status}); err != nil {
		s.fail(w, r, err)
		return
	}
	httpx.OkJsonCtx(r.Context(), w, types.OkResp{Ok: true})
}

// DisableUser 禁用用户（管理操作）。
func (s *Service) DisableUser(w http.ResponseWriter, r *http.Request) {
	if err := s.requireAdmin(r); err != nil {
		s.fail(w, r, err)
		return
	}
	s.setStatus(w, r, 1)
}

// EnableUser 启用用户（管理操作）。
func (s *Service) EnableUser(w http.ResponseWriter, r *http.Request) {
	if err := s.requireAdmin(r); err != nil {
		s.fail(w, r, err)
		return
	}
	s.setStatus(w, r, 0)
}

// ListFriends 查询当前用户好友列表。
func (s *Service) ListFriends(w http.ResponseWriter, r *http.Request) {
	uid, _, err := s.currentUser(r)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	resp, err := s.rpc.ListFriends(r.Context(), &userpb.UIDReq{Uid: uid})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	friends := make([]types.UserInfo, 0, len(resp.GetFriends()))
	for _, u := range resp.GetFriends() {
		friends = append(friends, toTypeUser(u))
	}
	httpx.OkJsonCtx(r.Context(), w, types.FriendList{Friends: friends})
}

// AddFriend 添加好友。
func (s *Service) AddFriend(w http.ResponseWriter, r *http.Request) {
	uid, _, err := s.currentUser(r)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	var req types.UserPathReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	friendUID, err := s.resolveUID(r, req.Uid)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if _, err := s.rpc.AddFriend(r.Context(), &userpb.FriendReq{Uid: uid, FriendUid: friendUID}); err != nil {
		s.fail(w, r, err)
		return
	}
	httpx.OkJsonCtx(r.Context(), w, types.OkResp{Ok: true})
}

// RemoveFriend 删除好友。
func (s *Service) RemoveFriend(w http.ResponseWriter, r *http.Request) {
	uid, _, err := s.currentUser(r)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	var req types.UserPathReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	if _, err := s.rpc.RemoveFriend(r.Context(), &userpb.FriendReq{Uid: uid, FriendUid: req.Uid}); err != nil {
		s.fail(w, r, err)
		return
	}
	httpx.OkJsonCtx(r.Context(), w, types.OkResp{Ok: true})
}

// CreateGroup 创建群组，创建者为群主。
func (s *Service) CreateGroup(w http.ResponseWriter, r *http.Request) {
	uid, _, err := s.currentUser(r)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	var req types.CreateGroupReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	resp, err := s.rpc.CreateGroup(r.Context(), &userpb.CreateGroupReq{
		OwnerUid: uid, Name: req.Name, Members: req.Members,
	})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	httpx.OkJsonCtx(r.Context(), w, toTypeGroup(resp))
}

// ListGroups 查询当前用户加入的群组。
func (s *Service) ListGroups(w http.ResponseWriter, r *http.Request) {
	uid, _, err := s.currentUser(r)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	resp, err := s.rpc.ListGroups(r.Context(), &userpb.ListGroupsReq{Uid: uid})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	groups := make([]types.GroupInfo, 0, len(resp.GetGroups()))
	for _, g := range resp.GetGroups() {
		groups = append(groups, toTypeGroup(g))
	}
	httpx.OkJsonCtx(r.Context(), w, types.GroupList{Groups: groups})
}

// GetGroup 查询群组信息。
func (s *Service) GetGroup(w http.ResponseWriter, r *http.Request) {
	if _, _, err := s.currentUser(r); err != nil {
		s.fail(w, r, err)
		return
	}
	var req types.GroupPathReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	resp, err := s.rpc.GetGroup(r.Context(), &userpb.GroupReq{Gid: req.Gid})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	httpx.OkJsonCtx(r.Context(), w, toTypeGroup(resp))
}

// JoinGroup 加入群组。
func (s *Service) JoinGroup(w http.ResponseWriter, r *http.Request) {
	uid, _, err := s.currentUser(r)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	var req types.GroupPathReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	if _, err := s.rpc.JoinGroup(r.Context(), &userpb.GroupMemberReq{Gid: req.Gid, Uid: uid}); err != nil {
		s.fail(w, r, err)
		return
	}
	httpx.OkJsonCtx(r.Context(), w, types.OkResp{Ok: true})
}

// QuitGroup 退出群组。
func (s *Service) QuitGroup(w http.ResponseWriter, r *http.Request) {
	uid, _, err := s.currentUser(r)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	var req types.GroupPathReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	if _, err := s.rpc.QuitGroup(r.Context(), &userpb.GroupMemberReq{Gid: req.Gid, Uid: uid}); err != nil {
		s.fail(w, r, err)
		return
	}
	httpx.OkJsonCtx(r.Context(), w, types.OkResp{Ok: true})
}

// ListGroupMembers 分页查询群成员。
func (s *Service) ListGroupMembers(w http.ResponseWriter, r *http.Request) {
	if _, _, err := s.currentUser(r); err != nil {
		s.fail(w, r, err)
		return
	}
	var req types.MembersPageReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	resp, err := s.rpc.ListGroupMembersPage(r.Context(), &userpb.MembersPageReq{
		Gid: req.Gid, Offset: int32(req.Offset), Limit: int32(req.Limit),
	})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	httpx.OkJsonCtx(r.Context(), w, types.MembersPage{
		Uids:        resp.GetUids(),
		MemberCount: resp.GetMemberCount(),
	})
}
