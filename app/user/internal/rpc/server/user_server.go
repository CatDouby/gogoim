// Package server 把 gRPC 请求转交给 user 业务逻辑。
//
// 该方法列表由 goctl 依据 user.proto 生成，这里改为委托到统一的 logic.Service。
package server

import (
	"context"

	"gogoim/app/user/internal/rpc/logic"
	"gogoim/app/user/internal/rpc/svc"
	"gogoim/app/user/rpc/pb"
)

// UserServer 实现 pb.UserServer。
type UserServer struct {
	pb.UnimplementedUserServer
	svcCtx *svc.ServiceContext
	logic  *logic.Service
}

// NewUserServer 创建 UserServer。
func NewUserServer(svcCtx *svc.ServiceContext) *UserServer {
	return &UserServer{svcCtx: svcCtx, logic: logic.New(svcCtx)}
}

// Login 处理登录。
func (s *UserServer) Login(ctx context.Context, in *pb.LoginReq) (*pb.LoginResp, error) {
	return s.logic.Login(ctx, in)
}

// Refresh 处理 token 刷新。
func (s *UserServer) Refresh(ctx context.Context, in *pb.RefreshReq) (*pb.RefreshResp, error) {
	return s.logic.Refresh(ctx, in)
}

// CreateUser 创建用户。
func (s *UserServer) CreateUser(ctx context.Context, in *pb.CreateUserReq) (*pb.UserInfo, error) {
	return s.logic.CreateUser(ctx, in)
}

// DeleteUser 删除用户。
func (s *UserServer) DeleteUser(ctx context.Context, in *pb.UIDReq) (*pb.Empty, error) {
	return s.logic.DeleteUser(ctx, in)
}

// GetUser 按 UID 查询用户。
func (s *UserServer) GetUser(ctx context.Context, in *pb.UIDReq) (*pb.UserInfo, error) {
	return s.logic.GetUser(ctx, in)
}

// GetUserByName 按用户名查询用户。
func (s *UserServer) GetUserByName(ctx context.Context, in *pb.NameReq) (*pb.UserInfo, error) {
	return s.logic.GetUserByName(ctx, in)
}

// ListUsers 查询用户列表。
func (s *UserServer) ListUsers(ctx context.Context, in *pb.ListUsersReq) (*pb.UserList, error) {
	return s.logic.ListUsers(ctx, in)
}

// SetStatus 更新用户控制状态。
func (s *UserServer) SetStatus(ctx context.Context, in *pb.SetStatusReq) (*pb.Empty, error) {
	return s.logic.SetStatus(ctx, in)
}

// SetOnline 更新用户在线状态。
func (s *UserServer) SetOnline(ctx context.Context, in *pb.SetOnlineReq) (*pb.Empty, error) {
	return s.logic.SetOnline(ctx, in)
}

// AuthCheck 校验连接鉴权。
func (s *UserServer) AuthCheck(ctx context.Context, in *pb.AuthCheckReq) (*pb.AuthCheckResp, error) {
	return s.logic.AuthCheck(ctx, in)
}

// Kick 踢用户下线。
func (s *UserServer) Kick(ctx context.Context, in *pb.KickReq) (*pb.KickResp, error) {
	return s.logic.Kick(ctx, in)
}

// AddFriend 添加好友。
func (s *UserServer) AddFriend(ctx context.Context, in *pb.FriendReq) (*pb.Empty, error) {
	return s.logic.AddFriend(ctx, in)
}

// RemoveFriend 删除好友。
func (s *UserServer) RemoveFriend(ctx context.Context, in *pb.FriendReq) (*pb.Empty, error) {
	return s.logic.RemoveFriend(ctx, in)
}

// ListFriends 查询好友列表。
func (s *UserServer) ListFriends(ctx context.Context, in *pb.UIDReq) (*pb.FriendList, error) {
	return s.logic.ListFriends(ctx, in)
}

// ListFriendIDs 查询好友 UID 列表。
func (s *UserServer) ListFriendIDs(ctx context.Context, in *pb.UIDReq) (*pb.UIDList, error) {
	return s.logic.ListFriendIDs(ctx, in)
}

// CreateGroup 创建群组。
func (s *UserServer) CreateGroup(ctx context.Context, in *pb.CreateGroupReq) (*pb.GroupInfo, error) {
	return s.logic.CreateGroup(ctx, in)
}

// GetGroup 查询群组。
func (s *UserServer) GetGroup(ctx context.Context, in *pb.GroupReq) (*pb.GroupInfo, error) {
	return s.logic.GetGroup(ctx, in)
}

// JoinGroup 加入群组。
func (s *UserServer) JoinGroup(ctx context.Context, in *pb.GroupMemberReq) (*pb.Empty, error) {
	return s.logic.JoinGroup(ctx, in)
}

// QuitGroup 退出群组。
func (s *UserServer) QuitGroup(ctx context.Context, in *pb.GroupMemberReq) (*pb.Empty, error) {
	return s.logic.QuitGroup(ctx, in)
}

// ListGroupMembersPage 分页查询群成员。
func (s *UserServer) ListGroupMembersPage(ctx context.Context, in *pb.MembersPageReq) (*pb.MembersPage, error) {
	return s.logic.ListGroupMembersPage(ctx, in)
}

// IsGroupMember 判断用户是否为群成员（供 im 服务校验发送与拉取权限）。
func (s *UserServer) IsGroupMember(ctx context.Context, in *pb.GroupMemberReq) (*pb.BoolResp, error) {
	return s.logic.IsGroupMember(ctx, in)
}

// ListGroups 查询用户加入的群组。
func (s *UserServer) ListGroups(ctx context.Context, in *pb.ListGroupsReq) (*pb.GroupList, error) {
	return s.logic.ListGroups(ctx, in)
}
