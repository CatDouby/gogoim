// user 服务 RPC 逻辑的单元测试：密码哈希、登录/刷新、多端互斥、禁用、踢下线与群成员上限。
package logic

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"golang.org/x/crypto/bcrypt"

	gatewaypb "gogoim/app/gateway/rpc/pb"
	"gogoim/app/user/internal/rpc/svc"
	"gogoim/app/user/rpc/pb"
	"gogoim/internal/config"
	"gogoim/internal/deps"
	"gogoim/internal/errs"
	"gogoim/internal/route"
	"gogoim/internal/session"
	"gogoim/internal/store"
	"gogoim/internal/store/mem"
	"gogoim/internal/xjwt"
)

// fakeKicker 是 Kicker 的假实现，记录调用次数。
type fakeKicker struct {
	calls int
	err   error
}

// Kick 返回被踢连接数。
func (f *fakeKicker) Kick(ctx context.Context, addr, uid string, connIDs []string, reason string, code int32) (*gatewaypb.KickResp, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	return &gatewaypb.KickResp{Count: int32(len(connIDs))}, nil
}

// testFixture 是测试夹具。
type testFixture struct {
	service *Service
	kicker  *fakeKicker
	store   store.Store
	routes  *route.Store
	jwt     *xjwt.Manager
}

// newFixture 构造带内存存储与 miniredis 的逻辑实例。
func newFixture(t *testing.T) *testFixture {
	t.Helper()
	mr := miniredis.RunT(t)
	cli := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = cli.Close() })
	jwtManager, err := xjwt.New("test-secret", "", "", time.Minute, time.Hour)
	if err != nil {
		t.Fatalf("创建 JWT 管理器失败: %v", err)
	}
	st := mem.New()
	cfg := &config.Config{
		Auth:          config.AuthConf{AccessExpire: 1800},
		RefreshExpire: 600,
		Im:            config.ImConf{GroupMemberMax: 3, GroupMemberBatchNum: 2},
	}
	d := &deps.Deps{
		Config:   cfg,
		Store:    st,
		Redis:    cli,
		JWT:      jwtManager,
		Routes:   route.New(cli, time.Minute),
		Sessions: session.New(cli),
	}
	svc := New(&svc.ServiceContext{Deps: d})
	kicker := &fakeKicker{}
	// 测试中替换网关客户端（生产实现依赖真实 zrpc 客户端）。
	svc.kicker = kicker
	return &testFixture{service: svc, kicker: kicker, store: st, routes: d.Routes, jwt: jwtManager}
}

// mustCreateUser 创建测试用户并断言成功。
func (f *testFixture) mustCreateUser(t *testing.T, name, pass string) *pb.UserInfo {
	t.Helper()
	u, err := f.service.CreateUser(context.Background(), &pb.CreateUserReq{Name: name, Pass: pass})
	if err != nil {
		t.Fatalf("创建用户失败: %v", err)
	}
	return u
}

// TestCreateUserHashesPassword 校验密码以 bcrypt 存储且用户名唯一。
func TestCreateUserHashesPassword(t *testing.T) {
	f := newFixture(t)
	u := f.mustCreateUser(t, "alice", "123456")
	stored, err := f.store.Users().GetByUID(context.Background(), u.GetUid())
	if err != nil {
		t.Fatalf("查询用户失败: %v", err)
	}
	if stored.PassHash == "123456" || stored.PassHash == "" {
		t.Fatal("密码必须以 bcrypt 哈希存储")
	}
	if err := bcrypt.CompareHashAndPassword([]byte(stored.PassHash), []byte("123456")); err != nil {
		t.Fatalf("bcrypt 校验失败: %v", err)
	}
	if _, err := f.service.CreateUser(context.Background(), &pb.CreateUserReq{Name: "alice", Pass: "123456"}); errs.FromGRPC(err).Code != errs.ErrUserExists {
		t.Fatalf("重名创建应返回 ErrUserExists: %v", err)
	}
}

// TestLoginWrongPassword 校验错误密码返回 1008。
func TestLoginWrongPassword(t *testing.T) {
	f := newFixture(t)
	f.mustCreateUser(t, "alice", "123456")
	if _, err := f.service.Login(context.Background(), &pb.LoginReq{Name: "alice", Pass: "wrong"}); errs.FromGRPC(err).Code != errs.ErrBadCredentials {
		t.Fatalf("错误密码应返回 ErrBadCredentials: %v", err)
	}
}

// TestLoginAndSingleDevice 校验登录、jti 会话与同端旧会话失效。
func TestLoginAndSingleDevice(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.mustCreateUser(t, "alice", "123456")

	first, err := f.service.Login(ctx, &pb.LoginReq{Name: "alice", Pass: "123456", Device: "web"})
	if err != nil {
		t.Fatalf("登录失败: %v", err)
	}
	claims, err := f.jwt.VerifyAccess(first.GetToken())
	if err != nil {
		t.Fatalf("校验 token 失败: %v", err)
	}
	if first.GetRefreshToken() == "" || claims.Device != "web" || claims.UID != first.GetUid() {
		t.Fatalf("登录响应不符: %+v", first)
	}
	// 首次 AuthCheck 应通过。
	ok, err := f.service.AuthCheck(ctx, &pb.AuthCheckReq{Uid: first.GetUid(), Device: "web", Jti: claims.ID})
	if err != nil || !ok.GetOk() {
		t.Fatalf("首次鉴权应通过: %v %+v", err, ok)
	}

	// 同端再次登录后，旧 jti 失效（新登录覆盖设备会话）。
	second, err := f.service.Login(ctx, &pb.LoginReq{Name: "alice", Pass: "123456", Device: "web"})
	if err != nil {
		t.Fatalf("第二次登录失败: %v", err)
	}
	oldCheck, err := f.service.AuthCheck(ctx, &pb.AuthCheckReq{Uid: first.GetUid(), Device: "web", Jti: claims.ID})
	if err != nil || oldCheck.GetOk() || errs.Code(oldCheck.GetCode()) != errs.ErrSessionTaken {
		t.Fatalf("旧会话应失效: %v %+v", err, oldCheck)
	}
	newClaims, err := f.jwt.VerifyAccess(second.GetToken())
	if err != nil {
		t.Fatalf("校验新 token 失败: %v", err)
	}
	newCheck, err := f.service.AuthCheck(ctx, &pb.AuthCheckReq{Uid: first.GetUid(), Device: "web", Jti: newClaims.ID})
	if err != nil || !newCheck.GetOk() {
		t.Fatalf("新会话应通过: %v %+v", err, newCheck)
	}
}

// TestLoginDisabledUser 校验禁用用户无法登录。
func TestLoginDisabledUser(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	u := f.mustCreateUser(t, "alice", "123456")
	if _, err := f.service.SetStatus(ctx, &pb.SetStatusReq{Uid: u.GetUid(), Status: 1}); err != nil {
		t.Fatalf("禁用失败: %v", err)
	}
	if _, err := f.service.Login(ctx, &pb.LoginReq{Name: "alice", Pass: "123456"}); errs.FromGRPC(err).Code != errs.ErrUserDisabled {
		t.Fatalf("禁用用户登录应返回 ErrUserDisabled: %v", err)
	}
}

// TestRefresh 校验 refresh token 换取新 access token，且 access token 不能当 refresh 使用。
func TestRefresh(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.mustCreateUser(t, "alice", "123456")
	login, err := f.service.Login(ctx, &pb.LoginReq{Name: "alice", Pass: "123456", Device: "web"})
	if err != nil {
		t.Fatalf("登录失败: %v", err)
	}
	refreshed, err := f.service.Refresh(ctx, &pb.RefreshReq{RefreshToken: login.GetRefreshToken()})
	if err != nil {
		t.Fatalf("刷新失败: %v", err)
	}
	if refreshed.GetToken() == "" || refreshed.GetDevice() != "web" {
		t.Fatalf("刷新响应不符: %+v", refreshed)
	}
	if _, err := f.jwt.VerifyAccess(refreshed.GetToken()); err != nil {
		t.Fatalf("新 token 校验失败: %v", err)
	}
	if _, err := f.service.Refresh(ctx, &pb.RefreshReq{RefreshToken: login.GetToken()}); errs.FromGRPC(err).Code != errs.ErrUnauthorized {
		t.Fatalf("access token 不应能刷新: %v", err)
	}
	// refresh token 轮换：旧 refresh token 应立即失效。
	if _, err := f.service.Refresh(ctx, &pb.RefreshReq{RefreshToken: login.GetRefreshToken()}); errs.FromGRPC(err).Code != errs.ErrUnauthorized {
		t.Fatalf("已轮换的 refresh token 不应再可用: %v", err)
	}
	// 新 refresh token 可以继续刷新。
	if _, err := f.service.Refresh(ctx, &pb.RefreshReq{RefreshToken: refreshed.GetRefreshToken()}); err != nil {
		t.Fatalf("新 refresh token 应可用: %v", err)
	}
}

// TestRefreshRevokedAfterKick 校验被踢下线后 refresh token 立即失效（不能绕过踢人）。
func TestRefreshRevokedAfterKick(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	u := f.mustCreateUser(t, "alice", "123456")
	login, err := f.service.Login(ctx, &pb.LoginReq{Name: "alice", Pass: "123456", Device: "web"})
	if err != nil {
		t.Fatalf("登录失败: %v", err)
	}
	if _, err := f.service.Kick(ctx, &pb.KickReq{Uid: u.GetUid()}); err != nil {
		t.Fatalf("踢下线失败: %v", err)
	}
	if _, err := f.service.Refresh(ctx, &pb.RefreshReq{RefreshToken: login.GetRefreshToken()}); errs.FromGRPC(err).Code != errs.ErrUnauthorized {
		t.Fatalf("踢下线后 refresh token 应失效: %v", err)
	}
}

// TestKick 校验踢下线会调用网关、清理路由与会话。
func TestKick(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	u := f.mustCreateUser(t, "alice", "123456")
	if err := f.routes.Register(ctx, route.Conn{UID: u.GetUid(), ConnID: "web:1", Device: "web", RpcAddr: "gw-1"}); err != nil {
		t.Fatalf("注册路由失败: %v", err)
	}
	if err := f.routes.Register(ctx, route.Conn{UID: u.GetUid(), ConnID: "app:1", Device: "app", RpcAddr: "gw-1"}); err != nil {
		t.Fatalf("注册路由失败: %v", err)
	}
	resp, err := f.service.Kick(ctx, &pb.KickReq{Uid: u.GetUid()})
	if err != nil {
		t.Fatalf("踢下线失败: %v", err)
	}
	if resp.GetCount() != 2 || f.kicker.calls != 1 {
		t.Fatalf("应踢掉 2 条连接并调用网关 1 次: %+v calls=%d", resp, f.kicker.calls)
	}
	if conns, _ := f.routes.List(ctx, u.GetUid()); len(conns) != 0 {
		t.Fatalf("踢下线后路由应清理: %+v", conns)
	}
	// 会话被清理后，旧 token 的 AuthCheck 应返回未认证。
	login, _ := f.service.Login(ctx, &pb.LoginReq{Name: "alice", Pass: "123456", Device: "web"})
	claims, _ := f.jwt.VerifyAccess(login.GetToken())
	if _, err := f.service.Kick(ctx, &pb.KickReq{Uid: u.GetUid()}); err != nil {
		t.Fatalf("再次踢下线失败: %v", err)
	}
	check, _ := f.service.AuthCheck(ctx, &pb.AuthCheckReq{Uid: u.GetUid(), Device: "web", Jti: claims.ID})
	if check.GetOk() || errs.Code(check.GetCode()) != errs.ErrUnauthorized {
		t.Fatalf("踢下线后旧 token 应失效: %+v", check)
	}
}

// TestGroupMemberLimit 校验群成员上限。
func TestGroupMemberLimit(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	owner := f.mustCreateUser(t, "owner", "123456")
	m1 := f.mustCreateUser(t, "m1", "123456")
	m2 := f.mustCreateUser(t, "m2", "123456")
	m3 := f.mustCreateUser(t, "m3", "123456")
	if _, err := f.service.CreateGroup(ctx, &pb.CreateGroupReq{
		OwnerUid: owner.GetUid(), Name: "g", Members: []string{m1.GetUid(), m2.GetUid(), m3.GetUid()},
	}); errs.FromGRPC(err).Code != errs.ErrGroupFull {
		t.Fatalf("超过成员上限应返回 ErrGroupFull: %v", err)
	}
	group, err := f.service.CreateGroup(ctx, &pb.CreateGroupReq{
		OwnerUid: owner.GetUid(), Name: "g", Members: []string{m1.GetUid(), m2.GetUid()},
	})
	if err != nil {
		t.Fatalf("建群失败: %v", err)
	}
	if group.GetMemberCount() != 3 {
		t.Fatalf("成员数应为 3: %+v", group)
	}
	// 分页查询会被 groupMemberBatchNum（测试配置为 2）限制，供 im 分批扇出使用。
	page, err := f.service.ListGroupMembersPage(ctx, &pb.MembersPageReq{Gid: group.GetGid(), Offset: 0, Limit: 10})
	if err != nil || len(page.GetUids()) != 2 || page.GetMemberCount() != 3 {
		t.Fatalf("成员分页不符: %v %+v", err, page)
	}
	page2, err := f.service.ListGroupMembersPage(ctx, &pb.MembersPageReq{Gid: group.GetGid(), Offset: 2, Limit: 10})
	if err != nil || len(page2.GetUids()) != 1 {
		t.Fatalf("第二页成员数不符: %v %+v", err, page2)
	}
}
