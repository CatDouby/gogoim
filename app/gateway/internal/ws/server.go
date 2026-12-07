// 本文件实现 gateway 的 WebSocket 服务器：握手鉴权、消息收发、幂等 ACK 两阶段、
// 路由注册/续期、在线广播与优雅停机。
package ws

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/zeromicro/go-zero/core/breaker"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc"

	gatewaypb "gogoim/app/gateway/rpc/pb"
	impb "gogoim/app/im/rpc/pb"
	userpb "gogoim/app/user/rpc/pb"
	"gogoim/internal/errs"
	"gogoim/internal/gatewayrpc"
	"gogoim/internal/idgen"
	"gogoim/internal/protocol"
	"gogoim/internal/route"
	"gogoim/internal/safego"
	"gogoim/internal/xjwt"
)

const (
	// maxInvalidFrames 是单连接允许的连续非法帧上限，超过即断开。
	maxInvalidFrames = 3
	// defaultWorkers 是处理上行消息的 worker 数量默认值。
	defaultWorkers = 8
	// presenceFriendLimit 是在线广播的好友数量上限，避免大好友列表拖垮网关。
	presenceFriendLimit = 200
)

// UserRPC 是 gateway 依赖的 user 服务窄接口（由生成的 userclient.User 实现）。
type UserRPC interface {
	AuthCheck(ctx context.Context, in *userpb.AuthCheckReq, opts ...grpc.CallOption) (*userpb.AuthCheckResp, error)
	SetOnline(ctx context.Context, in *userpb.SetOnlineReq, opts ...grpc.CallOption) (*userpb.Empty, error)
	ListFriendIDs(ctx context.Context, in *userpb.UIDReq, opts ...grpc.CallOption) (*userpb.UIDList, error)
}

// ImRPC 是 gateway 依赖的 im 服务窄接口（由生成的 imclient.Im 实现）。
type ImRPC interface {
	Push(ctx context.Context, in *impb.PushReq, opts ...grpc.CallOption) (*impb.PushResp, error)
}

// Config 是 WebSocket 服务器配置。
type Config struct {
	ListenOn        string
	Path            string
	AdvertiseWs     string
	AdvertiseRpc    string
	PingInterval    time.Duration
	PongTimeout     time.Duration
	AuthTimeout     time.Duration
	MaxMessageBytes int64
	SendQueue       int
	Inflight        int
	Workers         int
	ImTimeout       time.Duration
	RouteRenew      time.Duration
}

// Deps 是 WebSocket 服务器依赖。
type Deps struct {
	JWT     *xjwt.Manager
	Routes  *route.Store
	User    UserRPC
	Im      ImRPC
	Gateway *gatewayrpc.Client
}

// Server 是 gateway 的 WebSocket 服务器。
//
// 并发控制：
//   - registry 表级 RWMutex（见 registry.go）；
//   - 每条连接一把 writeMu（见 conn.go）；
//   - 上行任务通过有界 submitCh 交给固定数量 worker，draining 原子标志阻止关闭期间接收新任务。
type Server struct {
	cfg      Config
	deps     Deps
	registry *Registry
	upgrader websocket.Upgrader

	httpSrv  *http.Server
	submitCh chan func()
	draining atomic.Bool
	stopAll  chan struct{}

	workerWG sync.WaitGroup
}

// New 创建 WebSocket 服务器。
func New(cfg Config, deps Deps) *Server {
	if cfg.Path == "" {
		cfg.Path = "/ws"
	}
	if cfg.PingInterval <= 0 {
		cfg.PingInterval = 25 * time.Second
	}
	if cfg.PongTimeout <= 0 {
		cfg.PongTimeout = 60 * time.Second
	}
	if cfg.AuthTimeout <= 0 {
		cfg.AuthTimeout = 5 * time.Second
	}
	if cfg.MaxMessageBytes <= 0 {
		cfg.MaxMessageBytes = 32 * 1024
	}
	if cfg.Inflight <= 0 {
		cfg.Inflight = 4096
	}
	if cfg.Workers <= 0 {
		cfg.Workers = defaultWorkers
	}
	if cfg.ImTimeout <= 0 {
		cfg.ImTimeout = 1500 * time.Millisecond
	}
	if cfg.RouteRenew <= 0 {
		cfg.RouteRenew = 15 * time.Second
	}
	s := &Server{
		cfg:      cfg,
		deps:     deps,
		registry: NewRegistry(),
		submitCh: make(chan func(), cfg.Inflight),
		stopAll:  make(chan struct{}),
	}
	s.upgrader = websocket.Upgrader{
		ReadBufferSize:  4096,
		WriteBufferSize: 4096,
		// WebSocket 不适用同源策略；身份依靠 JWT 鉴权，因此这里放开 Origin。
		CheckOrigin:  func(r *http.Request) bool { return true },
		Subprotocols: []string{"im.v1"},
	}
	return s
}

// Registry 返回连接注册表（rpc/api 层用于踢人与在线查询）。
func (s *Server) Registry() *Registry { return s.registry }

// Start 启动 HTTP 服务器与后台协程，阻塞直到服务器退出。
func (s *Server) Start() error {
	mux := http.NewServeMux()
	mux.HandleFunc(s.cfg.Path, s.handleWS)
	s.httpSrv = &http.Server{
		Addr:              s.cfg.ListenOn,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	for i := 0; i < s.cfg.Workers; i++ {
		s.workerWG.Add(1)
		safego.Go("gateway.worker", s.worker)
	}
	safego.Go("gateway.routeRenew", s.renewLoop)
	logx.Infof("gateway ws 监听 %s%s（对外地址 %s，rpc 地址 %s）",
		s.cfg.ListenOn, s.cfg.Path, s.cfg.AdvertiseWs, s.cfg.AdvertiseRpc)
	err := s.httpSrv.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Stop 优雅停机：拒绝新连接 → 关闭全部连接 → 清理路由 → 关闭 HTTP 服务器 → 等在途任务完成。
func (s *Server) Stop() error {
	if s.draining.Swap(true) {
		return nil
	}
	close(s.stopAll)
	all := s.registry.All()
	s.registry.CloseAll(errs.ErrKicked, "服务器正在关闭，请稍后重连")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if len(all) > 0 {
		conns := make([]route.Conn, 0, len(all))
		for _, c := range all {
			conns = append(conns, route.Conn{UID: c.uid, ConnID: c.id})
		}
		if err := s.deps.Routes.DeleteAll(ctx, conns); err != nil {
			logx.Errorf("清理网关路由失败: %v", err)
		}
	}
	if s.httpSrv != nil {
		_ = s.httpSrv.Shutdown(ctx)
	}
	// 等待 worker 处理完已出队的任务。
	waitCh := make(chan struct{})
	safego.Go("gateway.waitWorkers", func() {
		s.workerWG.Wait()
		close(waitCh)
	})
	select {
	case <-waitCh:
	case <-ctx.Done():
		logx.Errorf("等待网关 worker 退出超时")
	}
	return nil
}

// worker 消费上行任务；收到停止信号后先排空队列再退出，避免已回 ACK 的消息丢失。
func (s *Server) worker() {
	defer s.workerWG.Done()
	for {
		select {
		case job := <-s.submitCh:
			job()
		case <-s.stopAll:
			for {
				select {
				case job := <-s.submitCh:
					job()
				default:
					return
				}
			}
		}
	}
}

// submit 提交上行任务；关闭中或队列满时返回 false。
func (s *Server) submit(job func()) bool {
	if s.draining.Load() {
		return false
	}
	select {
	case s.submitCh <- job:
		return true
	default:
		return false
	}
}

// renewLoop 周期性为本地连接续期路由 TTL，避免网关存活但路由过期。
func (s *Server) renewLoop() {
	ticker := time.NewTicker(s.cfg.RouteRenew)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			all := s.registry.All()
			if len(all) == 0 {
				continue
			}
			conns := make([]route.Conn, 0, len(all))
			for _, c := range all {
				conns = append(conns, route.Conn{
					UID:       c.uid,
					ConnID:    c.id,
					Device:    c.device,
					WsAddr:    s.cfg.AdvertiseWs,
					RpcAddr:   s.cfg.AdvertiseRpc,
					UpdatedAt: time.Now().Unix(),
				})
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			err := s.deps.Routes.Renew(ctx, conns)
			cancel()
			if err != nil {
				logx.Errorf("路由续期失败: %v", err)
			}
		case <-s.stopAll:
			return
		}
	}
}

// tokenFromHandshake 从 Sec-WebSocket-Protocol 中提取 JWT。
//
// 约定：客户端提供两个子协议 "im.v1, <jwt>"；也兼容仅把 JWT 作为子协议传入。
func tokenFromHandshake(r *http.Request) (string, bool) {
	header := r.Header.Get("Sec-WebSocket-Protocol")
	if header == "" {
		return "", false
	}
	raw := strings.Split(header, ",")
	values := make([]string, 0, len(raw))
	for _, item := range raw {
		if v := strings.TrimSpace(item); v != "" {
			values = append(values, v)
		}
	}
	for i, v := range values {
		if v == "im.v1" && i+1 < len(values) {
			return values[i+1], true
		}
	}
	for _, v := range values {
		if strings.Count(v, ".") == 2 {
			return v, true
		}
	}
	return "", false
}

// handleWS 处理一次 WebSocket 握手与连接生命周期。
func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	if s.draining.Load() {
		http.Error(w, "服务正在关闭", http.StatusServiceUnavailable)
		return
	}
	claims, hasToken, err := s.verifyHandshakeToken(r)
	if err != nil {
		http.Error(w, "token 非法", http.StatusUnauthorized)
		return
	}
	wsConn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		logx.Errorf("websocket 升级失败: %v", err)
		return
	}
	defer wsConn.Close()
	if !hasToken {
		claims, err = s.authenticateFirstFrame(wsConn)
		if err != nil {
			logx.Infof("首帧鉴权失败: %v", err)
			return
		}
	}
	device := claims.Device
	if device == "" {
		device = "web"
	}
	authCtx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	authResp, err := s.deps.User.AuthCheck(authCtx, &userpb.AuthCheckReq{
		Uid: claims.UID, Device: device, Jti: claims.ID,
	})
	cancel()
	if err != nil {
		s.writeErrorAndClose(wsConn, errs.ErrBusy, "鉴权服务不可用")
		return
	}
	if !authResp.GetOk() {
		code := errs.Code(authResp.GetCode())
		if code == errs.OK {
			code = errs.ErrUnauthorized
		}
		reason := authResp.GetReason()
		if reason == "" {
			reason = errs.Message(code)
		}
		s.writeErrorAndClose(wsConn, code, reason)
		return
	}

	conn := newConn(idgen.ConnID(device), claims.UID, device, wsConn, s.cfg.SendQueue)
	s.kickSameDevice(r.Context(), conn)
	s.registry.Add(conn)
	safego.Go("gateway.writePump:"+conn.id, func() { conn.writePump(s.cfg.PingInterval) })

	registerCtx, cancelRegister := context.WithTimeout(context.Background(), 3*time.Second)
	err = s.deps.Routes.Register(registerCtx, route.Conn{
		UID:     conn.uid,
		ConnID:  conn.id,
		Device:  conn.device,
		WsAddr:  s.cfg.AdvertiseWs,
		RpcAddr: s.cfg.AdvertiseRpc,
	})
	cancelRegister()
	if err != nil {
		conn.CloseWith(errs.ErrInternal, "路由注册失败")
		s.registry.Remove(conn)
		return
	}
	logx.Infof("连接建立 uid=%s conn=%s device=%s", conn.uid, conn.id, conn.device)
	safego.Go("gateway.presenceOnline:"+conn.uid, func() {
		s.setOnline(conn.uid)
		s.broadcastPresence(conn.uid, true)
	})

	s.readLoop(conn)

	// 连接退出：注销、删路由、必要时广播离线。
	conn.CloseNormal()
	s.registry.Remove(conn)
	cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 3*time.Second)
	_ = s.deps.Routes.Delete(cleanupCtx, conn.uid, conn.id)
	remain, listErr := s.deps.Routes.List(cleanupCtx, conn.uid)
	cancelCleanup()
	if listErr == nil && len(remain) == 0 {
		safego.Go("gateway.presenceOffline:"+conn.uid, func() {
			s.setOnline(conn.uid)
			s.broadcastPresence(conn.uid, false)
		})
	}
	logx.Infof("连接断开 uid=%s conn=%s", conn.uid, conn.id)
}

// verifyHandshakeToken 校验握手头里的 token（不存在时返回 hasToken=false）。
func (s *Server) verifyHandshakeToken(r *http.Request) (*xjwt.Claims, bool, error) {
	token, ok := tokenFromHandshake(r)
	if !ok {
		return nil, false, nil
	}
	claims, err := s.deps.JWT.VerifyAccess(token)
	if err != nil {
		return nil, true, err
	}
	return claims, true, nil
}

// authenticateFirstFrame 在 wsAuthTimeout 内等待首帧 auth 鉴权。
func (s *Server) authenticateFirstFrame(wsConn *websocket.Conn) (*xjwt.Claims, error) {
	_ = wsConn.SetReadDeadline(time.Now().Add(s.cfg.AuthTimeout))
	_, raw, err := wsConn.ReadMessage()
	if err != nil {
		return nil, err
	}
	env, err := protocol.Parse(raw)
	if err != nil {
		return nil, err
	}
	if env.Type != protocol.TypeAuth || env.Data == "" {
		s.writeErrorAndClose(wsConn, errs.ErrAuthTimeout, "首帧必须是 auth 类型")
		return nil, errs.New(errs.ErrAuthTimeout, "")
	}
	claims, err := s.deps.JWT.VerifyAccess(env.Data)
	if err != nil {
		s.writeErrorAndClose(wsConn, errs.ErrUnauthorized, "token 非法")
		return nil, err
	}
	return claims, nil
}

// writeErrorAndClose 向尚未建立连接的 ws 写入 error 帧后关闭。
func (s *Server) writeErrorAndClose(wsConn *websocket.Conn, code errs.Code, reason string) {
	env := protocol.NewErrorFrame("", int(code), reason, time.Now().Unix())
	raw, err := env.Marshal()
	if err == nil {
		_ = wsConn.SetWriteDeadline(time.Now().Add(time.Second))
		_ = wsConn.WriteMessage(websocket.TextMessage, raw)
	}
	_ = wsConn.WriteControl(websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.ClosePolicyViolation, reason), time.Now().Add(time.Second))
	_ = wsConn.Close()
}

// kickSameDevice 踢掉同端类型的旧连接（同类型端点只允许一个登录）。
func (s *Server) kickSameDevice(ctx context.Context, conn *Conn) {
	conns, err := s.deps.Routes.ListByDevice(ctx, conn.uid, conn.device)
	if err != nil {
		logx.Errorf("查询同端旧连接失败: %v", err)
		return
	}
	for _, rc := range conns {
		if rc.ConnID == conn.id {
			continue
		}
		if local, ok := s.registry.Get(rc.ConnID); ok {
			local.CloseWith(errs.ErrSessionTaken, "同类型端点在其它地方登录")
			continue
		}
		if s.deps.Gateway != nil && rc.RpcAddr != "" {
			if _, err := s.deps.Gateway.Kick(ctx, rc.RpcAddr, conn.uid, []string{rc.ConnID},
				"同类型端点在其它地方登录", int32(errs.ErrSessionTaken)); err != nil {
				logx.Errorf("跨网关踢旧连接失败 conn=%s: %v", rc.ConnID, err)
				continue
			}
		}
		_ = s.deps.Routes.Delete(ctx, conn.uid, rc.ConnID)
	}
}

// readLoop 读取并分发客户端帧，直到连接出错或关闭。
func (s *Server) readLoop(c *Conn) {
	c.ws.SetReadLimit(s.cfg.MaxMessageBytes)
	resetDeadline := func() {
		_ = c.ws.SetReadDeadline(time.Now().Add(s.cfg.PongTimeout))
	}
	resetDeadline()
	c.ws.SetPongHandler(func(string) error {
		resetDeadline()
		return nil
	})
	invalid := 0
	for {
		_, raw, err := c.ws.ReadMessage()
		if err != nil {
			return
		}
		resetDeadline()
		env, parseErr := protocol.Parse(raw)
		if parseErr != nil {
			invalid++
			_ = c.Enqueue(protocol.NewErrorFrame("", int(errs.ErrInvalidParam), "非法 JSON", time.Now().Unix()))
			if invalid >= maxInvalidFrames {
				c.CloseWith(errs.ErrInvalidParam, "非法帧过多")
				return
			}
			continue
		}
		switch env.Type {
		case protocol.TypePing:
			_ = c.Enqueue(protocol.NewPong(time.Now().Unix()))
		case protocol.TypePong:
			// 心跳响应仅用于刷新读超时（已在上方处理）。
		case protocol.TypeAck, protocol.TypeError:
			// 客户端不应上行 ack/error，忽略即可。
		case protocol.TypeAuth:
			_ = c.Enqueue(protocol.NewErrorFrame("", int(errs.ErrInvalidParam), "连接已鉴权", time.Now().Unix()))
		case protocol.TypeMsg:
			s.handleUplink(c, env)
		default:
			_ = c.Enqueue(protocol.NewErrorFrame("", int(errs.ErrUnsupported), "不支持的帧类型", time.Now().Unix()))
		}
	}
}

// handleUplink 处理上行消息：立即回 receipt ACK，然后异步投递到 im 并回业务结果。
func (s *Server) handleUplink(c *Conn, env *protocol.Envelope) {
	if err := env.ValidateMessage(int(s.cfg.MaxMessageBytes)); err != nil {
		e := errs.From(err)
		_ = c.Enqueue(protocol.NewErrorFrame(env.RefID, int(e.Code), e.Msg, time.Now().Unix()))
		return
	}
	reqID := env.RefID
	_ = c.Enqueue(protocol.NewReceiptAck(reqID, time.Now().Unix()))
	req := &impb.PushReq{
		From:         c.uid,
		To:           env.To,
		MsgType:      int32(env.MsgType),
		Data:         env.Data,
		ReqId:        reqID,
		SenderConnId: c.id,
		SenderGw:     s.cfg.AdvertiseRpc,
		Wait:         true,
	}
	if !s.submit(func() { s.pushToIm(c, req) }) {
		_ = c.Enqueue(protocol.NewErrorFrame(reqID, int(errs.ErrBusy), errs.Message(errs.ErrBusy), time.Now().Unix()))
	}
}

// pushToIm 调用 im 服务并回推业务结果（异步、带超时与熔断）。
func (s *Server) pushToIm(c *Conn, req *impb.PushReq) {
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.ImTimeout)
	defer cancel()
	var (
		resp *impb.PushResp
		err  error
	)
	// 使用 go-zero 熔断器：im 服务变慢/失败时不拖垮 gateway 连接。
	breakerErr := breaker.Do("gateway.im.push", func() error {
		resp, err = s.deps.Im.Push(ctx, req)
		return err
	})
	if breakerErr != nil {
		logx.Errorf("调用 im 失败 reqid=%s: %v", req.ReqId, breakerErr)
		// 业务错误（如媒体参数非法/群不存在）原样回给客户端；基础设施错误统一提示稍后重试。
		e := errs.FromGRPC(breakerErr)
		code := e.Code
		msg := e.Msg
		if code == errs.ErrInternal || code == errs.OK {
			code = errs.ErrBusy
			msg = "消息处理失败，请稍后重试"
		}
		_ = c.Enqueue(protocol.NewErrorFrame(req.ReqId, int(code), msg, time.Now().Unix()))
		return
	}
	if resp.GetCode() != 0 {
		_ = c.Enqueue(protocol.NewErrorFrame(req.ReqId, int(resp.GetCode()), resp.GetMsg(), time.Now().Unix()))
		return
	}
	if failed := resp.GetFailed(); len(failed) > 0 {
		type failedItem struct {
			UID    string `json:"uid"`
			Reason string `json:"reason"`
		}
		items := make([]failedItem, 0, len(failed))
		for _, f := range failed {
			items = append(items, failedItem{UID: f.GetUid(), Reason: f.GetReason()})
		}
		payload, _ := json.Marshal(map[string]any{"failed": items, "msgId": resp.GetMsgId()})
		frame := &protocol.Envelope{
			Type:  protocol.TypeError,
			RefID: req.ReqId,
			Code:  int(errs.ErrDeliveryFailed),
			Msg:   errs.Message(errs.ErrDeliveryFailed),
			Data:  string(payload),
			TS:    time.Now().Unix(),
		}
		_ = c.Enqueue(frame)
		return
	}
	_ = c.Enqueue(protocol.NewResultAck(req.ReqId, resp.GetMsgId(), time.Now().Unix()))
}

// setOnline 通知 user 服务刷新在线状态（尽力而为）。
func (s *Server) setOnline(uid string) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := s.deps.User.SetOnline(ctx, &userpb.SetOnlineReq{Uid: uid}); err != nil {
		logx.Errorf("更新在线状态失败 uid=%s: %v", uid, err)
	}
}

// broadcastPresence 把上线/下线事件推送给好友（尽力而为，失败仅记日志）。
func (s *Server) broadcastPresence(uid string, online bool) {
	if s.deps.Gateway == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ids, err := s.deps.User.ListFriendIDs(ctx, &userpb.UIDReq{Uid: uid})
	if err != nil {
		logx.Errorf("查询好友列表失败 uid=%s: %v", uid, err)
		return
	}
	count := 0
	for _, friend := range ids.GetUids() {
		if count >= presenceFriendLimit {
			break
		}
		conns, err := s.deps.Routes.List(ctx, friend)
		if err != nil || len(conns) == 0 {
			continue
		}
		frame := protocol.NewPresence(uid, friend, online, time.Now().Unix())
		raw, err := frame.Marshal()
		if err != nil {
			continue
		}
		byGateway := make(map[string][]*gatewaypb.Target)
		for _, rc := range conns {
			byGateway[rc.RpcAddr] = append(byGateway[rc.RpcAddr], &gatewaypb.Target{ConnId: rc.ConnID})
		}
		for addr, targets := range byGateway {
			if _, pushErr := s.deps.Gateway.Push(ctx, addr, raw, targets, ""); pushErr != nil {
				logx.Errorf("推送 presence 失败 addr=%s: %v", addr, pushErr)
			}
		}
		count++
	}
}
