// Package e2e 提供进程内端到端测试：真实启动 user/im/gateway 三套服务，
// 使用 miniredis 与内存存储，覆盖私聊、幂等、群聊、踢下线、优雅关闭。
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gorilla/websocket"
	"github.com/zeromicro/go-zero/core/logx"

	gatewayboot "gogoim/app/gateway/boot"
	imboot "gogoim/app/im/boot"
	userboot "gogoim/app/user/boot"
	coreboot "gogoim/internal/boot"
	"gogoim/internal/config"
	"gogoim/internal/protocol"
	"gogoim/internal/runner"
	"gogoim/internal/safego"
)

// Stack 是一套运行中的三服务组合。
type Stack struct {
	Miniredis *miniredis.Miniredis
	Config    *config.Config
	Comps     []runner.Component
	closers   []func()
	stopOnce  sync.Once

	UserAPI     string
	ImAPI       string
	GatewayAPI  string
	GatewayWS   string
	UserRPC     string
	ImRPC       string
	GatewayRPC  string
	GatewayPath string
}

// freeAddr 申请一个空闲的 127.0.0.1 端口。
func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("申请端口失败: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

// keysDir 返回仓库根目录（用于定位 JWT 开发密钥）。
func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("无法定位测试文件")
	}
	return filepath.Dir(filepath.Dir(filepath.Dir(file)))
}

// baseHTTP 把监听地址转为 HTTP 基地址。
func baseHTTP(addr string) string { return "http://" + addr }

// waitTCP 轮询等待端口可连接。
func waitTCP(t *testing.T, addr string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("等待端口 %s 就绪超时", addr)
}

// StartStack 启动三套服务并等待端口就绪。
func StartStack(t *testing.T) *Stack {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("启动 miniredis 失败: %v", err)
	}
	t.Cleanup(mr.Close)
	portStr := mr.Port()
	var redisPort int
	if _, err := fmt.Sscanf(portStr, "%d", &redisPort); err != nil {
		t.Fatalf("解析 miniredis 端口失败: %v", err)
	}

	cfg := testConfig(t, mr.Host(), redisPort)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("测试配置非法: %v", err)
	}
	coreboot.SetupHTTPErrorHandler()

	userApp, err := userboot.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("装配 user 服务失败: %v", err)
	}
	imApp, err := imboot.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("装配 im 服务失败: %v", err)
	}
	gwApp, err := gatewayboot.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("装配 gateway 服务失败: %v", err)
	}

	s := &Stack{
		Miniredis:   mr,
		Config:      cfg,
		UserAPI:     baseHTTP(cfg.User.ListenOn),
		ImAPI:       baseHTTP(cfg.Im.ListenOn),
		GatewayAPI:  baseHTTP(cfg.Gateway.APIListenOn),
		GatewayWS:   "ws://" + cfg.Gateway.WsListenOn + cfg.Gateway.WsPath,
		UserRPC:     cfg.UserRpc.ListenOn,
		ImRPC:       cfg.ImRpc.ListenOn,
		GatewayRPC:  cfg.GatewayRpc.ListenOn,
		GatewayPath: cfg.Gateway.WsPath,
	}
	s.Comps = append(s.Comps, userApp.Comps...)
	s.Comps = append(s.Comps, imApp.Comps...)
	s.Comps = append(s.Comps, gwApp.Comps...)
	s.closers = append(s.closers, userApp.Close, imApp.Close, gwApp.Close)

	for _, comp := range s.Comps {
		c := comp
		safego.Go("e2e.start."+c.Name(), func() {
			if err := c.Start(); err != nil {
				logx.Errorf("e2e 组件 %s 退出: %v", c.Name(), err)
			}
		})
	}
	for _, addr := range []string{cfg.User.ListenOn, cfg.Im.ListenOn, cfg.Gateway.APIListenOn,
		cfg.UserRpc.ListenOn, cfg.ImRpc.ListenOn, cfg.GatewayRpc.ListenOn, cfg.Gateway.WsListenOn} {
		waitTCP(t, addr, 5*time.Second)
	}
	t.Logf("ports userApi=%s userRpc=%s imApi=%s imRpc=%s gwWs=%s gwApi=%s gwRpc=%s",
		cfg.User.ListenOn, cfg.UserRpc.ListenOn, cfg.Im.ListenOn, cfg.ImRpc.ListenOn,
		cfg.Gateway.WsListenOn, cfg.Gateway.APIListenOn, cfg.GatewayRpc.ListenOn)
	return s
}

// Stop 逆序停止全部组件并释放资源（幂等）。
func (s *Stack) Stop() {
	s.stopOnce.Do(func() {
		for i := len(s.Comps) - 1; i >= 0; i-- {
			c := s.Comps[i]
			if err := c.Stop(); err != nil {
				logx.Errorf("e2e 停止组件 %s 失败: %v", c.Name(), err)
			}
		}
		for i := len(s.closers) - 1; i >= 0; i-- {
			s.closers[i]()
		}
	})
}

// testConfig 构造一份完整测试配置（不依赖 yaml 默认值填充）。
func testConfig(t *testing.T, redisHost string, redisPort int) *config.Config {
	t.Helper()
	root := repoRoot(t)
	userAPI := freeAddr(t)
	userRPC := freeAddr(t)
	imAPI := freeAddr(t)
	imRPC := freeAddr(t)
	gwWS := freeAddr(t)
	gwAPI := freeAddr(t)
	gwRPC := freeAddr(t)
	return &config.Config{
		Name: "gogoim-e2e",
		Log: logx.LogConf{
			Mode:     "console",
			Encoding: "plain",
			Level:    "error",
		},
		Redis: config.RedisConf{
			Host: redisHost, Port: redisPort, Type: "node", PoolSize: 20,
		},
		Postgres: config.PostgresConf{Driver: "memory", AutoMigrate: true, MaxOpen: 5, MaxIdle: 2, ConnMaxLifetime: 60},
		OSS: config.OSSConf{
			Driver: "memory", Bucket: "gogoim-test", PresignExpire: 3600,
			MaxUploadBytes: 1 << 20, KeyPrefix: "im", AutoCreateBucket: true,
			Region: "us-east-1",
		},
		Gateway: config.GatewayConf{
			WsListenOn: gwWS, APIListenOn: gwAPI, WsPath: "/ws",
			WsPingInterval: 25, WsPongTimeout: 60, WsAuthTimeout: 5,
			WsMaxMessageBytes: 32768, WsSendQueue: 256, WsInflight: 1024,
			ImWorkers: 2, RouteTTL: 45, RouteRenew: 15, ImTimeout: 2000,
		},
		User: config.UserConf{API: baseHTTP(userAPI), ListenOn: userAPI},
		Im: config.ImConf{
			API: baseHTTP(imAPI), ListenOn: imAPI,
			GroupMsgMax: 2000, GroupMemberMax: 10, GroupMemberBatchNum: 2,
			GroupMsgDriver: "memory", PrivateShards: 4, GroupQueueWorkers: 2,
			DeliveryWait: 2000, MaxDataBytes: 32768,
		},
		UserRpc:    config.RPCConf{ListenOn: userRPC, Endpoints: []string{userRPC}, Timeout: 2000},
		ImRpc:      config.RPCConf{ListenOn: imRPC, Endpoints: []string{imRPC}, Timeout: 2000},
		GatewayRpc: config.RPCConf{ListenOn: gwRPC, Endpoints: []string{gwRPC}, Timeout: 2000},
		Auth: config.AuthConf{
			PrivateKeyFile: filepath.Join(root, "deploy", "keys", "jwt_private.pem"),
			PublicKeyFile:  filepath.Join(root, "deploy", "keys", "jwt_public.pem"),
			AccessExpire:   1800,
		},
		RefreshSecret: "e2e-refresh-secret",
		RefreshExpire: 172800,
		AdminKey:      "e2e-admin-key",
		Lifecycle:     config.LifecycleConf{ShutdownTimeout: 5},
		Demo:          config.DemoConf{Dir: filepath.Join(root, "demo")},
	}
}

// HTTPResponse 是 HTTP 调用的响应。
type HTTPResponse struct {
	Status int
	Body   []byte
}

// JSON 把响应体解析为指定类型。
func (r HTTPResponse) JSON(t *testing.T, out any) {
	t.Helper()
	if err := json.Unmarshal(r.Body, out); err != nil {
		t.Fatalf("解析响应失败: %v，原始响应: %s", err, r.Body)
	}
}

// DoJSON 发起 JSON 请求；adminKey/token 至少为空。
func DoJSON(t *testing.T, method, url, adminKey, token string, body any) HTTPResponse {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("序列化请求失败: %v", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("构造请求失败: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if adminKey != "" {
		req.Header.Set("X-Admin-Key", adminKey)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("请求 %s 失败: %v", url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return HTTPResponse{Status: resp.StatusCode, Body: raw}
}

// DoMultipart 以 multipart/form-data 上传单个文件（字段名 field）。
func DoMultipart(t *testing.T, url, adminKey, token, field, filename string, content []byte) HTTPResponse {
	t.Helper()
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	part, err := writer.CreateFormFile(field, filename)
	if err != nil {
		t.Fatalf("构造 multipart 失败: %v", err)
	}
	if _, err := part.Write(content); err != nil {
		t.Fatalf("写入 multipart 失败: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("关闭 multipart 失败: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, url, &buf)
	if err != nil {
		t.Fatalf("构造请求失败: %v", err)
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())
	if adminKey != "" {
		req.Header.Set("X-Admin-Key", adminKey)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("上传请求失败: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return HTTPResponse{Status: resp.StatusCode, Body: raw}
}

// waitOnline 轮询 gateway 控制面接口，等待用户完成连接注册（路由表可见）。
//
// WebSocket 握手返回 101 时，服务端的鉴权与路由注册可能仍在进行，因此测试需要显式等待。
func waitOnline(t *testing.T, stack *Stack, uid string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp := DoJSON(t, http.MethodGet, stack.GatewayAPI+"/v1/presence?uid="+uid, stack.Config.AdminKey, "", nil)
		if resp.Status == http.StatusOK {
			var out struct {
				Online bool `json:"online"`
			}
			if err := json.Unmarshal(resp.Body, &out); err == nil && out.Online {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("等待用户 %s 上线超时", uid)
}

// wsClient 是测试用 WebSocket 客户端，帧通过 channel 读取。
type wsClient struct {
	t      *testing.T
	conn   *websocket.Conn
	frames chan *protocol.Envelope
	closed chan struct{}
}

// WrapWS 把已建立的连接包装为测试客户端（用于期望服务端主动关闭的场景）。
func WrapWS(t *testing.T, conn *websocket.Conn) *wsClient {
	t.Helper()
	c := &wsClient{
		t:      t,
		conn:   conn,
		frames: make(chan *protocol.Envelope, 128),
		closed: make(chan struct{}),
	}
	safego.Go("e2e.wsReader", c.readLoop)
	return c
}

// DialWS 使用 Sec-WebSocket-Protocol: "im.v1, <token>" 建立连接并开始读帧。
func DialWS(t *testing.T, url, token string) *wsClient {
	t.Helper()
	dialer := websocket.Dialer{
		HandshakeTimeout: 5 * time.Second,
		Subprotocols:     []string{"im.v1", token},
	}
	conn, resp, err := dialer.Dial(url, nil)
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		t.Fatalf("连接 WebSocket 失败: %v (http=%d)", err, status)
	}
	c := &wsClient{
		t:      t,
		conn:   conn,
		frames: make(chan *protocol.Envelope, 128),
		closed: make(chan struct{}),
	}
	safego.Go("e2e.wsReader", c.readLoop)
	return c
}

// readLoop 持续读取服务端帧。
func (c *wsClient) readLoop() {
	defer close(c.closed)
	for {
		_, raw, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		env, err := protocol.Parse(raw)
		if err != nil {
			continue
		}
		select {
		case c.frames <- env:
		default:
		}
	}
}

// Send 发送一个 Envelope。
func (c *wsClient) Send(env *protocol.Envelope) {
	c.t.Helper()
	raw, err := env.Marshal()
	if err != nil {
		c.t.Fatalf("序列化帧失败: %v", err)
	}
	if err := c.conn.WriteMessage(websocket.TextMessage, raw); err != nil {
		c.t.Fatalf("发送帧失败: %v", err)
	}
}

// fetch 尝试从帧通道取一帧。
func (c *wsClient) fetch() (*protocol.Envelope, bool) {
	select {
	case env := <-c.frames:
		return env, true
	default:
		return nil, false
	}
}

// Expect 等待满足条件的帧，超时失败；不匹配的帧被跳过（如 presence）。
//
// 注意：连接关闭与残留帧可能同时就绪，因此关闭时先把已缓冲的帧取完再判定失败。
func (c *wsClient) Expect(desc string, timeout time.Duration, match func(*protocol.Envelope) bool) *protocol.Envelope {
	c.t.Helper()
	deadline := time.After(timeout)
	for {
		if env, ok := c.fetch(); ok {
			if match(env) {
				return env
			}
			continue
		}
		select {
		case env := <-c.frames:
			if match(env) {
				return env
			}
		case <-c.closed:
			for {
				env, ok := c.fetch()
				if !ok {
					c.t.Fatalf("连接已关闭，未等到 %s", desc)
				}
				if match(env) {
					return env
				}
			}
		case <-deadline:
			c.t.Fatalf("等待 %s 超时", desc)
		}
	}
}

// ExpectNo 断言在给定时间内没有满足条件的帧。
func (c *wsClient) ExpectNo(desc string, timeout time.Duration, match func(*protocol.Envelope) bool) {
	c.t.Helper()
	deadline := time.After(timeout)
	for {
		if env, ok := c.fetch(); ok {
			if match(env) {
				c.t.Fatalf("不应收到 %s，实际: %+v", desc, env)
			}
			continue
		}
		select {
		case env := <-c.frames:
			if match(env) {
				c.t.Fatalf("不应收到 %s，实际: %+v", desc, env)
			}
		case <-c.closed:
			return
		case <-deadline:
			return
		}
	}
}

// WaitClosed 等待连接关闭。
func (c *wsClient) WaitClosed(timeout time.Duration) bool {
	select {
	case <-c.closed:
		return true
	case <-time.After(timeout):
		return false
	}
}

// Close 主动关闭连接。
func (c *wsClient) Close() { _ = c.conn.Close() }

// isAck 判断是否为指定 refId 的 ack 帧。
func isAck(refID string, msg string) func(*protocol.Envelope) bool {
	return func(env *protocol.Envelope) bool {
		return env.Type == protocol.TypeAck && env.RefID == refID && (msg == "" || env.Msg == msg)
	}
}

// isMsgTo 判断是否为发往指定目标的消息帧。
func isMsgTo(to string) func(*protocol.Envelope) bool {
	return func(env *protocol.Envelope) bool {
		return env.Type == protocol.TypeMsg && env.To == to
	}
}

// isPresence 判断是否为指定用户的上线/下线通知。
func isPresence(uid, online string) func(*protocol.Envelope) bool {
	return func(env *protocol.Envelope) bool {
		return env.Type == protocol.TypePresence && env.From == uid && env.Data == online
	}
}

// isErrorWithCode 判断是否为指定错误码的 error 帧。
func isErrorWithCode(code int) func(*protocol.Envelope) bool {
	return func(env *protocol.Envelope) bool {
		return env.Type == protocol.TypeError && env.Code == code
	}
}

// contains 判断字符串是否包含子串。
func contains(s, sub string) bool { return strings.Contains(s, sub) }
