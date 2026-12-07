// Package config 定义 gogoim 的配置结构、加载与派生逻辑。
//
// 配置文件在 go-zero 配置基础上扩展：保留 go-zero 的 log/etcd 以及 RPC 段落
// （listenOn、etcd、inherit）语义，同时增加 gateway/user/im/postgres/redis/auth 等段落。
// 因为 go-zero 的 sqlx 不支持 PostgreSQL 占位符风格，本项目的 PG 访问直接使用
// database/sql + pgx stdlib 驱动，配置里使用 postgres 段落描述连接参数。
package config

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/discov"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/zrpc"
)

// DefaultConfigPath 是 CLI 默认读取的配置文件名称。
const DefaultConfigPath = "imconfig.yml"

// defaultAPITimeout 是 HTTP API 的默认超时（毫秒）。
const defaultAPITimeout = 3000

// Config 是 gogoim 的完整配置。
type Config struct {
	Name          string          `json:",optional"`
	Log           logx.LogConf    `json:"log,optional"`
	Etcd          discov.EtcdConf `json:",optional"`
	Redis         RedisConf
	Postgres      PostgresConf
	Gateway       GatewayConf
	User          UserConf
	Im            ImConf
	UserRpc       RPCConf `json:",optional,inherit"`
	ImRpc         RPCConf `json:",optional,inherit"`
	GatewayRpc    RPCConf `json:",optional,inherit"`
	Auth          AuthConf
	RefreshSecret string `json:",optional"`
	RefreshExpire int64  `json:",default=172800"`
	AdminKey      string `json:",optional"`
	Lifecycle     LifecycleConf
	Demo          DemoConf
	OSS           OSSConf `json:",optional"`
	Timeout       int64   `json:",optional"`
}

// RedisConf 描述 Redis 连接；type 支持 node/cluster，db 仅 node 模式生效。
type RedisConf struct {
	Host     string `json:",default=127.0.0.1"`
	Port     int    `json:",default=6379"`
	Pass     string `json:",optional"`
	DB       int    `json:",default=0"`
	Type     string `json:",default=node,options=node|cluster"`
	PoolSize int    `json:",default=100"`
}

// Addr 返回 host:port 形式的 Redis 地址。
func (r RedisConf) Addr() string {
	return net.JoinHostPort(r.Host, strconv.Itoa(r.Port))
}

// IsCluster 返回是否为集群模式。
func (r RedisConf) IsCluster() bool {
	return r.Type == "cluster"
}

// PostgresConf 描述 PostgreSQL 连接；driver=memory 时使用内存存储（仅开发/测试）。
type PostgresConf struct {
	DSN             string `json:",optional"`
	Driver          string `json:",default=postgres,options=postgres|memory"`
	MaxOpen         int    `json:",default=20"`
	MaxIdle         int    `json:",default=10"`
	ConnMaxLifetime int    `json:",default=3600"` // 秒
	AutoMigrate     bool   `json:",default=true"`
}

// LifecycleConf 描述进程生命周期参数。
type LifecycleConf struct {
	ShutdownTimeout int `json:",default=10"` // 优雅关闭总超时（秒）
}

// OSSConf 描述对象存储（图片/语音/文件消息）配置。
//
// 默认驱动 minio；memory 驱动仅用于单元测试/无对象存储的开发环境（数据存进程内存，重启丢失）。
// 只有 im 服务会初始化对象存储；user/gateway 服务即使未配置 oss 也能正常运行。
type OSSConf struct {
	Driver           string `json:",default=minio,options=minio|memory"`
	Endpoint         string `json:",optional"`          // 服务端访问地址，如 http://127.0.0.1:7000
	PublicEndpoint   string `json:",optional"`          // 对外访问地址（容器部署时填宿主机/公网地址），仅用于生成签名 URL
	Region           string `json:",default=us-east-1"` // S3/MinIO 地域；默认 MinIO 的 us-east-1，设置后签名 URL 无需探测 bucket 地域
	Bucket           string `json:",default=gogoim"`
	AccessKey        string `json:",optional"`
	SecretKey        string `json:",optional"`
	UseSSL           bool   `json:",optional"` // endpoint 未带 http(s) 前缀时生效
	AutoCreateBucket bool   `json:",default=true"`
	PresignExpire    int64  `json:",default=3600"`     // 签名 URL 有效期（秒）
	MaxUploadBytes   int64  `json:",default=20971520"` // 单个文件上传上限（字节，默认 20MB）
	ValidateKey      bool   `json:",optional"`         // 发送媒体消息时是否 Stat 校验对象存在
	KeyPrefix        string `json:",default=im"`       // 对象 key 前缀（限制客户端只能引用该前缀下的对象）
}

// WithDefaults 补齐 oss 段落缺省值（用于 oss 段落整体缺省的配置）。
func (o OSSConf) WithDefaults() OSSConf {
	if o.Driver == "" {
		o.Driver = "minio"
	}
	if o.Bucket == "" {
		o.Bucket = "gogoim"
	}
	if o.PresignExpire <= 0 {
		o.PresignExpire = 3600
	}
	if o.MaxUploadBytes <= 0 {
		o.MaxUploadBytes = 20971520
	}
	if o.KeyPrefix == "" {
		o.KeyPrefix = "im"
	}
	if o.Region == "" {
		o.Region = "us-east-1"
	}
	return o
}

// IsMemory 返回是否使用内存对象存储（测试/无 OSS 环境）。
func (o OSSConf) IsMemory() bool {
	return o.WithDefaults().Driver == "memory"
}

// DemoConf 描述演示页面挂载参数。
type DemoConf struct {
	Dir string `json:",default=demo"`
}

// UserConf 描述 user 服务配置。
type UserConf struct {
	API      string `json:",default=http://127.0.0.1:8081"` // 供 CLI 调用的外部地址
	ListenOn string `json:",default=0.0.0.0:8081"`          // HTTP API 监听地址
}

// ImConf 描述 im 服务配置。
type ImConf struct {
	API                 string `json:",default=http://127.0.0.1:8082"`
	ListenOn            string `json:",default=0.0.0.0:8082"`
	GroupMsgMax         int    `json:",default=20000"` // 单群队列消息上限，超出丢最旧
	GroupMemberMax      int    `json:",default=2000"`  // 群成员上限
	GroupMemberBatchNum int    `json:",default=200"`   // 群成员扇出批大小
	GroupMsgDriver      string `json:",default=memory,options=memory|redis|kafka"`
	QueueDriver         string `json:",optional"`     // 私聊分片队列驱动，空则跟随 GroupMsgDriver
	PrivateShards       int    `json:",default=16"`   // 私聊队列分片数
	GroupQueueWorkers   int    `json:",default=4"`    // 群消息消费 worker 数
	DeliveryWait        int64  `json:",default=2000"` // 同步等待投递结果上限（毫秒）
	MaxDataBytes        int    `json:",default=32768"`
}

// ShardQueueDriver 返回私聊分片队列使用的驱动；未单独配置时跟随 GroupMsgDriver。
func (c ImConf) ShardQueueDriver() string {
	if c.QueueDriver != "" {
		return c.QueueDriver
	}
	return c.GroupMsgDriver
}

// GatewayConf 描述 gateway 服务配置。
type GatewayConf struct {
	WsListenOn        string `json:",default=0.0.0.0:8080"`
	APIListenOn       string `json:",default=0.0.0.0:8083"`
	AdvertiseWs       string `json:",optional"` // 写入路由表的可达地址，空则取 WsListenOn
	AdvertiseRpc      string `json:",optional"` // 写入路由表的 rpc 地址，空则取 GatewayRpc.ListenOn
	WsPath            string `json:",default=/ws"`
	WsPingInterval    int    `json:",default=25"` // 秒
	WsPongTimeout     int    `json:",default=60"` // 秒
	WsAuthTimeout     int    `json:",default=5"`  // 秒
	WsMaxMessageBytes int64  `json:",default=32768"`
	WsSendQueue       int    `json:",default=256"`
	WsInflight        int    `json:",default=4096"`
	ImWorkers         int    `json:",default=8"`    // 异步调用 im 的 worker 数
	RouteTTL          int    `json:",default=45"`   // 秒
	RouteRenew        int    `json:",default=15"`   // 秒
	ImTimeout         int64  `json:",default=1500"` // 毫秒
}

// RPCConf 描述一个 RPC 段落：监听地址、etcd 发现（可 inherit 根 etcd）与直连 endpoints。
//
// 这里不直接嵌入 zrpc.RpcServerConf，因为 go-zero 的该校验要求 yaml 中必须写 Name，
// 而需求给定的配置只有 listenOn/etcd；Name/Log 由代码在构造时注入。
type RPCConf struct {
	ListenOn  string          `json:",optional"`
	Etcd      discov.EtcdConf `json:",optional,inherit"`
	Endpoints []string        `json:",optional"`
	Timeout   int64           `json:",default=2000"` // 毫秒
}

// AuthConf 描述 JWT 配置。
type AuthConf struct {
	AccessSecret   string `json:",optional"`
	PrivateKeyFile string `json:",optional"`
	PublicKeyFile  string `json:",optional"`
	AccessExpire   int64  `json:",default=1800"` // access token 有效期（秒）
}

// Load 读取并校验配置文件。
//
// 默认读取当前目录下 imconfig.yml；文件不存在时返回明确的提示信息，
// 便于 CLI 满足"没有配置文件则提示缺少配置文件"的需求。
func Load(path string) (*Config, error) {
	if path == "" {
		path = DefaultConfigPath
	}
	if _, err := os.Stat(path); err != nil {
		return nil, fmt.Errorf("缺少配置文件 %s，请使用 -c/--config 指定配置文件", path)
	}
	var c Config
	if err := conf.Load(path, &c); err != nil {
		return nil, fmt.Errorf("加载配置文件 %s 失败: %w", path, err)
	}
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("配置文件 %s 校验失败: %w", path, err)
	}
	return &c, nil
}

// Validate 校验配置项的完整性。
func (c *Config) Validate() error {
	if c.Auth.PrivateKeyFile == "" && c.Auth.PublicKeyFile == "" && c.Auth.AccessSecret == "" {
		return fmt.Errorf("auth 至少需要一种签名配置（privateKeyFile/publicKeyFile/accessSecret）")
	}
	if c.Auth.AccessExpire <= 0 {
		return fmt.Errorf("auth.accessExpire 必须大于 0")
	}
	if c.RefreshExpire <= 0 {
		return fmt.Errorf("refreshExpire 必须大于 0")
	}
	if _, _, err := SplitListenOn(c.Gateway.WsListenOn); err != nil {
		return fmt.Errorf("gateway.wsListenOn 非法: %w", err)
	}
	if _, _, err := SplitListenOn(c.Gateway.APIListenOn); err != nil {
		return fmt.Errorf("gateway.apiListenOn 非法: %w", err)
	}
	if _, _, err := SplitListenOn(c.User.ListenOn); err != nil {
		return fmt.Errorf("user.listenOn 非法: %w", err)
	}
	if _, _, err := SplitListenOn(c.Im.ListenOn); err != nil {
		return fmt.Errorf("im.listenOn 非法: %w", err)
	}
	if _, err := url.Parse(c.User.API); err != nil {
		return fmt.Errorf("user.api 非法: %w", err)
	}
	if _, err := url.Parse(c.Im.API); err != nil {
		return fmt.Errorf("im.api 非法: %w", err)
	}
	switch c.Postgres.Driver {
	case "postgres":
		if c.Postgres.DSN == "" {
			return fmt.Errorf("postgres.dsn 不能为空（driver=postgres）")
		}
	case "memory":
		// 内存驱动无需 DSN，仅用于开发/测试。
	default:
		return fmt.Errorf("postgres.driver 只支持 postgres/memory，当前为 %q", c.Postgres.Driver)
	}
	switch c.Im.GroupMsgDriver {
	case "memory", "redis", "kafka":
	default:
		return fmt.Errorf("im.groupMsgDriver 只支持 memory/redis/kafka，当前为 %q", c.Im.GroupMsgDriver)
	}
	if c.Im.PrivateShards <= 0 {
		return fmt.Errorf("im.privateShards 必须大于 0")
	}
	if c.Im.GroupMemberBatchNum <= 0 {
		return fmt.Errorf("im.groupMemberBatchNum 必须大于 0")
	}
	if c.Im.GroupMemberMax <= 0 {
		return fmt.Errorf("im.groupMemberMax 必须大于 0")
	}
	if c.Gateway.RouteTTL <= 0 || c.Gateway.RouteRenew <= 0 {
		return fmt.Errorf("gateway.routeTTL/routeRenew 必须大于 0")
	}
	if c.Gateway.RouteRenew >= c.Gateway.RouteTTL {
		return fmt.Errorf("gateway.routeRenew 必须小于 gateway.routeTTL，否则路由会过期")
	}
	if c.Gateway.WsSendQueue <= 0 || c.Gateway.WsInflight <= 0 {
		return fmt.Errorf("gateway.wsSendQueue/wsInflight 必须大于 0")
	}
	if c.AdminKey == "" {
		return fmt.Errorf("adminKey 不能为空（管理 API 与 CLI 使用）")
	}
	if c.Lifecycle.ShutdownTimeout <= 0 {
		return fmt.Errorf("lifecycle.shutdownTimeout 必须大于 0")
	}
	// oss 为可选段落：只有 im 服务需要对象存储；段落存在时校验驱动与必填项，
	// 连接是否可用由 im 启动时的 oss.New 负责（避免 user/gateway 被 OSS 配置绑死）。
	if c.OSS.Driver != "" {
		o := c.OSS.WithDefaults()
		switch o.Driver {
		case "minio":
			if o.Endpoint == "" {
				return fmt.Errorf("oss.endpoint 不能为空（driver=minio）")
			}
			if o.AccessKey == "" || o.SecretKey == "" {
				return fmt.Errorf("oss.accessKey/oss.secretKey 不能为空（driver=minio）")
			}
		case "memory":
			// 内存驱动无需连接配置，仅用于测试/无对象存储环境。
		default:
			return fmt.Errorf("oss.driver 只支持 minio/memory，当前为 %q", o.Driver)
		}
		if o.Bucket == "" {
			return fmt.Errorf("oss.bucket 不能为空")
		}
		if o.PresignExpire <= 0 {
			return fmt.Errorf("oss.presignExpire 必须大于 0")
		}
		if o.MaxUploadBytes <= 0 {
			return fmt.Errorf("oss.maxUploadBytes 必须大于 0")
		}
	}
	return nil
}

// OSSConfig 返回补齐缺省值后的对象存储配置（oss 段落缺省时仍得到可用的默认值）。
func (c *Config) OSSConfig() OSSConf {
	return c.OSS.WithDefaults()
}

// SplitListenOn 把 "0.0.0.0:8080" 拆分为 host 与 port。
func SplitListenOn(addr string) (host string, port int, err error) {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return "", 0, err
	}
	port, err = strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return "", 0, fmt.Errorf("端口非法: %s", portStr)
	}
	return host, port, nil
}

// ShutdownTimeout 返回优雅关闭总超时。
func (c *Config) ShutdownTimeout() time.Duration {
	if c.Lifecycle.ShutdownTimeout <= 0 {
		return 10 * time.Second
	}
	return time.Duration(c.Lifecycle.ShutdownTimeout) * time.Second
}

// APITimeout 返回 HTTP API 超时。
func (c *Config) APITimeout() time.Duration {
	if c.Timeout <= 0 {
		return defaultAPITimeout * time.Millisecond
	}
	return time.Duration(c.Timeout) * time.Millisecond
}

// DialAddr 把监听地址转换为可用于本机内部拨号的地址（0.0.0.0 -> 127.0.0.1）。
//
// 用途：api 层通过 rpc 调用同进程的 rpc server，拨号地址不能沿用监听通配地址。
func (c *Config) DialAddr(listenOn string) (string, error) {
	host, port, err := SplitListenOn(listenOn)
	if err != nil {
		return "", err
	}
	switch host {
	case "", "0.0.0.0", "[::]", "::":
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, strconv.Itoa(port)), nil
}

// serviceConf 构造 go-zero ServiceConf，注入名称与日志配置。
func (c *Config) serviceConf(name string) service.ServiceConf {
	return service.ServiceConf{
		Name: name,
		Log:  c.Log,
		Mode: service.ProMode,
	}
}

// RestConf 依据监听地址构造 go-zero rest.RestConf。
func (c *Config) RestConf(listenOn, name string) (rest.RestConf, error) {
	host, port, err := SplitListenOn(listenOn)
	if err != nil {
		return rest.RestConf{}, err
	}
	return rest.RestConf{
		ServiceConf: c.serviceConf(name),
		Host:        host,
		Port:        port,
		Timeout:     c.APITimeout().Milliseconds(),
	}, nil
}

// RPCListenOn 返回指定 RPC 段落的监听地址；为空时报错。
func (c *Config) RPCListenOn(rc RPCConf, name string) (string, error) {
	if rc.ListenOn == "" {
		return "", fmt.Errorf("%s.listenOn 不能为空", name)
	}
	return rc.ListenOn, nil
}

// RPC 构造 go-zero zrpc.RpcServerConf：注入名称/日志，保留 etcd 配置。
func (c *Config) RPC(rc RPCConf, name string) (zrpc.RpcServerConf, error) {
	listenOn, err := c.RPCListenOn(rc, name)
	if err != nil {
		return zrpc.RpcServerConf{}, err
	}
	timeout := rc.Timeout
	if timeout <= 0 {
		timeout = defaultAPITimeout
	}
	return zrpc.RpcServerConf{
		ServiceConf: c.serviceConf(name),
		ListenOn:    listenOn,
		Etcd:        rc.Etcd,
		Timeout:     timeout,
	}, nil
}

// RPCClient 构造指向某个服务的 zrpc 客户端配置。
//
// 优先使用 endpoints 直连（无需 etcd），否则使用该段落 etcd 配置
// （缺失时按 go-zero inherit 规则继承根 etcd）。
func (c *Config) RPCClient(rc RPCConf, timeout time.Duration) zrpc.RpcClientConf {
	if timeout <= 0 {
		timeout = time.Duration(rc.Timeout) * time.Millisecond
	}
	if len(rc.Endpoints) > 0 {
		return zrpc.RpcClientConf{
			Endpoints: rc.Endpoints,
			NonBlock:  true,
			Timeout:   timeout.Milliseconds(),
		}
	}
	return zrpc.RpcClientConf{
		Etcd:     rc.Etcd,
		NonBlock: true,
		Timeout:  timeout.Milliseconds(),
	}
}
