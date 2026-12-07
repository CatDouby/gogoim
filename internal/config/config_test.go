// Package config 的单元测试：默认值、inherit、派生配置与校验错误。
package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// validYAML 返回一份满足校验的最小配置。
func validYAML() string {
	return `name: gogoim
log:
  level: info
  encoding: plain
redis:
  host: 127.0.0.1
  port: 6380
  db: 2
postgres:
  driver: memory
etcd:
  hosts:
    - 127.0.0.1:2379
  key: rpcServer
gateway:
  wsListenOn: 127.0.0.1:18080
  apiListenOn: 127.0.0.1:18083
user:
  api: http://127.0.0.1:18081
  listenOn: 127.0.0.1:18081
im:
  api: http://127.0.0.1:18082
  listenOn: 127.0.0.1:18082
userRpc:
  listenOn: 127.0.0.1:19302
  etcd:
    key: userRpc
imRpc:
  listenOn: 127.0.0.1:19301
  etcd:
    key: imRpc
gatewayRpc:
  listenOn: 127.0.0.1:19300
  etcd:
    key: gatewayRpc
auth:
  accessSecret: test-secret
  accessExpire: 1800
refreshSecret: refresh-secret
refreshExpire: 172800
adminKey: test-admin
`
}

// writeTemp 把内容写入临时配置文件并返回路径。
func writeTemp(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "imconfig.yml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("写临时配置失败: %v", err)
	}
	return path
}

// TestLoadDefaults 校验默认值、inherit 与派生配置。
func TestLoadDefaults(t *testing.T) {
	c, err := Load(writeTemp(t, validYAML()))
	if err != nil {
		t.Fatalf("加载失败: %v", err)
	}
	if c.Redis.DB != 2 || c.Redis.Port != 6380 {
		t.Fatalf("redis 配置未生效: %+v", c.Redis)
	}
	if c.Im.PrivateShards != 16 || c.Im.GroupMemberBatchNum != 200 || c.Im.GroupMsgMax != 20000 {
		t.Fatalf("im 默认值不符: %+v", c.Im)
	}
	if c.Gateway.RouteTTL != 45 || c.Gateway.RouteRenew != 15 {
		t.Fatalf("gateway 默认值不符: %+v", c.Gateway)
	}
	if c.Gateway.WsPath != "/ws" || c.Gateway.WsPingInterval != 25 {
		t.Fatalf("gateway ws 默认值不符: %+v", c.Gateway)
	}
	if c.ShutdownTimeout() != 10*time.Second {
		t.Fatalf("关闭超时默认值不符: %v", c.ShutdownTimeout())
	}
	if c.APITimeout() != 3*time.Second {
		t.Fatalf("API 超时默认值不符: %v", c.APITimeout())
	}
	// RPC 段落缺失 etcd.hosts 时应按 inherit 规则继承根 etcd。
	if len(c.UserRpc.Etcd.Hosts) != 1 {
		t.Fatalf("etcd 未被继承到 userRpc: %+v", c.Redis)
	}
	// 未配置 endpoints 时客户端走 etcd。
	cli := c.RPCClient(c.ImRpc, time.Second)
	if len(cli.Endpoints) != 0 || len(cli.Etcd.Hosts) != 1 || cli.Timeout != 1000 {
		t.Fatalf("RPCClient 配置不符: %+v", cli)
	}
	// 配置了 endpoints 时走直连。
	rpcCfg := c.GatewayRpc
	rpcCfg.Endpoints = []string{"127.0.0.1:19300"}
	cli = c.RPCClient(rpcCfg, 2*time.Second)
	if len(cli.Endpoints) != 1 || cli.Timeout != 2000 {
		t.Fatalf("直连客户端配置不符: %+v", cli)
	}
	// RestConf 端口解析。
	restConf, err := c.RestConf(c.User.ListenOn, "user-api")
	if err != nil {
		t.Fatalf("构造 RestConf 失败: %v", err)
	}
	if restConf.Port != 18081 || restConf.Timeout != 3000 {
		t.Fatalf("RestConf 不符: %+v", restConf)
	}
}

// TestLoadMissingFile 校验缺少配置文件时的提示文案。
func TestLoadMissingFile(t *testing.T) {
	_, err := Load(filepath.Join(t.TempDir(), "not-exist.yml"))
	if err == nil || !strings.Contains(err.Error(), "缺少配置文件") {
		t.Fatalf("期望缺少配置文件提示，实际: %v", err)
	}
}

// TestValidateRouteTTL 校验路由续期必须小于 TTL。
func TestValidateRouteTTL(t *testing.T) {
	content := strings.Replace(validYAML(), "  wsListenOn: 127.0.0.1:18080", "  wsListenOn: 127.0.0.1:18080\n  routeRenew: 60", 1)
	_, err := Load(writeTemp(t, content))
	if err == nil || !strings.Contains(err.Error(), "routeRenew") {
		t.Fatalf("期望 routeRenew 校验失败，实际: %v", err)
	}
}

// TestValidatePostgresDSN 校验 PG 驱动必须配置 DSN。
func TestValidatePostgresDSN(t *testing.T) {
	content := strings.Replace(validYAML(), "driver: memory", "driver: postgres", 1)
	_, err := Load(writeTemp(t, content))
	if err == nil || !strings.Contains(err.Error(), "postgres.dsn") {
		t.Fatalf("期望 DSN 校验失败，实际: %v", err)
	}
}

// TestValidateAdminKey 校验 adminKey 必填。
func TestValidateAdminKey(t *testing.T) {
	content := strings.Replace(validYAML(), "adminKey: test-admin", "adminKey: \"\"", 1)
	_, err := Load(writeTemp(t, content))
	if err == nil || !strings.Contains(err.Error(), "adminKey") {
		t.Fatalf("期望 adminKey 校验失败，实际: %v", err)
	}
}

// TestShardQueueDriver 校验私聊队列驱动回退逻辑。
func TestShardQueueDriver(t *testing.T) {
	im := ImConf{GroupMsgDriver: "redis"}
	if im.ShardQueueDriver() != "redis" {
		t.Fatalf("应跟随 groupMsgDriver: %s", im.ShardQueueDriver())
	}
	im.QueueDriver = "memory"
	if im.ShardQueueDriver() != "memory" {
		t.Fatalf("应使用显式 queueDriver: %s", im.ShardQueueDriver())
	}
}

// TestSplitListenOn 校验监听地址解析。
func TestSplitListenOn(t *testing.T) {
	host, port, err := SplitListenOn("0.0.0.0:8080")
	if err != nil || host != "0.0.0.0" || port != 8080 {
		t.Fatalf("解析失败: %s %d %v", host, port, err)
	}
	if _, _, err := SplitListenOn("bad"); err == nil {
		t.Fatal("期望解析失败")
	}
	if _, _, err := SplitListenOn("127.0.0.1:abc"); err == nil {
		t.Fatal("期望端口解析失败")
	}
}

// TestOSSConfig 校验 oss 段落的默认值与校验规则。
func TestOSSConfig(t *testing.T) {
	ossYAML := validYAML() + `
oss:
  driver: minio
  endpoint: "http://127.0.0.1:7000"
  accessKey: ak
  secretKey: sk
`
	cfg, err := Load(writeTemp(t, ossYAML))
	if err != nil {
		t.Fatalf("加载带 oss 的配置失败: %v", err)
	}
	ossCfg := cfg.OSSConfig()
	if ossCfg.Driver != "minio" || ossCfg.Bucket != "gogoim" || ossCfg.Region != "us-east-1" {
		t.Fatalf("oss 默认值不符: %+v", ossCfg)
	}
	if ossCfg.PresignExpire != 3600 || ossCfg.MaxUploadBytes != 20971520 || ossCfg.KeyPrefix != "im" {
		t.Fatalf("oss 数值默认值不符: %+v", ossCfg)
	}
	// 未配置 oss 段落时也应得到可用的默认值（driver=minio）。
	plain, err := Load(writeTemp(t, validYAML()))
	if err != nil {
		t.Fatalf("加载无 oss 配置失败: %v", err)
	}
	if got := plain.OSSConfig().WithDefaults().Driver; got != "minio" {
		t.Fatalf("缺省 oss driver 应为 minio: %s", got)
	}
}

// TestOSSValidation 校验 oss.minio 必填项与驱动白名单。
func TestOSSValidation(t *testing.T) {
	missingEndpoint := validYAML() + `
oss:
  driver: minio
  accessKey: ak
  secretKey: sk
`
	if _, err := Load(writeTemp(t, missingEndpoint)); err == nil || !strings.Contains(err.Error(), "oss.endpoint") {
		t.Fatalf("缺少 endpoint 应校验失败: %v", err)
	}
	memoryOSS := validYAML() + `
oss:
  driver: memory
`
	if _, err := Load(writeTemp(t, memoryOSS)); err != nil {
		t.Fatalf("memory 驱动不需要连接配置: %v", err)
	}
}
