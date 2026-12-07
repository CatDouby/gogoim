// Package runner 的单元测试：启动顺序、逆序关闭、哨兵文件触发与关闭超时。
package runner

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"gogoim/internal/pidfile"
)

// fakeComponent 是可观测的假组件。
type fakeComponent struct {
	name      string
	started   chan struct{}
	release   chan struct{}
	stopBlock bool
	mu        *sync.Mutex
	order     *[]string
}

// Name 返回组件名。
func (c *fakeComponent) Name() string { return c.name }

// Start 标记启动并阻塞到 release。
func (c *fakeComponent) Start() error {
	close(c.started)
	<-c.release
	return nil
}

// Stop 记录关闭顺序并释放 Start。
func (c *fakeComponent) Stop() error {
	c.mu.Lock()
	*c.order = append(*c.order, c.name)
	c.mu.Unlock()
	if !c.stopBlock {
		select {
		case <-c.release:
		default:
			close(c.release)
		}
	}
	return nil
}

// newFake 创建假组件。
func newFake(name string, mu *sync.Mutex, order *[]string) *fakeComponent {
	return &fakeComponent{name: name, started: make(chan struct{}), release: make(chan struct{}), mu: mu, order: order}
}

// TestRunnerGracefulStopBySentinel 校验哨兵文件触发优雅关闭且逆序停止。
func TestRunnerGracefulStopBySentinel(t *testing.T) {
	dir := t.TempDir()
	var (
		mu    sync.Mutex
		order []string
	)
	c1 := newFake("c1", &mu, &order)
	c2 := newFake("c2", &mu, &order)
	params := Params{Service: "test", RunDir: dir, ShutdownTimeout: 3 * time.Second, PollInterval: 20 * time.Millisecond}

	done := make(chan error, 1)
	go func() {
		done <- Run(context.Background(), []Component{c1, c2}, params)
	}()
	<-c1.started
	<-c2.started
	// PID 文件应已写入。
	entries, err := pidfile.List(filepath.Join(dir, "test.pid"))
	if err != nil || len(entries) != 1 || entries[0].PID != os.Getpid() {
		t.Fatalf("PID 文件不符: %v %+v", err, entries)
	}
	stopFile := pidfile.StopFilePath(filepath.Join(dir, "test.pid"))
	if err := os.WriteFile(stopFile, []byte("stop"), 0o644); err != nil {
		t.Fatalf("写哨兵失败: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("优雅关闭不应报错: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("等待 runner 退出超时")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(order) != 2 || order[0] != "c2" || order[1] != "c1" {
		t.Fatalf("应按逆序停止: %v", order)
	}
	if _, err := os.Stat(filepath.Join(dir, "test.pid")); !os.IsNotExist(err) {
		t.Fatalf("退出后 PID 文件应删除: %v", err)
	}
}

// TestRunnerStopTimeout 校验组件 Stop 超时返回错误。
func TestRunnerStopTimeout(t *testing.T) {
	dir := t.TempDir()
	blocked := &hangingComponent{started: make(chan struct{}), release: make(chan struct{})}
	params := Params{Service: "slow", RunDir: dir, ShutdownTimeout: 100 * time.Millisecond, PollInterval: 20 * time.Millisecond}
	done := make(chan error, 1)
	go func() { done <- Run(context.Background(), []Component{blocked}, params) }()
	<-blocked.started
	_ = os.WriteFile(pidfile.StopFilePath(filepath.Join(dir, "slow.pid")), []byte("stop"), 0o644)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Stop 超时应返回错误")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("等待 runner 退出超时")
	}
}

// hangingComponent 的 Stop 永不返回，用于测试关闭超时。
type hangingComponent struct {
	started chan struct{}
	release chan struct{}
}

// Name 返回组件名。
func (h *hangingComponent) Name() string { return "hanging" }

// Start 标记启动并阻塞。
func (h *hangingComponent) Start() error {
	close(h.started)
	<-h.release
	return nil
}

// Stop 永不返回。
func (h *hangingComponent) Stop() error {
	select {}
}
