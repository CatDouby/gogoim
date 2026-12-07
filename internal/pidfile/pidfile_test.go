// Package pidfile 的单元测试：多实例追加、清理陈旧记录与等待退出。
package pidfile

import (
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// TestAppendListRemove 校验追加、读取与删除指定记录。
func TestAppendListRemove(t *testing.T) {
	path := filepath.Join(t.TempDir(), "run", "im.pid")
	if err := Append(path, Entry{PID: 101, Start: 1, RPC: "127.0.0.1:9301"}); err != nil {
		t.Fatalf("追加失败: %v", err)
	}
	if err := Append(path, Entry{PID: 102, Start: 2, RPC: "127.0.0.1:9301"}); err != nil {
		t.Fatalf("追加失败: %v", err)
	}
	entries, err := List(path)
	if err != nil || len(entries) != 2 || entries[1].PID != 102 {
		t.Fatalf("读取不符: %v %+v", err, entries)
	}
	if err := Remove(path, 101); err != nil {
		t.Fatalf("删除失败: %v", err)
	}
	entries, _ = List(path)
	if len(entries) != 1 || entries[0].PID != 102 {
		t.Fatalf("删除后不符: %+v", entries)
	}
}

// TestPruneAndParse 校验非法行忽略与陈旧记录清理。
func TestPruneAndParse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gateway.pid")
	if err := os.WriteFile(path, []byte("bad-line\n103,123,addr\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	entries, err := Prune(path, func(pid int) bool { return false })
	if err != nil || len(entries) != 0 {
		t.Fatalf("应清理全部不可用进程: %v %+v", err, entries)
	}
	raw, _ := os.ReadFile(path)
	if len(raw) != 0 {
		t.Fatalf("清理后文件应为空: %q", raw)
	}
	if _, err := ParseEntry("bad-line"); err == nil {
		t.Fatal("非法行应解析失败")
	}
}

// TestStopFilePath 校验哨兵文件路径推导。
func TestStopFilePath(t *testing.T) {
	if got := StopFilePath(filepath.Join("run", "im.pid")); got != filepath.Join("run", "im.stop") {
		t.Fatalf("哨兵路径不符: %s", got)
	}
}

// TestWaitGone 校验等待进程退出。
func TestWaitGone(t *testing.T) {
	// 已退出进程应立即返回。
	start := time.Now()
	if err := WaitGone(999999, time.Second, func(pid int) bool { return false }); err != nil {
		t.Fatalf("已退出进程应返回 nil: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("已退出进程应立即返回: %v", elapsed)
	}
	// 进程一直存活应返回超时错误。
	if err := WaitGone(1, 20*time.Millisecond, func(pid int) bool { return true }); err == nil {
		t.Fatal("进程一直存活应返回超时错误")
	}
	// 先存活后退出：使用原子标志避免数据竞争。
	var alive atomic.Bool
	alive.Store(true)
	go func() {
		time.Sleep(50 * time.Millisecond)
		alive.Store(false)
	}()
	if err := WaitGone(1, 2*time.Second, func(pid int) bool { return alive.Load() }); err != nil {
		t.Fatalf("进程退出后应返回 nil: %v", err)
	}
}
