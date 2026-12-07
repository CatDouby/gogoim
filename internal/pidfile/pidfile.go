// Package pidfile 维护 run/<service>.pid 文件。
//
// 需求要求 service start 前台运行并写 run/<service>.pid，service stop 读取 PID 后停止
// 该服务的所有本地实例。因此文件按行保存多个实例：每行 "pid,startUnix,rpcAddr"。
//
// 并发控制：文件以追加方式写入单行（一次 Write），避免多实例互相覆盖；清理陈旧记录
// 时采用"读-过滤-写临时文件-重命名"的方式，允许极端并发下的少量竞态（下一次启动会再次清理）。
package pidfile

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Entry 是 pid 文件中的一行。
type Entry struct {
	PID   int    // 进程号
	Start int64  // 启动时间（unix 秒）
	RPC   string // 该实例 rpc 监听地址（便于排查）
}

// String 序列化为一行。
func (e Entry) String() string {
	return fmt.Sprintf("%d,%d,%s", e.PID, e.Start, e.RPC)
}

// ParseEntry 解析一行；格式不符返回错误。
func ParseEntry(line string) (Entry, error) {
	parts := strings.SplitN(strings.TrimSpace(line), ",", 3)
	if len(parts) < 2 {
		return Entry{}, fmt.Errorf("非法 pid 行: %q", line)
	}
	pid, err := strconv.Atoi(parts[0])
	if err != nil || pid <= 0 {
		return Entry{}, fmt.Errorf("非法 pid: %q", parts[0])
	}
	start, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		start = 0
	}
	var rpc string
	if len(parts) == 3 {
		rpc = parts[2]
	}
	return Entry{PID: pid, Start: start, RPC: rpc}, nil
}

// Append 追加一个实例记录。
func Append(path string, e Entry) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteString(e.String() + "\n")
	return err
}

// List 读取全部记录（忽略格式非法的行）。
func List(path string) ([]Entry, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	var out []Entry
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		e, err := ParseEntry(line)
		if err != nil {
			continue
		}
		out = append(out, e)
	}
	return out, sc.Err()
}

// Remove 删除指定 PID 的记录；文件不存在或没有该记录时忽略。
func Remove(path string, pid int) error {
	entries, err := List(path)
	if err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}
	kept := make([]Entry, 0, len(entries))
	for _, e := range entries {
		if e.PID != pid {
			kept = append(kept, e)
		}
	}
	if len(kept) == len(entries) {
		return nil
	}
	if len(kept) == 0 {
		// 没有存活实例时直接删除文件，避免留下空的 pid 文件。
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	}
	return rewrite(path, kept)
}

// Prune 删除已经不存在的进程记录，返回仍然存活的记录。
//
// alive 由调用方注入，便于测试替换。
func Prune(path string, alive func(pid int) bool) ([]Entry, error) {
	entries, err := List(path)
	if err != nil {
		return nil, err
	}
	kept := make([]Entry, 0, len(entries))
	changed := false
	for _, e := range entries {
		if !alive(e.PID) {
			changed = true
			continue
		}
		kept = append(kept, e)
	}
	if changed {
		if err := rewrite(path, kept); err != nil {
			return nil, err
		}
	}
	return kept, nil
}

// rewrite 原子地重写 pid 文件。
func rewrite(path string, entries []Entry) error {
	tmp := path + ".tmp"
	var b strings.Builder
	for _, e := range entries {
		b.WriteString(e.String())
		b.WriteByte('\n')
	}
	if err := os.WriteFile(tmp, []byte(b.String()), 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// StopFilePath 返回与服务对应的停止哨兵文件路径（Windows 上用于模拟 SIGTERM）。
func StopFilePath(pidPath string) string {
	return strings.TrimSuffix(pidPath, ".pid") + ".stop"
}

// WaitGone 轮询等待进程退出，超时返回错误。
func WaitGone(pid int, timeout time.Duration, alive func(pid int) bool) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if !alive(pid) {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	if alive(pid) {
		return fmt.Errorf("等待进程 %d 退出超时", pid)
	}
	return nil
}
