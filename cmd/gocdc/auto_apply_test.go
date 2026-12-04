package main

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// fakeRevStore revisionReader 测试替身（读半边；CASWrite 不在本功能路径）。
type fakeRevStore struct {
	mu  sync.Mutex
	rev int64
	raw []byte
	err error
}

func (f *fakeRevStore) ReadRaw(_ context.Context) (int64, []byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return 0, nil, f.err
	}
	return f.rev, f.raw, nil
}

func (f *fakeRevStore) set(rev int64, raw []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rev, f.raw = rev, raw
}

// newTestApplier 短延时构造（Windows 慢机留裕量：断言上界放宽到 2s）。
func newTestApplier(store *fakeRevStore, cluster string, role func() string,
	validate func([]byte) error) (*configAutoApplier, <-chan string) {

	trig := make(chan string, 4)
	ap := newConfigAutoApplier(store, cluster, role, validate, func(reason string) {
		trig <- reason
	})
	ap.pollInterval = 5 * time.Millisecond
	ap.settleDelay = 10 * time.Millisecond
	ap.leaderDelay = 80 * time.Millisecond
	return ap, trig
}

// waitTrigger 等触发（超时 fail）；返回触发的延时测量起点由调用方控制。
func waitTrigger(t *testing.T, trig <-chan string, timeout time.Duration) string {
	t.Helper()
	select {
	case r := <-trig:
		return r
	case <-time.After(timeout):
		t.Fatalf("配置自动应用未触发（超时 %s）", timeout)
		return ""
	}
}

func waitNoTrigger(t *testing.T, trig <-chan string, window time.Duration) {
	t.Helper()
	select {
	case r := <-trig:
		t.Fatalf("不应触发重启，实际触发：%s", r)
	case <-time.After(window):
	}
}

func alwaysValid([]byte) error { return nil }

func TestAutoApply_TriggersOnValidChange(t *testing.T) {
	store := &fakeRevStore{rev: 1, raw: []byte("v1")}
	ap, trig := newTestApplier(store, "c1", func() string { return "follower" }, alwaysValid)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ap.run(ctx)

	time.Sleep(50 * time.Millisecond) // 基线读取完成
	store.set(2, []byte("v2"))
	got := waitTrigger(t, trig, 2*time.Second)
	if !bytes.Contains([]byte(got), []byte("revision=2")) {
		t.Fatalf("触发 reason 应带 revision=2，实际 %q", got)
	}
}

func TestAutoApply_LeaderDelaysAfterFollowerWindow(t *testing.T) {
	store := &fakeRevStore{rev: 1, raw: []byte("v1")}
	ap, trig := newTestApplier(store, "c1", func() string { return "leader" }, alwaysValid)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ap.run(ctx)

	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	store.set(2, []byte("v2"))
	waitTrigger(t, trig, 2*time.Second)
	if elapsed := time.Since(start); elapsed < 70*time.Millisecond {
		// leaderDelay=80ms：leader 必须等 follower 先行的窗口（留 10ms 裕量）
		t.Fatalf("leader 过早触发（%s < leaderDelay-裕量），滚动序失效", elapsed)
	}
}

func TestAutoApply_InvalidRawBlocksRestartUntilFixed(t *testing.T) {
	store := &fakeRevStore{rev: 1, raw: []byte("v1")}
	validate := func(raw []byte) error {
		if bytes.Contains(raw, []byte("BAD")) {
			return errors.New("校验失败：BAD 正文")
		}
		return nil
	}
	ap, trig := newTestApplier(store, "c1", func() string { return "follower" }, validate)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ap.run(ctx)

	time.Sleep(50 * time.Millisecond)
	store.set(2, []byte("BAD")) // 坏正文：不重启（防直写 etcd 打进重启循环）
	waitNoTrigger(t, trig, 300*time.Millisecond)

	store.set(3, []byte("GOOD")) // 修复（新 revision）：再次触发
	waitTrigger(t, trig, 2*time.Second)
}

func TestAutoApply_RollbackToBaselineNoRestart(t *testing.T) {
	store := &fakeRevStore{rev: 1, raw: []byte("v1")}
	ap, trig := newTestApplier(store, "c1", func() string { return "follower" }, alwaysValid)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ap.run(ctx)

	time.Sleep(50 * time.Millisecond)
	store.set(2, []byte("v2"))
	time.Sleep(2 * time.Millisecond) // 落在安定窗口内 → 复读时已回滚（窗口 10ms）
	store.set(1, []byte("v1"))
	waitNoTrigger(t, trig, 300*time.Millisecond)
}

func TestAutoApply_NoChangeNoTrigger(t *testing.T) {
	store := &fakeRevStore{rev: 1, raw: []byte("v1")}
	ap, trig := newTestApplier(store, "c1", func() string { return "follower" }, alwaysValid)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ap.run(ctx)

	time.Sleep(200 * time.Millisecond) // ≥ 若干轮询周期
	waitNoTrigger(t, trig, 100*time.Millisecond)
}

func TestAutoApply_SingleRoleUsesFollowerTiming(t *testing.T) {
	store := &fakeRevStore{rev: 1, raw: []byte("v1")}
	ap, trig := newTestApplier(store, "c1", func() string { return "single" }, alwaysValid)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ap.run(ctx)

	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	store.set(2, []byte("v2"))
	waitTrigger(t, trig, 2*time.Second)
	if elapsed := time.Since(start); elapsed >= 70*time.Millisecond {
		t.Fatalf("single 不应吃 leader 延时（实际 %s）", elapsed)
	}
}
