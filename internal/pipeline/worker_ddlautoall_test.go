package pipeline

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"gocdc/internal/model"
)

// auto_all 全自动档 worker 层回归（2026-12-04 用户决策「auto 语义显式化：新增
// auto_all 全自动，不再部分转审批」）：
//   1. 白名单外差异（删列/改名/类型变更）不转审批，全量对账执行；
//   2. TRUNCATE 自动镜像（执行器装配时），不挂起不审批；
//   3. TRUNCATE 执行器未装配 → 降级 pause（绝不静默放行——2026-11-10 教训）。

// TestHandleDDL_AutoAllAppliesAllStatements：混合差异（白名单内 1 + 白名单外 2）
// → 不挂起，全量对账执行并收敛。
func TestHandleDDL_AutoAllAppliesAllStatements(t *testing.T) {
	gate := newFakeDDLGate()
	diffCalls := 0
	diff := func(_ context.Context, _, _ string) (*TargetDiff, error) {
		diffCalls++
		if diffCalls == 1 {
			return &TargetDiff{
				AutoStmts:   []string{"ALTER TABLE dstdb.t1 ADD COLUMN c2 int"},
				AllStmts:    []string{"ALTER TABLE dstdb.t1 ADD COLUMN c2 int", "ALTER TABLE dstdb.t1 DROP COLUMN legacy", "ALTER TABLE dstdb.t1 CHANGE COLUMN old new varchar(64)"},
				Whitelisted: false,
				Summary:     "对账语句 3 条（白名单内 1）",
			}, nil
		}
		// 复验：已一致
		return &TargetDiff{Whitelisted: true, Summary: "已一致（无差异）"}, nil
	}
	apply := &applyRecorder{}
	w := approveTestWorker(t, "auto_all", gate, diff, apply)

	u := &EventUnit{Seq: 21, Kind: UnitDDL, Schema: "db1", Table: "t1",
		Query: "ALTER TABLE db1.t1 DROP COLUMN legacy", Pos: model.Position{Name: "f", Pos: 700}}
	done := make(chan error, 1)
	go func() { done <- w.handleDDL(context.Background(), u) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("auto_all 非白名单差异应全量执行而非挂起: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("auto_all 不应挂起等待审批（超时）")
	}
	got := apply.joined()
	for _, want := range []string{"ADD COLUMN c2", "DROP COLUMN legacy", "CHANGE COLUMN old new"} {
		if !strings.Contains(got, want) {
			t.Errorf("auto_all 须执行全部对账语句，缺: %s；实际:\n%s", want, got)
		}
	}
	select {
	case rec := <-gate.recorded:
		if rec.Status != DecisionSynced || !strings.Contains(rec.Note, "全量对账") {
			t.Fatalf("auto_all 审计记录: %+v", rec)
		}
	default:
		t.Fatal("auto_all 未写审计记录")
	}
}

// TestHandleDDL_AutoAllTruncateMirror：TRUNCATE 在 auto_all 下自动镜像（复用
// approve 同一 TruncateTarget 钩子），不触 diff/apply、不挂起、审计 synced。
func TestHandleDDL_AutoAllTruncateMirror(t *testing.T) {
	gate := newFakeDDLGate()
	var mu sync.Mutex
	called := 0
	hooks := &DDLHooks{Gate: gate,
		TruncateTarget: func(_ context.Context, schema, table string) error {
			mu.Lock()
			called++
			mu.Unlock()
			if schema != "db1" || table != "t1" {
				t.Errorf("镜像目标参数应为 db1.t1，实际 %s.%s", schema, table)
			}
			return nil
		}}
	hooks.ApplyTarget = func(_ context.Context, _ []string) error {
		t.Error("TRUNCATE 不应走 diff/apply 收敛循环")
		return nil
	}
	hooks.DiffTarget = func(_ context.Context, _, _ string) (*TargetDiff, error) {
		t.Error("TRUNCATE 不应触 DiffTarget（结构 diff 对数据无感知）")
		return nil, nil
	}
	w := approveTestWorker(t, "auto_all", gate, nil, nil)
	w.ddlHooks = hooks

	u := &EventUnit{Seq: 22, Kind: UnitDDL, Schema: "db1", Table: "t1",
		Query: "TRUNCATE TABLE db1.t1", Pos: model.Position{Name: "f", Pos: 710}}
	done := make(chan error, 1)
	go func() { done <- w.handleDDL(context.Background(), u) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("auto_all TRUNCATE 应自动镜像: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("auto_all TRUNCATE 不应挂起等待审批（超时）")
	}
	mu.Lock()
	defer mu.Unlock()
	if called != 1 {
		t.Fatalf("目标端 TRUNCATE 应恰执行一次: %d", called)
	}
	select {
	case rec := <-gate.recorded:
		if rec.Status != DecisionSynced || !strings.Contains(rec.Note, "auto_all") {
			t.Fatalf("auto_all TRUNCATE 审计记录: %+v", rec)
		}
	default:
		t.Fatal("auto_all TRUNCATE 未写审计记录")
	}
}

// TestHandleDDL_AutoAllTruncateNoExecutorDegradesPause：执行器未装配
// （ddl_sync=false / 纯 MQ 下游）→ 降级 pause 挂起（绝不静默放行）。
func TestHandleDDL_AutoAllTruncateNoExecutorDegradesPause(t *testing.T) {
	gate := newFakeDDLGate()
	hooks := &DDLHooks{Gate: gate} // 无 TruncateTarget
	w := approveTestWorker(t, "auto_all", gate, nil, nil)
	w.ddlHooks = hooks

	u := &EventUnit{Seq: 23, Kind: UnitDDL, Schema: "db1", Table: "t1",
		Query: "TRUNCATE TABLE db1.t1", Pos: model.Position{Name: "f", Pos: 720}}
	done := make(chan error, 1)
	go func() { done <- w.handleDDL(context.Background(), u) }()
	select {
	case rec := <-gate.recorded:
		// pending 状态由真 EtcdDDLGate.Record 默认填充；fake 原样透传，故以
		// 降级 reason（pauseOnDDL 的 note）判定走了降级挂起路径
		if !strings.Contains(rec.Note, "auto_all 降级") {
			t.Fatalf("执行器缺失应降级挂起（带降级 note）: %+v", rec)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("执行器缺失应降级挂起（超时）")
	}
	gate.decided <- DecisionSkip
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("skip 后应放行: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("未返回")
	}
}
