package pipeline

import (
	"context"
	"testing"
	"time"

	"gocdc/internal/config"
	"gocdc/internal/model"
	"gocdc/internal/schema"
)

// 2026-12-01 F-3 修复回归（skip 后 1054 熔断）：结构缓存刷新时机纪律——
// 到达时不得无条件 Refresh；pause 挂起 skip=目标保旧结构，meta 必须保持旧列集，
// 否则后续行按新列集 upsert 目标缺列 = Error 1054 管线熔断（v2 E3 未抓到：
// skip 后无 DML 探针）。计数加载器直接观测 Refresh 次数与时机。

// countingLoader 记录 Load 调用次数（Refresh 的底层探针）。
type countingLoader struct{ calls int }

func (l *countingLoader) Load(_ context.Context, schemaName, table string) (*model.TableMeta, error) {
	l.calls++
	return &model.TableMeta{Schema: schemaName, Table: table}, nil
}

func skipTestWorker(t *testing.T, policy string, gate DDLGate, loader *countingLoader) *Worker {
	t.Helper()
	doTrue := true
	rules, err := CompileRules([]config.Rule{{
		Schema: "db1", TargetDatabase: "dstdb", DDLPolicy: policy,
		Sinks:  &config.RuleSinks{MySQL: config.RuleSink{Enabled: true}},
		Tables: []config.TableRule{{Table: "t1", OrderByColumn: "id", DoStock: &doTrue}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	hooks := &DDLHooks{Gate: gate}
	return NewWorker(nil, 0, "", rules, schema.NewManager(loader), nil, nil,
		NewWatermark(model.Position{}), nil, hooks, nil, nil, 0, 0, nil)
}

func runSkipDDL(t *testing.T, w *Worker, gate *fakeDDLGate) {
	t.Helper()
	u := &EventUnit{Seq: 9, Kind: UnitDDL, Schema: "db1", Table: "t1",
		Query: "ALTER TABLE db1.t1 ADD COLUMN c2 int", Pos: model.Position{Name: "f", Pos: 200}}
	errCh := make(chan error, 1)
	go func() { errCh <- w.handleDDL(context.Background(), u) }()
	select {
	case <-gate.recorded:
	case <-time.After(2 * time.Second):
		t.Fatal("应挂起等待决策")
	}
	gate.decided <- DecisionSkip
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("skip 应放行: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("决策后未返回")
	}
}

// pause 策略：挂起→skip 全程不得刷新结构缓存（F-3 主修复点）。
func TestHandleDDL_SkipDoesNotRefreshSchemaCache(t *testing.T) {
	loader := &countingLoader{}
	gate := newFakeDDLGate()
	w := skipTestWorker(t, "pause", gate, loader)
	runSkipDDL(t, w, gate)
	if loader.calls != 0 {
		t.Fatalf("skip 路径不得刷新结构缓存（F-3：meta 领先目标列集=1054 熔断根源），Load 次数=%d", loader.calls)
	}
}

// ignore 策略：出口必须刷新（行事件按源新列集继续投递）。
func TestHandleDDL_IgnoreRefreshesSchemaCache(t *testing.T) {
	loader := &countingLoader{}
	gate := newFakeDDLGate()
	w := skipTestWorker(t, "ignore", gate, loader)
	u := &EventUnit{Seq: 9, Kind: UnitDDL, Schema: "db1", Table: "t1",
		Query: "ALTER TABLE db1.t1 ADD COLUMN c2 int", Pos: model.Position{Name: "f", Pos: 200}}
	if err := w.handleDDL(context.Background(), u); err != nil {
		t.Fatalf("ignore 应直接放行: %v", err)
	}
	if loader.calls != 1 {
		t.Fatalf("ignore 出口应刷新结构缓存恰好一次，Load 次数=%d", loader.calls)
	}
}
