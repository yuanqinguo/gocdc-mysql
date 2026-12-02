package api

import (
	"testing"

	"gocdc/internal/config"
)

// BLOCKERS B2（2026-11-16 三轮-3，安全相关）回归：PUT rules 的带参脱敏降级护栏。
// 编辑器以字符串简写提交（只有 type）会把 salt_env/keep/value 静默丢掉——
// 同类型去参必须 422 拒绝且不落盘；换算法 / 整列删 mask / 带参完整 = 显式意图，放行。
const maskParamRawBody = `cluster: c1
ha:
  lease_ttl_seconds: 10
  leader_check_interval_ms: 2000
observability:
  metrics_addr: "127.0.0.1:9595"
pipeline:
  workers: 4
  worker_queue_size: 8192
  batch_size: 500
sources:
  - id: default
    source:
      addr: "s:3306"
      user: root
      password: ${PW}
      charset: utf8mb4
      flavor: mysql
      timezone: UTC
      exclude_schemas: [mysql, sys, information_schema, performance_schema]
    targets:
      mysql:
        enabled: true
        addr: "d:3306"
        user: root
        password: ${PW}
        charset: utf8mb4
        max_open_conns: 5
        tx_chunk_rows: 100
    rules:
      - schema: db1
        sinks: {mysql: true}
        tables:
          - {table: t1, order_by_column: id, do_stock: true,
             mask_columns: {phone: {type: hash_md5, salt_env: MY_SALT}}}
`

func maskGuardDeps(t *testing.T) (Deps, *fakeConfigStore, *fakePreflight) {
	t.Helper()
	deps, _ := testDeps()
	store := newFakeStore(maskParamRawBody)
	pre := &fakePreflight{}
	deps.ConfigStore = store
	deps.Preflight = pre.run
	deps.Shutdown = func() {}
	deps.ConfigKey = "/gocdc/c1/config"
	deps.Audit = &recordingAudit{}
	return deps, store, pre
}

func TestRouter_PutRules_MaskParamGuard(t *testing.T) {
	t.Setenv("PW", "x")
	const downgrades = `{"rules":[{"schema":"db1","sinks":{"mysql":true},
	  "tables":[{"table":"t1","order_by_column":"id","do_stock":true,
	             "mask_columns":{"phone":"hash_md5"}}]}]}`

	// 1) 同类型去参 → 422 拒绝，正文不落盘
	deps, store, _ := maskGuardDeps(t)
	w := putRulesReq(deps, "/api/v1/sources/default/rules?confirm=true&base=100", downgrades)
	if w.Code != 422 {
		t.Fatalf("同类型去参应 422，got %d: %s", w.Code, w.Body.String())
	}
	if !contains(w.Body.String(), "脱敏参数将被丢弃") {
		t.Fatalf("422 响应缺护栏文案: %s", w.Body.String())
	}
	if store.writes != 0 {
		t.Fatalf("拒绝后不得落盘，writes=%d", store.writes)
	}

	// 2) check_only 同样拦（编辑器预演阶段就该看见）
	deps2, _, _ := maskGuardDeps(t)
	w2 := putRulesReq(deps2, "/api/v1/sources/default/rules?check_only=true", downgrades)
	if w2.Code != 422 {
		t.Fatalf("check_only 同类型去参应 422，got %d", w2.Code)
	}

	// 3) 带参完整对象形态 → 200（原样保存，含 salt_env）
	const kept = `{"rules":[{"schema":"db1","sinks":{"mysql":true},
	  "tables":[{"table":"t1","order_by_column":"id","do_stock":true,
	             "mask_columns":{"phone":{"type":"hash_md5","salt_env":"MY_SALT"}}}]}]}`
	deps3, store3, _ := maskGuardDeps(t)
	if w3 := putRulesReq(deps3, "/api/v1/sources/default/rules?confirm=true&base=100", kept); w3.Code != 200 {
		t.Fatalf("带参完整保存应 200，got %d: %s", w3.Code, w3.Body.String())
	} else if store3.writes != 1 {
		t.Fatalf("应落盘一次，writes=%d", store3.writes)
	}

	// 4) 更换算法类型（hash_md5+盐 → phone 无参）= 显式意图 → 200
	const switchType = `{"rules":[{"schema":"db1","sinks":{"mysql":true},
	  "tables":[{"table":"t1","order_by_column":"id","do_stock":true,
	             "mask_columns":{"phone":"phone"}}]}]}`
	deps4, _, _ := maskGuardDeps(t)
	if w4 := putRulesReq(deps4, "/api/v1/sources/default/rules?confirm=true&base=100", switchType); w4.Code != 200 {
		t.Fatalf("换算法应放行 200，got %d: %s", w4.Code, w4.Body.String())
	}
}

// LostMaskParams 纯函数矩阵：无旧参 / 带参→带参 / 带参→同型去参（拦）/ 换型（放）/
// 整列删 mask（放）。
func TestLostMaskParams_Matrix(t *testing.T) {
	mk := func(mask map[string]config.MaskSpec) []config.Rule {
		return []config.Rule{{Schema: "db1", Tables: []config.TableRule{
			{Table: "t1", MaskColumns: mask}}}}
	}
	salted := map[string]config.MaskSpec{"phone": {Type: "hash_md5", SaltEnv: "S"}}
	plain := map[string]config.MaskSpec{"phone": {Type: "hash_md5"}}
	switched := map[string]config.MaskSpec{"phone": {Type: "phone"}}
	none := map[string]config.MaskSpec{}

	if lost := config.LostMaskParams(mk(salted), mk(plain)); len(lost) != 1 {
		t.Fatalf("带参→同型无参应拦 1 条，got %v", lost)
	}
	if lost := config.LostMaskParams(mk(salted), mk(salted)); len(lost) != 0 {
		t.Fatalf("带参→带参不应拦: %v", lost)
	}
	if lost := config.LostMaskParams(mk(salted), mk(switched)); len(lost) != 0 {
		t.Fatalf("换算法不应拦: %v", lost)
	}
	if lost := config.LostMaskParams(mk(salted), mk(none)); len(lost) != 0 {
		t.Fatalf("整列删 mask 不应拦: %v", lost)
	}
	if lost := config.LostMaskParams(mk(plain), mk(plain)); len(lost) != 0 {
		t.Fatalf("旧无参不应拦: %v", lost)
	}
}
