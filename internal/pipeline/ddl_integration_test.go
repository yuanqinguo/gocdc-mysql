//go:build integration

// 集成测试：需要 Docker。运行：
//
//	go test ./internal/pipeline/ -tags=integration -count=1
//
// 场景（08）：加列/扩容自动收敛（auto 白名单）；DROP → pause 挂起 →
// 人工决策 skip 后 resume，全程无静默跳行。

package pipeline

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"go.uber.org/zap"
	"gocdc/internal/config"
	"gocdc/internal/etcdx"
	"gocdc/internal/model"
	mysqlsink "gocdc/internal/sink/mysql"
	"gocdc/internal/transform"
)

func TestIntegrationDDLPolicies(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	// ── 容器：MySQL + etcd（审批 gate）──
	ctr, err := startDDLMysql(t, ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })
	host, _ := ctr.Host(ctx)
	port, _ := ctr.MappedPort(ctx, "3306")
	addr := host + ":" + port.Port()

	_, eend, ecleanup, err := startDDLEtcd(t, ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ecleanup)

	// DDL 连接必须带默认库 srcdb：QueryEvent.Schema = 会话当前库，
	// 无默认库时 Schema 为空会被分发器按「无规则」过滤（08 barrier 的路由前提）
	admin, err := sql.Open("mysql", "root:test@tcp("+addr+")/srcdb?multiStatements=true")
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	waitReady(t, ctx, admin)
	if _, err := admin.ExecContext(ctx, `
CREATE DATABASE IF NOT EXISTS dstdb;
CREATE TABLE IF NOT EXISTS srcdb.t_ddl (
  id bigint NOT NULL PRIMARY KEY,
  name varchar(32) NOT NULL
);
CREATE TABLE IF NOT EXISTS dstdb.t_ddl LIKE srcdb.t_ddl;`); err != nil {
		t.Fatal(err)
	}

	// 起始位点（建表之后）
	var file string
	var pos uint32
	if file, pos, err = queryMasterStatus(ctx, admin); err != nil {
		t.Fatal(err)
	}

	srcDB, err := sql.Open("mysql", "root:test@tcp("+addr+")/")
	if err != nil {
		t.Fatal(err)
	}
	defer srcDB.Close()

	doTrue := true
	rules, err := CompileRules([]config.Rule{{
		Schema: "srcdb", TargetDatabase: "dstdb", DDLPolicy: "auto",
		Sinks:  &config.RuleSinks{MySQL: config.RuleSink{Enabled: true}},
		Tables: []config.TableRule{{Table: "t_ddl", OrderByColumn: "id", DoStock: &doTrue}},
	}})
	if err != nil {
		t.Fatal(err)
	}

	cli, err := etcdx.New(etcdx.Options{Endpoints: eend})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	store := &e2eStore{}
	gate := NewDDLGate(etcdx.NewKV(cli), "/gocdc/ddl/events/ddl")

	schemaMgr := newDDLSchemaMgr(srcDB)
	tr := transform.New(transform.Options{Timezone: time.UTC})
	msink, err := mysqlsink.New(mysqlsink.Options{Addr: addr, User: "root", Password: "test", MaxOpenConns: 4,
		TargetDB: func(db, table string) string { return "dstdb" }})
	if err != nil {
		t.Fatal(err)
	}
	defer msink.Close(ctx)

	ddlHooks := &DDLHooks{
		Gate: gate,
		DiffTarget: func(ctx context.Context, schema, table string) (*TargetDiff, error) {
			res, err := mysqlsink.DiffTargetTable(ctx, srcDB, msink.DB(), schema, "dstdb", table)
			if err != nil {
				return nil, err
			}
			return &TargetDiff{AutoStmts: res.WhitelistedStmts(), AllStmts: res.AllStmts(),
				Whitelisted: res.Whitelisted, Summary: res.Summary}, nil
		},
		ApplyTarget: func(ctx context.Context, stmts []string) error {
			return mysqlsink.ApplyTargetDDL(ctx, msink.DB(), stmts, 30*time.Second)
		},
	}

	ddlLog, _ := zap.NewDevelopment()
	ddlSrc := newDDLSource(addr)
	_ = ddlSrc.DebugQueryHook // 诊断钩子可用（默认关）
	pl := New(Options{
		Source:    ddlSrc,
		SchemaMgr: schemaMgr, Transformer: tr, Sink: msink, Store: store, Rules: rules,
		DDLHooks: ddlHooks,
		Workers:  2, BatchSize: 5, FlushInterval: 50 * time.Millisecond, SaveInterval: 200 * time.Millisecond,
		NodeID: "ddl-test", DrainTimeout: 10 * time.Second,
		ExcludeSchemas: []string{"mysql", "sys", "information_schema", "performance_schema"},
		Log:            ddlLog,
	})
	runCtx, stop := context.WithCancel(context.Background())
	defer stop()
	runErr := make(chan error, 1)
	go func() { runErr <- pl.Run(runCtx, model.Position{Name: file, Pos: pos}, nil) }()

	// ① 基线写入
	if _, err := srcDB.ExecContext(ctx, "INSERT INTO srcdb.t_ddl (id,name) VALUES (1,'a'),(2,'b')"); err != nil {
		t.Fatal(err)
	}
	waitCount(t, ctx, srcDB, "SELECT COUNT(*) FROM dstdb.t_ddl", 2, 30*time.Second)

	// ② auto 白名单：ADD COLUMN → 目标自动加列 + 后续行携带新列
	if _, err := admin.ExecContext(ctx, "ALTER TABLE srcdb.t_ddl ADD COLUMN remark varchar(64) NULL"); err != nil {
		t.Fatal(err)
	}
	waitColumn(t, ctx, srcDB, "dstdb", "t_ddl", "remark", 60*time.Second)
	if _, err := srcDB.ExecContext(ctx, "INSERT INTO srcdb.t_ddl (id,name,remark) VALUES (3,'c','r3')"); err != nil {
		t.Fatal(err)
	}
	waitCount(t, ctx, srcDB, "SELECT COUNT(*) FROM dstdb.t_ddl WHERE remark='r3'", 1, 30*time.Second)

	// ③ auto 白名单：varchar 扩容 32→128
	if _, err := admin.ExecContext(ctx, "ALTER TABLE srcdb.t_ddl MODIFY name varchar(128) NOT NULL"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		var tgtLen int
		_ = srcDB.QueryRowContext(ctx, `SELECT CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS
			 WHERE TABLE_SCHEMA='dstdb' AND TABLE_NAME='t_ddl' AND COLUMN_NAME='name'`).Scan(&tgtLen)
		if tgtLen == 128 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("varchar 扩容未收敛: %d", tgtLen)
		}
		time.Sleep(300 * time.Millisecond)
	}

	// ④ 白名单外（DROP COLUMN）→ pause 挂起 → skip 决策 → resume
	if _, err := admin.ExecContext(ctx, "ALTER TABLE srcdb.t_ddl DROP COLUMN remark"); err != nil {
		t.Fatal(err)
	}
	gateKey := waitPendingDDL(t, ctx, gate, "srcdb", "t_ddl", 30*time.Second)
	// 挂起期间写入（rescan 重放覆盖窗口）
	if _, err := srcDB.ExecContext(ctx, "INSERT INTO srcdb.t_ddl (id,name) VALUES (4,'d')"); err != nil {
		t.Fatal(err)
	}
	// 人工决策 skip（08 §5-C）→ worker 按新 schema 继续
	if err := gate.Settle(ctx, gateKey, DecisionSkip, "test: 接受删列"); err != nil {
		t.Fatal(err)
	}
	waitCount(t, ctx, srcDB, "SELECT COUNT(*) FROM dstdb.t_ddl WHERE id=4", 1, 30*time.Second)

	// 全程无丢行：源 4 行 → 目标 4 行
	waitCount(t, ctx, srcDB, "SELECT COUNT(*) FROM dstdb.t_ddl", 4, 30*time.Second)

	stop()
	select {
	case <-runErr:
	case <-time.After(20 * time.Second):
		t.Fatal("管线未退出")
	}
}

// TestIntegrationDDLMultiChangeApprove 用户事故场景回归（2026-11-09 approve 必炸
// 陷阱修复）：同一表连续多条 DDL（加列/改名/改类型/加列/删列）→ 累计差异合并进
// 首个挂起事件 → approve = 系统自动执行全部对账语句（旧版此处复验必失败 fatal，
// 位点冻在 DDL 前、重启重放命中已决 approve 再 fatal = 死循环）→ 目标结构对齐 +
// 行数据继续同步，后续 DDL 事件复验即自动通过。
func TestIntegrationDDLMultiChangeApprove(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	ctr, err := startDDLMysql(t, ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })
	host, _ := ctr.Host(ctx)
	port, _ := ctr.MappedPort(ctx, "3306")
	addr := host + ":" + port.Port()

	_, eend, ecleanup, err := startDDLEtcd(t, ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ecleanup)

	admin, err := sql.Open("mysql", "root:test@tcp("+addr+")/srcdb?multiStatements=true")
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	waitReady(t, ctx, admin)
	if _, err := admin.ExecContext(ctx, `
CREATE DATABASE IF NOT EXISTS dstdb;
CREATE TABLE IF NOT EXISTS srcdb.t_ddl2 (
  id bigint NOT NULL PRIMARY KEY,
  name varchar(32) NOT NULL,
  amount int NOT NULL
);
CREATE TABLE IF NOT EXISTS dstdb.t_ddl2 LIKE srcdb.t_ddl2;`); err != nil {
		t.Fatal(err)
	}
	var file string
	var pos uint32
	if file, pos, err = queryMasterStatus(ctx, admin); err != nil {
		t.Fatal(err)
	}

	srcDB, err := sql.Open("mysql", "root:test@tcp("+addr+")/")
	if err != nil {
		t.Fatal(err)
	}
	defer srcDB.Close()

	doTrue := true
	rules, err := CompileRules([]config.Rule{{
		Schema: "srcdb", TargetDatabase: "dstdb", DDLPolicy: "auto",
		Sinks:  &config.RuleSinks{MySQL: config.RuleSink{Enabled: true}},
		Tables: []config.TableRule{{Table: "t_ddl2", OrderByColumn: "id", DoStock: &doTrue}},
	}})
	if err != nil {
		t.Fatal(err)
	}

	cli, err := etcdx.New(etcdx.Options{Endpoints: eend})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	gate := NewDDLGate(etcdx.NewKV(cli), "/gocdc/ddl2/events/ddl")

	schemaMgr := newDDLSchemaMgr(srcDB)
	tr := transform.New(transform.Options{Timezone: time.UTC})
	msink, err := mysqlsink.New(mysqlsink.Options{Addr: addr, User: "root", Password: "test", MaxOpenConns: 4,
		TargetDB: func(db, table string) string { return "dstdb" }})
	if err != nil {
		t.Fatal(err)
	}
	defer msink.Close(ctx)

	ddlHooks := &DDLHooks{
		Gate: gate,
		DiffTarget: func(ctx context.Context, schema, table string) (*TargetDiff, error) {
			res, err := mysqlsink.DiffTargetTable(ctx, srcDB, msink.DB(), schema, "dstdb", table)
			if err != nil {
				return nil, err
			}
			return &TargetDiff{AutoStmts: res.WhitelistedStmts(), AllStmts: res.AllStmts(),
				Whitelisted: res.Whitelisted, Summary: res.Summary}, nil
		},
		ApplyTarget: func(ctx context.Context, stmts []string) error {
			return mysqlsink.ApplyTargetDDL(ctx, msink.DB(), stmts, 30*time.Second)
		},
	}

	pl := New(Options{
		Source:    newDDLSource(addr),
		SchemaMgr: schemaMgr, Transformer: tr, Sink: msink, Store: &e2eStore{}, Rules: rules,
		DDLHooks: ddlHooks,
		Workers:  2, BatchSize: 5, FlushInterval: 50 * time.Millisecond, SaveInterval: 200 * time.Millisecond,
		NodeID: "ddl2-test", DrainTimeout: 10 * time.Second,
		ExcludeSchemas: []string{"mysql", "sys", "information_schema", "performance_schema"},
		Log:            zap.NewExample(), // 诊断：间隙行去向排查
	})
	runCtx, stop := context.WithCancel(context.Background())
	defer stop()
	runErr := make(chan error, 1)
	go func() { runErr <- pl.Run(runCtx, model.Position{Name: file, Pos: pos}, nil) }()

	// ① 基线行
	if _, err := srcDB.ExecContext(ctx, "INSERT INTO srcdb.t_ddl2 (id,name,amount) VALUES (1,'a',1),(2,'b',2)"); err != nil {
		t.Fatal(err)
	}
	waitCount(t, ctx, srcDB, "SELECT COUNT(*) FROM dstdb.t_ddl2", 2, 30*time.Second)

	// ② 5 连 DDL（用户场景：加列/改名/改类型/加列/删列）快速连发，DDL 之间夹行
	// （间隙行回归：2026-11-09 E2E 实证——审批等待期间源库 DDL 演进到终态，若
	// 对账推进目标库后不同步刷新行结构缓存，间隙行按中间态列名 upsert → 1054
	// 熔断；追加式列变更下，meta 刷新到终态后间隙行按位置对齐正确）
	type step struct {
		ddl  string
		rows []string
	}
	steps := []step{
		{"ALTER TABLE srcdb.t_ddl2 ADD COLUMN remark varchar(64) NULL", []string{
			"INSERT INTO srcdb.t_ddl2 (id,name,amount,remark) VALUES (3,'c',3,'r3')"}},
		{"ALTER TABLE srcdb.t_ddl2 RENAME COLUMN name TO buyer_name", []string{
			"INSERT INTO srcdb.t_ddl2 (id,buyer_name,amount,remark) VALUES (4,'d',4,'r4')"}},
		{"ALTER TABLE srcdb.t_ddl2 MODIFY amount decimal(12,2) NOT NULL", []string{
			"INSERT INTO srcdb.t_ddl2 (id,buyer_name,amount,remark) VALUES (5,'e',5.5,'r5')"}},
		{"ALTER TABLE srcdb.t_ddl2 ADD COLUMN legacy varchar(8) NULL", nil},
		{"ALTER TABLE srcdb.t_ddl2 DROP COLUMN legacy", []string{
			"INSERT INTO srcdb.t_ddl2 (id,buyer_name,amount,remark) VALUES (6,'f',6,'r6')"}},
	}
	for _, st := range steps {
		if _, err := admin.ExecContext(ctx, st.ddl); err != nil {
			t.Fatalf("源端 DDL 失败 [%s]: %v", st.ddl, err)
		}
		for _, ins := range st.rows {
			if _, err := srcDB.ExecContext(ctx, ins); err != nil {
				t.Fatalf("间隙行写入失败 [%s]: %v", ins, err)
			}
		}
	}

	// ④ 审批闭环：挂起（首条 DDL 携累计差异；若管线处理快于 DDL 落库节奏可能出现
	// 多条挂起——逐条 approve 直至清空，模拟运维操作）
	for i := 0; i < 6; i++ {
		id := waitPendingDDLShort(t, ctx, gate, "srcdb", "t_ddl2", 30*time.Second)
		if id == "" {
			break
		}
		if err := gate.Settle(ctx, id, DecisionApprove, "test: approve 全量对账"); err != nil {
			t.Fatal(err)
		}
	}

	// ⑤ 目标结构对齐：buyer_name 存在、name 消失、amount=decimal、remark 存在
	waitColumn(t, ctx, srcDB, "dstdb", "t_ddl2", "buyer_name", 60*time.Second)
	waitColumn(t, ctx, srcDB, "dstdb", "t_ddl2", "remark", 60*time.Second)
	waitColumnGone(t, ctx, srcDB, "dstdb", "t_ddl2", "name", 60*time.Second)
	deadline := time.Now().Add(60 * time.Second)
	for {
		var dt string
		_ = srcDB.QueryRowContext(ctx, `SELECT DATA_TYPE FROM information_schema.COLUMNS
			 WHERE TABLE_SCHEMA='dstdb' AND TABLE_NAME='t_ddl2' AND COLUMN_NAME='amount'`).Scan(&dt)
		if dt == "decimal" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("amount 类型未对齐 decimal: %q", dt)
		}
		time.Sleep(300 * time.Millisecond)
	}

	// ⑥ 间隙行逐值正确（追加式列变更下按位置对齐：改名列/decimal 值/新列值
	// 全部落位正确）+ 总行数
	if !waitCountSoft(t, ctx, srcDB, `SELECT COUNT(*) FROM dstdb.t_ddl2 WHERE
		(id=3 AND buyer_name='c' AND amount=3   AND remark='r3') OR
		(id=4 AND buyer_name='d' AND amount=4   AND remark='r4') OR
		(id=5 AND buyer_name='e' AND amount=5.5 AND remark='r5') OR
		(id=6 AND buyer_name='f' AND amount=6   AND remark='r6')`, 4, 60*time.Second) {
		dumpRows(t, ctx, srcDB)
		t.Fatal("间隙行逐值校验未收敛")
	}
	waitCount(t, ctx, srcDB, "SELECT COUNT(*) FROM dstdb.t_ddl2", 6, 30*time.Second)

	// ⑦ 后续 DDL 全部自动收敛（挂起清空）
	waitNoPending(t, ctx, gate, "srcdb", "t_ddl2", 30*time.Second)

	stop()
	select {
	case err := <-runErr:
		if err != nil && err != context.Canceled {
			t.Fatalf("管线异常退出: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("管线未退出")
	}
}

// waitPendingDDLShort 轮询 pending；窗口内未出现返回空串（审批闭环循环出口）。
func waitPendingDDLShort(t *testing.T, ctx context.Context, gate *EtcdDDLGate, schemaName, table string, max time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(max)
	for {
		recs, err := gate.PendingByTable(ctx, schemaName, table)
		if err == nil && len(recs) > 0 {
			return recs[0].ID
		}
		if time.Now().After(deadline) {
			return ""
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// waitColumnGone 轮询列从目标消失（改名/删列对齐断言）。
func waitColumnGone(t *testing.T, ctx context.Context, db *sql.DB, schemaName, table, col string, max time.Duration) {
	t.Helper()
	deadline := time.Now().Add(max)
	for {
		var n int
		_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.COLUMNS
			 WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND COLUMN_NAME=?`, schemaName, table, col).Scan(&n)
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("列 %s 应已从 %s.%s 移除", col, schemaName, table)
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// waitNoPending 轮询该表 pending 清空（后续 DDL 自动收敛断言）。
func waitNoPending(t *testing.T, ctx context.Context, gate *EtcdDDLGate, schemaName, table string, max time.Duration) {
	t.Helper()
	deadline := time.Now().Add(max)
	for {
		recs, err := gate.PendingByTable(ctx, schemaName, table)
		if err == nil && len(recs) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("pending DDL 未清空（%s.%s）: %d 条", schemaName, table, len(recs))
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// waitCountSoft waitCount 的非 fatal 版（超时返回 false 供调用方补诊断）。
func waitCountSoft(t *testing.T, ctx context.Context, db *sql.DB, q string, want int64, max time.Duration) bool {
	t.Helper()
	deadline := time.Now().Add(max)
	for {
		var n int64
		if err := db.QueryRowContext(ctx, q).Scan(&n); err == nil && n == want {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// dumpRows 诊断：源/目标两侧全量行打印（间隙行排查）。
func dumpRows(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	rows, err := db.QueryContext(ctx, `SELECT 'SRC' side, id, buyer_name, amount, remark FROM srcdb.t_ddl2
		UNION ALL SELECT 'DST', id, buyer_name, amount, remark FROM dstdb.t_ddl2 ORDER BY side, id`)
	if err != nil {
		t.Logf("dump 失败: %v", err)
		return
	}
	defer rows.Close()
	for rows.Next() {
		var side string
		var id int64
		var bn, rm sql.NullString
		var am sql.NullFloat64
		if err := rows.Scan(&side, &id, &bn, &am, &rm); err != nil {
			t.Logf("dump scan: %v", err)
			return
		}
		t.Logf("  %s id=%d buyer_name=%q amount=%v remark=%q", side, id, bn.String, am, rm.String)
	}
}

// TestIntegrationDDLAutoAll 全自动档真库回归（2026-12-04 auto_all）：白名单外
// DDL（DROP COLUMN）不挂起直接全量对账执行、行事件持续流动；TRUNCATE 自动镜像
// 清空目标（全程零审批、零 pending）。
func TestIntegrationDDLAutoAll(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	ctr, err := startDDLMysql(t, ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })
	host, _ := ctr.Host(ctx)
	port, _ := ctr.MappedPort(ctx, "3306")
	addr := host + ":" + port.Port()

	_, eend, ecleanup, err := startDDLEtcd(t, ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ecleanup)

	admin, err := sql.Open("mysql", "root:test@tcp("+addr+")/srcdb?multiStatements=true")
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	waitReady(t, ctx, admin)
	if _, err := admin.ExecContext(ctx, `
CREATE DATABASE IF NOT EXISTS dstdb;
CREATE TABLE IF NOT EXISTS srcdb.t_all (
  id bigint NOT NULL PRIMARY KEY,
  name varchar(32) NOT NULL
);
CREATE TABLE IF NOT EXISTS dstdb.t_all LIKE srcdb.t_all;`); err != nil {
		t.Fatal(err)
	}
	file, pos, err := queryMasterStatus(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}

	srcDB, err := sql.Open("mysql", "root:test@tcp("+addr+")/")
	if err != nil {
		t.Fatal(err)
	}
	defer srcDB.Close()

	doTrue := true
	rules, err := CompileRules([]config.Rule{{
		Schema: "srcdb", TargetDatabase: "dstdb", DDLPolicy: "auto_all",
		Sinks:  &config.RuleSinks{MySQL: config.RuleSink{Enabled: true}},
		Tables: []config.TableRule{{Table: "t_all", OrderByColumn: "id", DoStock: &doTrue}},
	}})
	if err != nil {
		t.Fatal(err)
	}

	cli, err := etcdx.New(etcdx.Options{Endpoints: eend})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	gate := NewDDLGate(etcdx.NewKV(cli), "/gocdc/ddlautoall/events/ddl")

	schemaMgr := newDDLSchemaMgr(srcDB)
	tr := transform.New(transform.Options{Timezone: time.UTC})
	msink, err := mysqlsink.New(mysqlsink.Options{Addr: addr, User: "root", Password: "test", MaxOpenConns: 4,
		TargetDB: func(db, table string) string { return "dstdb" }})
	if err != nil {
		t.Fatal(err)
	}
	defer msink.Close(ctx)

	ddlLog, _ := zap.NewDevelopment()
	ddlHooks := &DDLHooks{
		Gate: gate,
		DiffTarget: func(hctx context.Context, schema, table string) (*TargetDiff, error) {
			res, err := mysqlsink.DiffTargetTable(hctx, srcDB, msink.DB(), schema, "dstdb", table)
			if err != nil {
				return nil, err
			}
			return &TargetDiff{AutoStmts: res.WhitelistedStmts(), AllStmts: res.AllStmts(),
				Whitelisted: res.Whitelisted, Summary: res.Summary}, nil
		},
		ApplyTarget: func(hctx context.Context, stmts []string) error {
			return mysqlsink.ApplyTargetDDL(hctx, msink.DB(), stmts, 30*time.Second)
		},
		// 与 cmd components 装配同构：按规则解析目标库名拼镜像语句
		TruncateTarget: func(hctx context.Context, schema, table string) error {
			stmt := fmt.Sprintf("TRUNCATE TABLE `%s`.`%s`", "dstdb", table)
			tctx, tcancel := context.WithTimeout(hctx, 30*time.Second)
			defer tcancel()
			_, err := msink.DB().ExecContext(tctx, stmt)
			return err
		},
	}

	pl := New(Options{
		Source:    newDDLSource(addr),
		SchemaMgr: schemaMgr, Transformer: tr, Sink: msink, Store: &e2eStore{}, Rules: rules,
		DDLHooks: ddlHooks,
		Workers:  2, BatchSize: 5, FlushInterval: 50 * time.Millisecond, SaveInterval: 200 * time.Millisecond,
		NodeID: "ddl-autoall-test", DrainTimeout: 10 * time.Second,
		ExcludeSchemas: []string{"mysql", "sys", "information_schema", "performance_schema"},
		Log:            ddlLog,
	})
	runCtx, stop := context.WithCancel(context.Background())
	defer stop()
	runErr := make(chan error, 1)
	go func() { runErr <- pl.Run(runCtx, model.Position{Name: file, Pos: pos}, nil) }()

	// ① 基线写入
	if _, err := srcDB.ExecContext(ctx, "INSERT INTO srcdb.t_all (id,name) VALUES (1,'a'),(2,'b')"); err != nil {
		t.Fatal(err)
	}
	waitCount(t, ctx, srcDB, "SELECT COUNT(*) FROM dstdb.t_all", 2, 30*time.Second)

	// ② 白名单外（DROP COLUMN）：auto_all 不挂起直接全量对账——目标列消失
	if _, err := admin.ExecContext(ctx, "ALTER TABLE srcdb.t_all DROP COLUMN name"); err != nil {
		t.Fatal(err)
	}
	waitColumnGone(t, ctx, srcDB, "dstdb", "t_all", "name", 60*time.Second)
	waitNoPending(t, ctx, gate, "srcdb", "t_all", 3*time.Second) // 全程零挂起

	// ③ 行事件按新列集持续流动（删列后写入照常落目标）
	if _, err := srcDB.ExecContext(ctx, "INSERT INTO srcdb.t_all (id) VALUES (3)"); err != nil {
		t.Fatal(err)
	}
	waitCount(t, ctx, srcDB, "SELECT COUNT(*) FROM dstdb.t_all", 3, 30*time.Second)

	// ④ TRUNCATE：auto_all 自动镜像清空目标（无 pending、无审批）
	if _, err := admin.ExecContext(ctx, "TRUNCATE TABLE srcdb.t_all"); err != nil {
		t.Fatal(err)
	}
	waitCount(t, ctx, srcDB, "SELECT COUNT(*) FROM dstdb.t_all", 0, 30*time.Second)
	waitNoPending(t, ctx, gate, "srcdb", "t_all", 3*time.Second)

	stop()
	select {
	case <-runErr:
	case <-time.After(20 * time.Second):
		t.Fatal("管线未退出")
	}
}

// TestIntegrationDDLColumnOrderConvergence（2026-12-05 列序收敛闭环）：
// 源端纯挪列（MODIFY ... AFTER，定义不变）此前在目标端零语句、收敛循环判
// 「已一致」照常 ack——列序漂移永久静默存留。现须：① diff 生成挪列语句
//（KindMoveColumn，白名单外）；② auto 档转审批（非白名单批次不再静默
// ack）；③ 启动核对 VerifyTargetTable 对列序失配 fail-fast（OrderMismatch）；
// ④ approve 后目标列序收敛到源序；⑤ 间隙行/后续行按列名照常正确落位。
// 场景含带反引号锚点的中位加列（Navicat/DataGrip 风格——对账基于
// information_schema，对语句形态天然免疫）。
func TestIntegrationDDLColumnOrderConvergence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	ctr, err := startDDLMysql(t, ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })
	host, _ := ctr.Host(ctx)
	port, _ := ctr.MappedPort(ctx, "3306")
	addr := host + ":" + port.Port()

	_, eend, ecleanup, err := startDDLEtcd(t, ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ecleanup)

	admin, err := sql.Open("mysql", "root:test@tcp("+addr+")/srcdb?multiStatements=true")
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	waitReady(t, ctx, admin)
	if _, err := admin.ExecContext(ctx, `
CREATE DATABASE IF NOT EXISTS dstdb;
CREATE TABLE IF NOT EXISTS srcdb.t_ord (
  id bigint NOT NULL PRIMARY KEY,
  a varchar(16) NOT NULL,
  b varchar(32) NULL,
  c varchar(8) NOT NULL
);
CREATE TABLE IF NOT EXISTS dstdb.t_ord LIKE srcdb.t_ord;`); err != nil {
		t.Fatal(err)
	}
	var file string
	var pos uint32
	if file, pos, err = queryMasterStatus(ctx, admin); err != nil {
		t.Fatal(err)
	}

	srcDB, err := sql.Open("mysql", "root:test@tcp("+addr+")/")
	if err != nil {
		t.Fatal(err)
	}
	defer srcDB.Close()

	doTrue := true
	rules, err := CompileRules([]config.Rule{{
		Schema: "srcdb", TargetDatabase: "dstdb", DDLPolicy: "auto",
		Sinks:  &config.RuleSinks{MySQL: config.RuleSink{Enabled: true}},
		Tables: []config.TableRule{{Table: "t_ord", OrderByColumn: "id", DoStock: &doTrue}},
	}})
	if err != nil {
		t.Fatal(err)
	}

	cli, err := etcdx.New(etcdx.Options{Endpoints: eend})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	gate := NewDDLGate(etcdx.NewKV(cli), "/gocdc/ord/events/ddl")

	schemaMgr := newDDLSchemaMgr(srcDB)
	tr := transform.New(transform.Options{Timezone: time.UTC})
	msink, err := mysqlsink.New(mysqlsink.Options{Addr: addr, User: "root", Password: "test", MaxOpenConns: 4,
		TargetDB: func(db, table string) string { return "dstdb" }})
	if err != nil {
		t.Fatal(err)
	}
	defer msink.Close(ctx)

	ddlHooks := &DDLHooks{
		Gate: gate,
		DiffTarget: func(ctx context.Context, schema, table string) (*TargetDiff, error) {
			res, err := mysqlsink.DiffTargetTable(ctx, srcDB, msink.DB(), schema, "dstdb", table)
			if err != nil {
				return nil, err
			}
			return &TargetDiff{AutoStmts: res.WhitelistedStmts(), AllStmts: res.AllStmts(),
				Whitelisted: res.Whitelisted, Summary: res.Summary}, nil
		},
		ApplyTarget: func(ctx context.Context, stmts []string) error {
			return mysqlsink.ApplyTargetDDL(ctx, msink.DB(), stmts, 30*time.Second)
		},
	}

	pl := New(Options{
		Source:    newDDLSource(addr),
		SchemaMgr: schemaMgr, Transformer: tr, Sink: msink, Store: &e2eStore{}, Rules: rules,
		DDLHooks: ddlHooks,
		Workers: 2, BatchSize: 5, FlushInterval: 50 * time.Millisecond, SaveInterval: 200 * time.Millisecond,
		NodeID: "ord-test", DrainTimeout: 10 * time.Second,
		ExcludeSchemas: []string{"mysql", "sys", "information_schema", "performance_schema"},
		Log:            zap.NewExample(),
	})
	runCtx, stop := context.WithCancel(context.Background())
	defer stop()
	runErr := make(chan error, 1)
	go func() { runErr <- pl.Run(runCtx, model.Position{Name: file, Pos: pos}, nil) }()

	colOrder := func(schemaName, table string) string {
		var s string
		if err := srcDB.QueryRowContext(ctx, `SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY ORDINAL_POSITION)
			FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=?`, schemaName, table).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	waitOrderMatch := func(max time.Duration) (string, string) {
		deadline := time.Now().Add(max)
		for {
			s, d := colOrder("srcdb", "t_ord"), colOrder("dstdb", "t_ord")
			if s == d && s != "" {
				return s, d
			}
			if time.Now().After(deadline) {
				return s, d
			}
			time.Sleep(300 * time.Millisecond)
		}
	}

	// ① 基线行
	if _, err := srcDB.ExecContext(ctx, "INSERT INTO srcdb.t_ord (id,a,b,c) VALUES (1,'a1','b1','c1'),(2,'a2','b2','c2')"); err != nil {
		t.Fatal(err)
	}
	waitCount(t, ctx, srcDB, "SELECT COUNT(*) FROM dstdb.t_ord", 2, 30*time.Second)

	// ② 带反引号锚点的中位加列（白名单 → 自动同步，F-1 位置子句收敛）
	if _, err := admin.ExecContext(ctx, "ALTER TABLE srcdb.t_ord ADD COLUMN mid int NULL AFTER `a`"); err != nil {
		t.Fatal(err)
	}
	if s, d := waitOrderMatch(60 * time.Second); s != d {
		t.Fatalf("中位加列后列序未收敛: src=%s dst=%s", s, d)
	}
	waitNoPending(t, ctx, gate, "srcdb", "t_ord", 3*time.Second)

	// ③ 纯挪列（定义不变仅移位）：b(3) 挪到 c 之后——diff 须产出挪列语句
	//（白名单外）→ auto 转审批（此前此处静默 ack、列序永久漂移）
	if _, err := admin.ExecContext(ctx, "ALTER TABLE srcdb.t_ord MODIFY COLUMN b varchar(32) NULL AFTER c"); err != nil {
		t.Fatal(err)
	}
	// 间隙行：审批挂起期间源端新写入（按列名落位，列序漂移不影响数据面）
	if _, err := srcDB.ExecContext(ctx, "INSERT INTO srcdb.t_ord (id,a,mid,b,c) VALUES (3,'a3',3,'b3','c3')"); err != nil {
		t.Fatal(err)
	}
	id := waitPendingDDLShort(t, ctx, gate, "srcdb", "t_ord", 30*time.Second)
	if id == "" {
		t.Fatal("纯挪列（白名单外）在 auto 档必须转审批挂起，而非静默 ack")
	}

	// ④ 启动核对视角：列序失配 fail-fast（真实 MySQL 上的 VerifyTargetTable）。
	// 用 Refresh 现查源库模拟新进程的懒加载——pause 窗口内 Get 返回陈旧缓存
	// （pause 出口设计上不刷新结构，approve 收敛循环才刷），陈旧 meta 对目标
	// 比对恒「一致」，不是启动核对的真实视角
	meta, err := schemaMgr.Refresh(ctx, "srcdb", "t_ord")
	if err != nil {
		t.Fatal(err)
	}
	chk := mysqlsink.VerifyTargetTable(ctx, msink.DB(), "dstdb", meta, nil, nil, "")
	if !chk.OrderMismatch || chk.OK() {
		t.Fatalf("列序失配须 fail-fast（OrderMismatch）: %+v", chk)
	}

	// ⑤ approve：全量对账执行挪列语句 → 目标列序收敛到源序
	if err := gate.Settle(ctx, id, DecisionApprove, "test: approve 挪列对账"); err != nil {
		t.Fatal(err)
	}
	want := colOrder("srcdb", "t_ord") // id,a,mid,c,b
	if s, d := waitOrderMatch(60 * time.Second); d != want || s != want {
		t.Fatalf("approve 后列序未收敛到源序: want=%s src=%s dst=%s", want, s, d)
	}

	// ⑥ 核对复验通过（列序对齐后 VerifyTargetTable 放行）+ 行数据正确
	meta2, err := schemaMgr.Get(ctx, "srcdb", "t_ord")
	if err != nil {
		t.Fatal(err)
	}
	if chk2 := mysqlsink.VerifyTargetTable(ctx, msink.DB(), "dstdb", meta2, nil, nil, ""); !chk2.OK() {
		t.Fatalf("列序对齐后核对须通过: %+v", chk2.Errors)
	}
	if _, err := srcDB.ExecContext(ctx, "INSERT INTO srcdb.t_ord (id,a,mid,b,c) VALUES (4,'a4',4,'b4','c4')"); err != nil {
		t.Fatal(err)
	}
	if !waitCountSoft(t, ctx, srcDB, `SELECT COUNT(*) FROM dstdb.t_ord WHERE
		(id=3 AND a='a3' AND mid=3 AND b='b3' AND c='c3') OR
		(id=4 AND a='a4' AND mid=4 AND b='b4' AND c='c4')`, 2, 60*time.Second) {
		t.Fatal("挪列后行数据按列名落位错误")
	}

	stop()
	select {
	case <-runErr:
	case <-time.After(20 * time.Second):
		t.Fatal("管线未退出")
	}
}
