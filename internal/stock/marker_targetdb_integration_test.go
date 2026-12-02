//go:build integration

// F-4 集成回归（2026-12-01）：done 标记记录解析目标库——换 target_database
// 后标记失效整表重扫（旧键空间不动，无迁移危害；旧版标记无 target_db 字段
// 维持原语义=升级兼容）。完整链路（换库→boot 自动重扫→新库行数收敛）由
// .verify/formal/lc P8 端到端确证。
package stock

import (
	"context"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go/modules/etcd"

	"gocdc/internal/etcdx"
)

func TestIntegrationMarkerTargetDBChange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	ctr, err := etcd.Run(ctx, gcTestImage())
	if err != nil {
		t.Fatalf("启动 etcd 容器: %v", err)
	}
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })
	endpoints, err := ctr.ClientEndpoints(ctx)
	if err != nil {
		t.Fatalf("获取 endpoints: %v", err)
	}
	cli, err := etcdx.New(etcdx.Options{Endpoints: endpoints})
	if err != nil {
		t.Fatalf("构造客户端: %v", err)
	}
	defer cli.Close()

	svc := &Service{}
	// 未装配解析器：不判变更（旧语义）
	if svc.targetChanged("srcdb", "t1", &Marker{Status: StatusDone, TargetDB: "td_a"}) {
		t.Fatal("未装配解析器时不得判变更")
	}
	// 旧版标记（无 target_db 字段）：升级兼容，不判变更
	svc.TargetDB = func(string, string) string { return "td_new" }
	if svc.targetChanged("srcdb", "t1", &Marker{Status: StatusDone}) {
		t.Fatal("旧版标记（无 target_db）不得判变更")
	}
	// 目标一致：不判变更
	if svc.targetChanged("srcdb", "t1", &Marker{Status: StatusDone, TargetDB: "td_new"}) {
		t.Fatal("目标一致时不得判变更")
	}
	// 目标变更：失效重扫
	if !svc.targetChanged("srcdb", "t1", &Marker{Status: StatusDone, TargetDB: "td_old"}) {
		t.Fatal("换 target_database 后必须判变更（F-4：否则新库 0 行静默分歧）")
	}
	// 大小写不敏感（标记键全小写口径）
	if svc.targetChanged("srcdb", "t1", &Marker{Status: StatusDone, TargetDB: "TD_New"}) {
		t.Fatal("目标库比较应大小写不敏感")
	}
}
