package main

import (
	"net"
	"testing"
	"time"

	"gocdc/internal/api"
	"gocdc/internal/config"
)

// BLOCKERS B1（2026-11-16 三轮-1）回归：Web 端口监听失败必须 fail-fast 触发
// stop()——headless 进程会让集群服务级重启编排永久卡死。口径与 metrics 端口一致
// （bootstrap.go startMetricsServer 同款）。
func TestStartAdminServer_ListenFailFast(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	cfg := &config.Config{}
	cfg.Observability.Web = config.WebOptions{
		Enabled:  true,
		Addr:     ln.Addr().String(), // 已被占用
		Username: "admin",
		Password: "x",
	}
	stopped := make(chan struct{})
	closeFn := startAdminServer(cfg, api.Deps{}, func() { close(stopped) })
	if closeFn == nil {
		t.Fatal("web.enabled=true 应返回清理函数")
	}
	defer closeFn()

	select {
	case <-stopped:
		// 预期：监听失败 → stop() 被触发（fail-fast）
	case <-time.After(3 * time.Second):
		t.Fatal("端口被占时必须触发 stop()（headless = 集群重启编排永久卡死）")
	}
}

// web.enabled=false 保持原语义：不监听、返回 nil。
func TestStartAdminServer_DisabledReturnsNil(t *testing.T) {
	cfg := &config.Config{}
	cfg.Observability.Web.Enabled = false
	if got := startAdminServer(cfg, api.Deps{}, func() {}); got != nil {
		t.Fatal("web.enabled=false 应返回 nil 清理函数")
	}
}
