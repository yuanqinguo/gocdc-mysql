// 配置自动应用（pipeline.auto_apply_config，显式 true 才开启，默认关）：
// 节点轮询配置中心 key 的 ModRevision，检测到配置更新（≠ 本进程启动基线）时
// 自动优雅重启以应用新配置——复用 apply-restart / SIGTERM 完全相同的停机链路
// （stop = ctx cancel：排空 + 位点终值落盘 + resign，exit 0 交编排层拉起），
// 集群由此自动滚动到新配置。
//
// 滚动序：follower 先 leader 后（configAutoApplier 定语 leaderDelay）——follower
// 重启恢复需秒级选主窗口，leader 等其稳定后再停，天然形成滚动、避免全员同时
// resign 的可用性断崖（与 apply-restart scope=cluster 的编排序一致）。单节点
// 视同 follower 时序。
//
// 三道防呆（fail-closed）：
//  1. 安定窗口去抖——检测到变更后等 settleDelay 复读确认，连续编辑只认最终态；
//     窗口内回滚到运行中版本（revision 回基线）不重启；
//  2. 写前全链预校验——新正文过 LoadFromRaw（与 Web PUT 同一校验链）不过则
//     **不重启**、告警留痕，防直写 etcd 的坏正文把集群打进重启循环；修复后新
//     revision 自然再次触发；
//  3. revision 记忆防重——同一 revision 只处理一次；新进程以启动时 revision 为
//     基线，重启后不会因旧变更二次触发（重启循环的根)。
//
// 默认关的原因：自动重启依赖编排层拉起（k8s/compose restart 策略），裸进程部署
// 一次配置写入即同步静默停；file 形态无配置中心可轮询，装配时告警不启用。
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.uber.org/zap"

	"gocdc/internal/config"
	"gocdc/internal/logging"
)

// revisionReader 配置中心原正文读取（api.ConfigStore 的读半边；小接口便于测试）。
type revisionReader interface {
	ReadRaw(ctx context.Context) (revision int64, raw []byte, err error)
}

// configAutoApplier auto_apply_config 执行体。
type configAutoApplier struct {
	store   revisionReader
	cluster string        // LoadFromRaw 预校验的 cluster 口径（与 Web PUT 同源）
	role    func() string // "leader" | "follower" | "single"
	log     *zap.Logger
	trigger func(reason string) // 优雅停机触发（main 注入 stop）

	validate func(raw []byte) error // 新正文全链预校验（main 注入 LoadFromRaw 闭包）

	pollInterval time.Duration // 轮询间隔
	settleDelay  time.Duration // 变更安定确认窗口
	leaderDelay  time.Duration // leader 额外等待（follower 先行滚动）
}

// newConfigAutoApplier 构造（延时为生产默认；测试经字段直改调短）。
func newConfigAutoApplier(store revisionReader, cluster string, role func() string, validate func([]byte) error, trigger func(string)) *configAutoApplier {
	return &configAutoApplier{
		store: store, cluster: cluster, role: role,
		log: logging.L(), trigger: trigger, validate: validate,
		pollInterval: 5 * time.Second,
		settleDelay:  3 * time.Second,
		leaderDelay:  20 * time.Second,
	}
}

// run 阻塞轮询直到 ctx 取消或触发重启。基线 revision 取进程启动时的配置中心
// 现值（本进程的配置即从该 revision 加载，回滚判定与防重都以此为锚）。
func (a *configAutoApplier) run(ctx context.Context) {
	var baseRev int64
	for {
		rev, _, err := a.store.ReadRaw(ctx)
		if err == nil {
			baseRev = rev
			break
		}
		if ctx.Err() != nil {
			return
		}
		a.log.Warn("配置自动应用：读取启动基线 revision 失败（重试）", zap.Error(err))
		select {
		case <-ctx.Done():
			return
		case <-time.After(a.pollInterval):
		}
	}
	a.log.Info("配置自动应用已开启（pipeline.auto_apply_config）",
		zap.Int64("base_revision", baseRev),
		zap.Duration("poll_interval", a.pollInterval),
		zap.Duration("leader_delay", a.leaderDelay))

	lastSeen := baseRev // 已处理（含预校验拒绝/已回滚）的最新 revision
	tick := time.NewTicker(a.pollInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		rev, _, err := a.store.ReadRaw(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			a.log.Warn("配置自动应用：轮询配置中心失败（下轮重试）", zap.Error(err))
			continue
		}
		if rev == lastSeen {
			continue
		}
		a.log.Info("配置自动应用：检测到配置更新",
			zap.Int64("from", lastSeen), zap.Int64("to", rev))
		lastSeen = rev

		// 安定窗口：连续编辑去抖——窗口结束后取最新正文/revision 判定
		select {
		case <-ctx.Done():
			return
		case <-time.After(a.settleDelay):
		}
		rev2, raw2, err := a.store.ReadRaw(ctx)
		if err != nil {
			if ctx.Err() == nil {
				a.log.Warn("配置自动应用：安定窗口后复读失败（下轮重试）", zap.Error(err))
			}
			continue
		}
		lastSeen = rev2
		if rev2 == baseRev {
			a.log.Info("配置自动应用：配置已回滚到当前运行版本，不重启", zap.Int64("revision", rev2))
			continue
		}
		if verr := a.validate(raw2); verr != nil {
			a.log.Error("配置自动应用：新正文未通过全链预校验，不重启（修复配置中心正文后新 revision 会再次触发）",
				zap.Int64("revision", rev2), zap.Error(verr))
			continue
		}

		rl := a.role()
		delay := time.Duration(0)
		if rl == "leader" {
			delay = a.leaderDelay // follower 先行恢复（选主交接窗口）
		}
		a.log.Warn("配置自动应用：触发优雅重启（排空+位点终值+resign，交编排层拉起）",
			zap.Int64("revision", rev2), zap.String("role", rl), zap.Duration("delay", delay))
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		a.trigger(fmt.Sprintf("配置自动应用（revision=%d）", rev2))
		return
	}
}

// loadFromRawValidator 生产装配的预校验闭包：与 Web PUT 同一全链校验（含
// ${ENV} 解析、结构反序列化、ApplyDefaults、Validate）。
func loadFromRawValidator(cluster string) func([]byte) error {
	return func(raw []byte) error {
		res := config.LoadFromRaw(raw, cluster)
		return errors.Join(res.Errors...)
	}
}
