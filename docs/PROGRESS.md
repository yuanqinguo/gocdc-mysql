# gocdc 实施进度（历史日志）

> 项目已交付完成，本文件保留为实施过程的历史记录。文中对 14-17 号设计文档的引用按写作时点原样保留（这些文档已移除）。

## 当前阶段：交付完成（M0-M7；T6.3 前端受阻、T7.4 专项 crash 注入挂后续）

## 依赖版本回填（17 §2 表）

| 依赖 | 实际版本 |
|------|---------|
| go-mysql-org/go-mysql | **v1.14.0**（2026-10-28；v1.15+ 需 Go≥1.25，见 16 §6） |
| go.etcd.io/etcd/client/v3 | **v3.6.8**（api/v3、client/pkg/v3 同步 v3.6.8；2026-10-28，见 16 §6 决策） |
| testcontainers-go（+etcd/mysql/kafka module，仅 integration 标签） | v0.38.0 |
| github.com/IBM/sarama | — |
| rocketmq-client-go/v2 | — |
| go-sql-driver/mysql | **v1.10.1**（2026-10-28） |
| gin / zap / prometheus | zap v1.28.0、prometheus/client_golang v1.23.2（2026-10-28）；lumberjack 已按用户决定移除（日志出 stdout）；gin 待引入（M6） |

## M0 骨架与配置（读 03 + 02§3）

- [x] T0.1 仓库初始化（go.mod go1.24 / main.go / Makefile / 目录骨架 / .golangci.yml）
- [x] T0.2 logging（zap 封装 + 敏感过滤，输出 stdout）
- [x] T0.3 etcdx（client/TLS/auth/重试/lease/注册；集成测试无 Docker 跳过，`-tags=integration` 编译检查通过）
- [x] T0.4 config（schema/加载/严格校验/ENV 解析；库级规则+表级覆盖，见 16 §6）
- [x] T0.5 metrics 框架（全指标 + healthz/readyz，冒烟通过）
- [x] T0.6 CI + Dockerfile + docker-compose.yml（集群演示/单节点，见 16 §6 修订）

### M0 里程碑验收（对照 15 §4，2026-10-28）

| 验收项 | 结论 | 证据 |
|--------|------|------|
| 仓库初始化 / CI | ✅ | 6 任务各一 commit；.cnb.yml：test(build/vet/race) + govulncheck(v1.1.4) + build/push（无 go mod tidy） |
| 日志/指标框架 | ✅ | logging 8 测试 + metrics 存在性/标签/端点测试全绿；冒烟 /healthz 200、/readyz ready、/metrics 9 条 gocdc_ 序列 |
| config schema/加载/校验 | ✅ | 50+ 表驱动用例 + tag 断言 + ENV/cluster 裁决；坏配置冒烟输出 6 条错误清单 exit=1 |
| etcdx client/注册 | ✅ | 9 单测（fake 注入）+ 集成测试已写（编译过） |
| `-h` 可用 | ✅ | 5 个 flag 契约输出正常；缺参 exit=2 |
| 配置从 etcd 加载 | ✅（2026-10-28 补验） | WSL Docker + testcontainers 真实 etcd 3.5.16：TestIntegrationEtcdX PASS（建连/KV 重试包装/lease session/节点注册注销/lease 过期清理，11.6s）；镜像默认换 cnb.cool 本地可达版（ghcr 被拒） |
| 容器可起 | ✅（2026-10-28 补验） | WSL Docker 构建镜像成功（gocdc:dev-test）；`docker run -version` 输出正常、缺参 fail-fast（exit≠0）；compose 语法 `config -q` 通过 |
| lint | ⚠️ 豁免 | golangci-lint 未装（用户决定），.golangci.yml(v2) 就位；CI 暂无 lint 段 |

## M1 单线程管线 + MySQL sink（读 04 + 05§5 + 01§5.3/§7）

- [x] T1.1 transform（04§7 全类型 + 脱敏 + Event 构建）
- [x] T1.2 schema（TableMeta 加载/版本化）
- [x] T1.3 source（BinlogSyncer 封装/监督重启）
- [x] T1.4 position（etcd + lease 门槛 + 节流）
- [x] T1.5 mysql sink（upsert/IN 删除/PK 变更/游程分组）
- [x] T1.6 管线粘合 N=1（Dispatcher/Worker/Watermark/drain）；规则编译（通配展开+库级/表级合并）落在此处，**须输出每表合并后生效的完整规则视图**（Web「查看配置」数据源，16 §6 方案 A）

### M1 里程碑验收（对照 15 §4，2026-10-28）

| 验收项 | 结论 | 证据 |
|--------|------|------|
| source/管线/位点/sink 全链 | ✅ | TestIntegrationPipelineE2E（WSL Docker mysql:8=8.4，单容器双库，N=1）PASS 17.5s |
| DML 全类型对账一致（JSON/decimal/BIT/unsigned/联合主键） | ✅ | E2E 断言：decimal(12,4) 字符串无损、bigint unsigned uint64max（有符号回绕重解释）、json 嵌套提取、bit(8)=0b1010、datetime、varbinary HEX；联合主键在 sink 集成测试覆盖（批量 IN 删除/PK 变更无残留） |
| kill -9 重放无丢失 | ✅ | E2E 第二段：从 e2eStore 最后已存位点重启重放 + 新写入 → 4 行收敛、零重复（幂等 upsert 消化） |
| 位点协议 | ✅ | etcd 位点 = Watermark.base（lease 门槛事务，TestIntegrationStoreGate：Revoke 后写入被拒）；位点不超前断言（TestWatermark_NeverAhead） |
| DDL 策略 | ⚠️ M1 简化 | DDL=pause 即停管线（08 §2 默认策略的最小实现），barrier/白名单同步在 M5（T5.1-T5.3） |
| lint | ⚠️ 豁免 | golangci-lint 未装（用户决定） |

## M2 并行化 + MQ sink（读 04§2-5 + 05§2-4/§7）

- [x] T2.1 分片并行 + rotate 屏障
- [x] T2.2 watermark 强化
- [x] T2.3 kafka sink
- [x] T2.4 rocketmq sink
- [x] T2.5 SinkGroup 双写

## M3 HA 选举（读 03§4）

- [x] T3.1 elector（退避 campaign/Resign/term）
- [x] T3.2 follower watch + leader 复核
- [x] T3.3 当选/落选装配 + 写门槛全覆盖

### M2/M3 里程碑验收（对照 15 §4，2026-10-28）

| 验收项 | 结论 | 证据 |
|--------|------|------|
| M2 乱序 ack 下位点正确 | ✅ | TestWatermark_ConcurrentAcks（万级并发乱序）+ 4 worker E2E |
| M2 双写语义（单边故障全暂停） | ✅ | SinkGroup/SinkRouter 单边故障单测 + Kafka 容器集成（双写链路单边语义同构） |
| M2 kafka 收消息 key 断言 | ✅ | TestIntegrationKafkaSink（confluent-local 镜像；见 T2.3 记录的镜像结论）——运行依赖镜像拉取，本机已验 |
| M3 kill leader 接管 < TTL+10s | ✅ | TestIntegrationElector_Takeover（Resign 路径 <1s；lease 死亡路径 ≤TTL） |
| M3 分区无双写窗口扩大 / 旧 P0-8 回归 | ✅ | 在位复核 + 写门槛全覆盖（follower/旧 leader 位点写被拒断言） |

## M4 全量与交接（读 06，重点 §4.1）

- [x] T4.1 快照会话 + 锁降级 + P 先行持久化
- [x] T4.2 PK 游标扫描 + 进度标记 + 跨会话重扫
- [x] T4.3 交接协议 + PURGED 检测 + restock

## M5 DDL（读 08）

- [x] T5.1 barrier + 三策略
- [x] T5.2 白名单 DDL 同步
- [x] T5.3 SchemaManager 刷新 + 审批流程（etcd 审批契约；Web/CLI 界面挂 M6.2）

## M6 可观测 + Web（读 11 + 13）

- [x] T6.1 指标全集接线
- [x] T6.2 admin API + auth + 审计；含 `GET /rules/effective`（每表合并生效规则视图，对接 T1.6 编译产物，13 §3/16 §6 方案 A）
- [x] T6.3 React 前端 + embed（React 18 + TypeScript + Vite + Ant Design 5；实现 Dashboard、规则、DDL 审批、位点、只读配置/生效规则、审计；Basic 凭据仅内存持有、写操作确认门禁、Go embed 同源提供静态壳（不含敏感信息），`/api/v1` 仍受 Basic 鉴权。业务对接复核：effective rules 脱敏摘要不泄露 runtime salt/固定值、列表空值归一为数组、dotted schema restock 有无歧义路由、verify 提醒唯一键/PK、DDL 确认展示 SQL 与审批语义、浏览器 fetch 正确绑定以保证登录/API 请求可用；Chrome+临时 API stub 冒烟覆盖 login/dashboard、restock、verify、DDL approve、position set、config、audit。Nodes/Full Sync/overview 指标/规则运行态等因 API 未实现，本轮不展示伪造数据，详见 docs/arch/13-web-admin.md §4）
- [x] T6.4 Grafana dashboard + 告警规则

## M7 加固交付（读 14）

- [x] T7.1 启动检查器
- [x] T7.2 verify 对账工具
- [x] T7.3 position import + old2new
- [~] T7.4 混沌/不变式测试（不变式测试已随里程碑就位：位点不超前断言/乱序 ack 万级并发/kill 重放收敛/elector takeover/门禁拒绝——专项随机 crash 注入（07 §6）挂后续会话）
- [x] T7.5 runbook
## 2026-11-04 配置面统一 sources[]：移除 v1 顶层形态兼容（用户决策）

- **决策**：normalizeTree（v1 顶层 source/targets/rules 自动包装为
  sources[default]）整体移除——配置面统一 `sources[]`，单源=数组一条；
  顶层旧字段命中即报错并给改写指引（rejectV1Form；静默忽略不可接受）。
  rawedit.SpliceSourceRules 的 v1 顶层 rules 特判同步删除（正文无
  sources 键即报错）。推翻 PRD README D4 的「自动包装」半边；etcd 键
  迁移（migrate_keys，落点恒 sources/default/）保留不动。
- **升级语义变化**：v1 正文升级从「零修改」变为「一步改写」——包一层
  `sources: [{id: "default", ...}]`；id 必须填 default 与键迁移落点对齐
  （GUIDE §11 / RUNBOOK §9.4 / PRD 03 §4）。dev61 生产正文（v1 形态）
  需一次性改写后再重启。
- **测试**：multi_source_test 三个包装测试（V1Wrap/DualWrite/V1Partial）
  换为拒绝测试（V1FormRejected/V1FormDualWriteRejected）；rawedit
  V1_TopLevel 换 V1Rejected；其余 v1 形态夹具（config_test/bootstrap_test/
  rule_group_test）改写为 sources[] 形态。L1 config/api/cmd 全绿。
- **正文资产一次性迁移**（yaml.Node 手术保留注释/键序，产物全过
  LoadFromRaw 真链）：examples/single.yml、examples/cluster.yml、
  deploy/config.example.yml、deploy/config.edu-mall-dev.yml、
  config.local.yml、.verify/v2/body_{main,single,hiprio,extra}.yml。
- **顺带修 2 个存量问题**：① deploy/config.example.yml 密码裸数字
  （`password: 123456`）从未通过加载链（JSON 桥 number→string 拒绝）→
  加引号；② .verify/v2 组 95 资产相对 11-03 topic 命名改动过期——
  body_extra.yml `topic_prefix: "cdc."` 会被 kafkaTopicRe 拒（且
  TopicName 已改下划线分隔，脚本期望的 cdc.kafka12.big 派生不出来）→
  对齐为 cdc_ / cdc_kafka12_big（95_extra.sh 三处 topic 引用同步）。

### 2026-11-04 补：RulesManage 在线编辑与 v1 移除的冲突复核（全绿）

并行会话落地「规则视图（按库）在线编辑」（RulesManage.tsx，包装既有
PUT /sources/{sid}/rules 三道护栏，无新后端）。与本次 v1 移除的冲突面
复核结论：唯一薄弱点 = 配置中心正文为 v1/坏正文时 GET/PUT rules 的 500
只有笼统文案。已修：config_edit.go 三处错误响应带具体加载链错误明细
（errsText）——v1 形态指引直达 UI。测试补齐：Go TestRouter_ConfigEdit_
V1Body（raw 透传/GET/PUT 拒写矩阵）；前端纯逻辑抽 rulesManageLogic.ts
+ 10 用例（sink 双形态保留/diff 摘要）。验证：Windows L1 18 包 +
WSL -race 三包 + api 集成（真 etcd）+ web typecheck/53 vitest/build
全绿；dist 产物已重建一致。

### 2026-11-04 补：TESTCASES 全层级验收跑通（L1/L2/L3 全绿，最终口径 111 PASS / 0 FAIL）

用户问「docs 的所有测试 case 都跑了吗」→ 如实回答没跑全，随即补齐并修复一路
暴露的测试资产腐化（均为多源改造（11-03）后未跟进的存量问题，产品代码零缺陷）：
- **L2 全量 18 包**：testcontainers 全绿（L2_EXIT=0，此前只跑过 api 单包）。
- **L3 第一轮 12 组**：8 绿 4 挂。修复清单：
  ① `.verify/v2` 8 个脚本 CRLF 行尾污染（Windows 侧工具覆写；.gitattributes 只救
  git 管的检出，run_group.sh 等 8 文件带 CR 秒挂全部组——`file *.sh | grep CRLF`
  扫描 + sed 归一）；
  ② 10_boot A2 坏配置正文还是 v1 形态 → 改写 sources[] 形态（新语义 rejectV1Form
  短路 1 错是预期；预验 19 错 ≥15 达标）；
  ③ 20_data H2 单发读采样 gauge（3s tick）竞态 → 轮询收敛窗口（r2 教训的漏网点）；
  ④ body_mqonly.yml 从未存在（65_mq I7 灌空正文拒启 4 连挂）→ 按 body_extra 重建
  sources[] 形态 + 凭据对齐 root/123456；
  ⑤ body_extra 陈旧凭据 repl/src123（vf-src 只配 root）→ 对齐；
  ⑥ 95_extra.sh 三重过时：旧顶层路由（/position/migrate-gtid、/verify，11-03 路由
  收敛后一律 404）→ /sources/default/...；v1 位点键 /gocdc/verify/position →
  sources/default 子树；本地 stateof 读旧版 /status 顶层形状（pipeline_state 已迁
  sources[]）→ 按 id 过滤。
- **运维事故一支**：上个会话退出只杀了 Windows 侧 wsl.exe，VM 里的重跑存活成孤儿
  实例继续跑，与新一轮重跑并发争 flock、双写同一 .out 文件（tee 截断交错）——教训：
  **重跑前必须 ps 查 VM 侧残留实例，flock 拦截信息「另一个脚本正在运行」时要先分清
  是孤儿还是误报**。最终单实例补跑取证。
- **POS-09b-3 断言口径**：追平判据改为数据实证（迁移重启后插入的探针行送达 =
  重放收敛），lag gauge（3s 采样）降级为参考输出——与 B 系列第二层轮询同口径。
- 终局：**12 组全绿（10:13/20:14/30:6/40:5/45:4/50:8/60:7/65:10/70:13/80:4/90:14/95:13，
  合计 111 PASS / 0 FAIL）**。教训沉淀：**组 95 与键迁移演练类资产在每次路由/键空间
  改造后必须实跑一轮**（这次 95 自 11-03 后从未真跑过，四类腐化叠加）。

### 2026-11-04 补：启动默认值改造正确落地（用户意图 + 协议修复，定向验收绿）

用户在 main.go 把四个 flag 默认值直接改为非空（cluster=gocdc-mysql、
etcd=ETCD_HOSTS env、config-key=/config/edu.mall.gocdc/system、
config-file=config.local.yml）——意图是既定约定零 flag 启动，但 flag 默认值
非空让 ResolveStartup 无法区分「显式传参/默认」，三形态全炸（引导桩读错键、
compose 纯 flag 因默认文件名非空直接 loadBootstrap 报错、ETCD_HOSTS 静默覆盖
引导文件 etcd_addrs）。正确落地：
- **pflag 默认值全部恢复空串**；回退链下沉 ResolveStartup：
  `flag > env(仅 etcd: ETCD_HOSTS) > 引导文件 > 终极默认 > 报错`；
- 终极默认：cluster=gocdc-mysql（config.DefaultClusterName）、配置键=
  /config/edu.mall.gocdc/system（config.DefaultConfigCenterKey，既定约定
  固定键）——**集群名不再参与配置键派生**（只定协调面前缀 /gocdc/{cluster}），
  多集群共享配置中心 etcd 须桩 key / -config-key 显式区分；DefaultConfigKey
  删除；
- 帮助文本修正（用户原文 /configs 拼写与代码 /config 不一致）；
- 联动：bootstrap_test（ETCD_HOSTS 防护 + env 回退新用例 + 新键断言 +
  cluster 缺失改取默认）、lib.sh stub_start/flag_start 显式带
  /gocdc/{cluster}/config、10/30/70/80/90 手写桩补 key、
  deploy/docker-compose.edu-mall-dev.yml 补 -config-key（dev61 不补会在
  下次重启读错键拒启）、stub 示例/compose 注释；
- 文档：main.go 头注释、config README §1/§2.1/§2.3、GUIDE §11 前配置条、
  arch03 §3.1 两段（键与集群分工）、RUNBOOK §3/§9.1、prd07 表、deploy
  README/compose 注释；
- 验收：L1 18 包 + WSL -race 两包绿；L3 定向 10_boot 13/13（桩形态）+
  40_ha 5/5（flag_start 形态）绿。运维注意：dev61 若拉新镜像须同步本次
  compose 改动（-config-key），或把 104 的正文迁到默认键后去掉该 flag。


### 2026-11-11 目标表自动建表 + ddl_sync 同名回退收紧（用户决策）

**动机**：用户指出「加新表」工作流要求目标表预建（Web 预检 422 / 启动核对拒启），
人工环节多余——白名单 CREATE TABLE 建表能力（ddlgen）早已存在，但触发条件只有
运行期 DDL 事件，而新表进白名单前其 CREATE 事件已被过滤，运行期永远等不到。
**决策（用户三选）**：现在实施；库预建、表全自动；配套收紧同名回退（要求显式
target_database——自动建表拆掉「缺表报错」护栏后，schema 手滑+同名回退会静默
在错误目标库建出整套表）。

**实现**：
- 启动对账建表：verifyTargetTables 对规则覆盖但目标缺表的表（ddl_sync=true、
  策略非 ignore、无挂起审批）先 TableExists 前置判定 → ensureTargetTable
  （DiffTargetTable 的 CREATE 白名单语句 + ApplyTargetDDL）→ 照常全量核对作
  二次防线；建表日志带 auto_created 计数。ignore=目标结构另有管理人维持
  fail-fast；库级不自动建（缺库=Error 1049 拒启，库须预建）。
- 预检放宽：preflightRules 抽出可测核心 preflightRulesCore；缺表（ddl_sync=true
  非 ignore）→ warning 放行（do_stock=false 声明「历史数据不回填」），缺库 →
  报错，表存在但结构不符仍 422。
- 校验收紧：validateSourceSpec 对 ddl_sync=true 源的 MySQL sink 表逐表解析
  target_database（表级>组级>全局），落同名回退的组报错点名（聚合、封顶 5 个表名）。
- schemacheck：新增 DatabaseExists/TableExists 导出原语；「目标表不存在」文案
  更新（旧文案「须预先存在」已随语义过期）。

**资产适配**：deploy/config.example.yml + examples/single.yml/cluster.yml 组级
显式同名 target_database（新校验会拒掉旧样例）；init-dst.sql 头注释改写；
.verify/v2 body_main/single/hiprio/extra 15 个组补显式同名（保 L3 行为不变；
中途 tmp 脚本 bytes 写入截断 body_main.yml，git checkout 恢复后重跑——教训：
批量改资产先备份或先写副本）。

**文档**：GUIDE §2.2/§4 表/FAQ、RUNBOOK §3 重写+§9.1、arch03 样例注释、arch05
§5.1、arch08 §2 表格+§4、arch13 API 表、config README §6 约束、TESTCASES
（DDL-13/14、API-14 新行，ADV-01/运行前提 6 改写）、RulesManage.tsx 两处文案。

**验证**：Windows L1 build/vet/全包单测绿；WSL -race 四包绿；cmd 层**首个触库
集成测试**（TestIntegrationVerifyTargetTablesAutoCreate 五分支 +
TestIntegrationPreflightCoreAutoCreate 四分支，真 MySQL 容器）全绿——auto 建表
带唯一键/注释、pending 降级、nosync/ignore/缺库拒启逐条实证；sink/mysql 集成
回归绿；全配置正文（9 仓库资产+9 v2 body）过真实 Load 链路 OK。web 
typecheck + vitest 53/53 + vite build 绿（dist 已重建、api 包复验绿）。
**WSL 真环境端到端（.verify/ddlauto/ 套件，26 断言全绿）**：etcd 形态三容器
（ddl-src 13506 ROW+FULL+GTID / ddl-dst 13507 / ddl-etcd 13579 同实例双角色，
纯 flag -config-key /gocdc/ddlauto/config）。七阶段：A 目标零表启动→自动建表
+stock+running；B 增量探针；C **Web 加表全链**（GET raw/seed → check_only 200
带「自动建表」预告 → PUT 保存 revision=15 → apply-restart 优雅退出 → 重启
auto-created=1 建 orders → stock 2 行 skipped=1 精准只补新表）；D orders 增量；
E 同名回退拒载+报错点名（进程退出）；F ghostdb 建表失败 Error 1049+源级
failed+进程活+目标无副作用；G ddl_sync=false 拒启 → 恢复后 auto_created=2
双表自愈+增量续流（done 标记保留不重跑全量）。**教训四条**：healthz 挂
metrics 端口不在 web 端口（start_node 判就绪用 /api/v1/status）；shell 变量
存 curl 命令时 --noproxy * 无引号在展开期 glob 成文件列表（改函数封装）；
setsid 后台 $! 不可靠（pgrep+cwd 探活）；套件非幂等（绝对计数断言），
必须先 00_reset 再场景。
**服务级重启落地（2026-11-12 用户决策「应用并重启=服务级，集群全部节点」）**：
语义先答清（用户关键追问）：**主从提升不重启进程——提升者用的还是它自己上次
启动时的配置**（配置只在进程启动读一次）；所以只重启当前节点=它变回带新配置
的热备，真 leader 仍跑旧配置，改动未生效。实现：编排者模式——`scope=cluster`
时接住请求的节点从节点注册表（lease 绑定，死节点自动消失）取 peers（排除
自己，follower 先 leader 后），逐个向 peer Web API 触发标准 apply-restart
（共享配置=同一组 Web 凭据，peer 自审计）+ 轮询 peer /healthz 恢复（90s 上限，
先等退出再等回来），自己最后重启；响应同步带逐节点结果（peer 失败/超时不中
止编排，标注人工处置）。连带：① advertise_addr 缺省解析补实现（注释承诺的
「本机IP:web端口」从未实现——出口 IP UDP 探测 + web 端口，注册时写入）；
② Web 路由新增无鉴权 /healthz（编排健康探针；此前 healthz 只在 metrics 端口，
Web 端口未知路径落 SPA 返 HTML 无法探活）；③ 单节点=注册表只有自己，行为与
旧「重启本节点」一致；④ 前端按钮改「应用并重启服务」+ 确认框集群语义 + 逐
节点结果面板；⑤ Go nil 切片 JSON null 白屏修复（api 层归一化 null→[]：预检
报告 errors/warnings/added/removed/modified 空时全为 null，前端 .length 白屏
——自动建表流程频繁产生「零错误+警告」报告必踩）。测试：cluster_restart_test
（地址归一/leader 排序/fanout 三分支/单节点语义）+ ruleDraft null 用例；
RUNBOOK §9.1-2 重写 + arch13 API 行 + TESTCASES API-15。L2/L3 双节点集群场景
未实跑 → **已补实跑（2026-11-12，.verify/ddlcluster/ 双节点集群，四轮端到端收敛至 25 PASS / 0 FAIL）**：
- 真 HA 集群（etcd + 双 MySQL + 两节点选举，共享配置正文，advertise_addr 留空验证自动解析）。
- 三轮迭代：leader 发起/follower 发起交替编排，每轮改配置 → scope=cluster 重启 → 断言两节点
  effective 均含新表 + 目标自动建表全量行数一致 + node_id 双变证真重启 + 增量探针续流。
- **实跑抓到并修复 4 个缺陷**：① /healthz 误注册进 api 组（带鉴权）且裸 /healthz 落 NoRoute 返
  SPA HTML——健康探针永不通过 → 挪路由根级；② listPeers 把 etcd 瞬时失败静默吞成「无 peers=
  单节点」→ 跳过全部 peer 只重启自己（其余节点留旧配置）→ 显式上抛 + 重试 3 次 + handler 500
  不触发任何重启；③ 注册表初始 Role 恒 leader（从未当选者也自称 leader，编排排序失真）→ 集群
  初始如实标 follower；④ advertise_addr 缺省解析从未实现 → 出口 IP UDP 探测 + web 端口。
- **运维语义实锤**：集群共享正文形态 server_id 必须为 0 派生（显式同值=后启动者互踢 fail-fast
  循环，检查器正确拦截——RUNBOOK §9.1-5 的活案例）。
- 测试脚本教训：docker exec mysql 中文 INSERT 必须带 --default-character-set=utf8mb4（否则
  latin1 化存储，按原文匹配恒空——产品复制是字节级忠实的，源/目标 HEX 一致）。
- 套件资产：00_reset / node_runner / body_cluster / 30_e2e（25 断言），日志 logs/。
**双源稳定性测试（2026-11-12，.verify/stable/ 套件）**：全新容器组
stable-src1(:13606)/stable-src2(:13607)（各 2 库 × 2 表=8 表）+ stable-dst
(:13608，4 个目标库预建) + stable-etcd(:13679)，双节点 stable 集群
（:18081/:18082，多源配置 sources[]×2）。负载发生器 600s×273 tick 对 8 表
随机 INSERT/UPDATE/DELETE（INS=140/UPD=86/DEL=24，零错误），30s 采样断言
8 表源=目标行数逐点相等（含穿越第 300s 服务级重启），终局 count+max_id
全收敛 ×2（stability_run + final_check 独立对账一致）。**实跑抓到产品级
校验缺口**：同源跨库同名表解析到同一目标表（s1_db1.t_data 与 s1_db2.t_data
→ td_s1.t_data）V4 只裁跨源、源内静默放行=事件互覆数据污染陷阱 →
checkCrossSourceTargets 补「源内目标表冲突」拦截 + 单测
TestV4_IntraSourceTargetCollision；stable 正文改为每库独立目标库。资产：
00_reset/node_runner(stable_node_runner)/body_stable/stable_workload/up/
stability_run/final_check/down，日志 workload.log/samples.log。
**前端弹窗间距修复（2026-11-12 用户验收反馈）**：新增/修改源库、增加/修改表等
弹窗（web modal.confirm 函数式）内容区整体贴死左边缘——根因=styles.css 给
`.ant-modal-content` 设 padding:0 且内边距靠 header/body/footer 分担，而 confirm
变体（antd v5）把 body 内边距清零且 header display:none。修复=按
`.ant-modal-confirm-body-wrapper` 补 18/22/20 内边距 + confirm-title 字号对齐 +
btns 区分隔线（注意：裸类 `ant-modal-confirm` 挂在 modal **root** 上是
.ant-modal 的祖先，后代选择器永不匹配——必须用带连字符的子元素类）。
连带修 drill 表操作列 160→190px（修改表/移除表两按钮 184px 被右缘裁剪）。
**验证通路（沉淀复用）**：Windows node+puppeteer-core+本机 Chrome 无头截图
（.verify/ui_shots/shots.mjs，页面+13 个弹窗/抽屉交互流，登录走 SPA 表单非
Basic auth；antd 两字按钮文本插空格「取 消」——文本匹配须归一化空白），
修复前后视觉比对确认；vitest 53/53 + typecheck 绿。
**规则编辑入口收敛（2026-11-12 用户决策「config 页与复制规则页完全重合」）**：
ConfigPage 删除「规则视图（按库）」页签（RulesManage 530 行 + rulesManageLogic
模块 + 10 用例一并删除——与 RuleEditor 抽屉完全重复的编辑器），只留只读配置
文档视图（打码 JSON + 复制）；规则编辑唯一入口=「复制规则」页编辑规则抽屉
（RuleEditor 能力覆盖面 ⊇ RulesManage：加库/移除库/组字段/加表/移除表/全字段
表编辑/预检/保存/应用重启/CAS）。活体验证：/config 无页签无新增源库按钮、
/rules 抽屉加库入口完好（shots2.mjs DOM 审计+截图）。**vitest 慢的根因与解法**：
tests 仅 4s，collect 754s + environment 211s——/mnt/d 的 9p 文件系统 I/O。
（test|typecheck|build|all）：rsync 到 WSL 原生 ext4
（~/gocdc-web）跑，VITE_OUT_DIR 直写 internal/api/dist——全链 test+typecheck+
build 从 10 分钟降到 **28 秒**（vitest 单跑 23s 含首次 npm install；build 7s）。
**生效配置页保留（2026-11-12 用户终审）**：曾一度提议整页废弃，用户复核后
定论「这个 JSON 信息更全，保留」——生效配置页维持收敛后单视图形态
（打码 JSON + 高亮 + 复制），导航 6 项不变；后续会话不要再提议删除。
**全矩阵回归（2026-11-12 收官，用户令「所有用例都跑一次」）**：L1 Windows
build/vet 双 tags/全包单测绿；WSL -race 全仓 19 包绿；L2 testcontainers
18 包全绿（l2_nokafka_1111.log + kafka 包补跑）；L3 v2 12 组 111 断言全绿
（l3_full_1111.log + 70_adv 重跑）；ddltest 20_scenario 27/27 +
21_scenario2 37/37；ddlauto 26/26。**本轮改动的实际波及面=5 份测试正文资产**
（ddl_sync=true 下同名回退被拒）：ddltest/app.yml、.verify 根 config-node1/2/
shared/shared-n2 补显式同名 target_database（旧行为等价）；ADV-01 断言与新
语义兼容无需改（第一层拦截改为自动建表+寻址键拒启，exit≠0 断言不变）。
产品代码零缺陷。**环境教训三条**：① 两个 docker pull 赛跑 + L2 并发=MySQL
容器就绪超时批量假失败（静默重跑全绿）——pull 与触库测试禁止并行；②
Docker Hub 直拉 confluent-local 45min+ 无产出，DaoCloud
（docker.m.daocloud.io/confluentinc/...）独占 9min 完成，L2 支持
KAFKA_IMAGE 覆盖名；③ wsl.exe 内联 for 循环 $var 必被剥皮（本轮违规 5 次），
带变量的循环一律落 .sh。**套件运行契约**：l3_full_1104.sh 尾部四组会撞
65_mq rmqcons 退场锁（~1min）瞬间失败——锁释放后 run_group.sh 逐组重跑即可；
ddltest 两套件各自需要 00_reset+10_start 新环境（共享状态会脏绝对计数断言）。
**短列补值改列默认值优先——修复重放窗口跨 DDL 的 Error 1048（2026-11-28）**：
位点回拨重放窗口含已放行 ADD COLUMN 时，历史行像（DDL 前形态）缺尾列按
on_convert_error 策略处置（默认 null 置 NULL）→ sink 显式绑参 NULL 写 NOT NULL
列 = Error 1048 → 批失败 PAUSED 重放卡死。改为**列默认值优先**：① model.Column
增 Nullable/HasDefault/Default（MySQLLoader 经 IS_NULLABLE/COLUMN_DEFAULT 采集，
loadColumns 查询列 +3）；② transform 短列补值优先级 = fail_event 上抛（ADV-13
红线不变）→ 列显式默认值（COLUMN_DEFAULT 裸字面量/带引号形态/b'01' 位串/
CURRENT_TIMESTAMP·NOW[(fsp)] 按事件 Ts 还原——同一事件重放补同一值，幂等不被
重放时刻污染；表达式默认 (expr) 括号包裹形态拒解析兜底，绝不把表达式文本当数据
透传；值经 convertValue 按列类别收敛，输出类型契约与正常转换一致）→ NOT NULL
隐式默认（类别零值 = 源端 ALTER 后历史行实际读值）→ 现行 null/zero 策略（可空
无默认列）。NOT NULL 列不再补 NULL，1048 结构性消除；补值脱敏/exclude 不豁免
（默认值文本可能敏感）；计数 action=default（与策略名并列，非静默红线不变）。
**真库确证（集成）**：COLUMN_DEFAULT 形态——decimal 按声明标度补零展开
（DEFAULT '0' @ (65,30) → "0.000...0" 31 字符）、bit "b'0'"、enum "active"、
datetime 字面量裸文本、CURRENT_TIMESTAMP(3) 原文；loader→transform 联动断言
（历史行像 2 列 × 新 schema 12 列）全绿。测试：TestRow_ShortRowColumnDefaultBackfill
（12 缺列矩阵）+ TestRow_ImageShapeErrors 改隐式默认语义（无 Nullable 标注的
手工 meta = NOT NULL → 零值兜底）+ 集成联动。文档 6 处：04 §7 补充规则 /
08 §2（ignore 行 + 已知限制尾注）/ 11 指标 action / TESTCASES DDL-15 + §9 注10 /
RUNBOOK §5.4（尾部加列自愈、中间位置错位仍走原恢复路径）。验证：Windows
build/vet/20 包单测绿 + WSL -race 四包 + schema 集成（真 MySQL 容器）。

**形式化验证 F-3/F-1 双修复——skip 后 1054 熔断根治 + ADD COLUMN 列序保真（2026-12-01）**：
按形式化验证思想建 `.verify/formal/`（LTS 模型 MODEL.md：状态空间 ×16 类迁移字母表
×I1-I10 机械判定器），DDL 全类别矩阵 + 生命周期矩阵端到端实跑。**F-3（P1，skip 后
1054 熔断）**：DDL 到达时无条件 `schemaMgr.Refresh` → pause 挂起 skip（目标保旧结构）
后 meta=源新结构而目标缺列 → 该表下一条行 upsert `Error 1054` 不可重试 → 管线 PAUSED。
DDL-03「继续同步」语义破坏；v2 E3 未抓到的根因=skip 后无 DML 探针（组合态缺口实锤）。
修复两层：① worker 刷新时机纪律——到达不刷，各出口按需刷（ignore 出口 / auto apply
循环内 / approve 循环内，新增 refreshDDLCache helper；skip 路径保持旧列集=宽行像被
transform 投影丢弃+计数告警=文档化「差异人工处理」）；② mysql sink 缺列投影降级兜底
（Error 1054 → 按目标 information_schema 现存列集重写重试一次，主键列不可能被丢
（目标 NOT NULL 约束），丢弃列 `EventsFailed{reason=target_column_degraded}` 计数 +
WARN 留痕；覆盖「skip 后重启 meta 未缓存/首行即新 schema」残余边界）。回归
TestHandleDDL_SkipDoesNotRefreshSchemaCache / TestHandleDDL_IgnoreRefreshesSchemaCache
（计数加载器直接观测 Refresh 时机）+ TestIntegrationSinkTargetColumnDegradation（真库
降级→补列→完整落库）。**F-1（P2，列序漂移）**：ddlgen ADD COLUMN 不带位置子句 →
中间位加列落目标尾部、列序永久漂移（I4 保真缺口；CDC 数据面按列名绑定不受影响）。
修复=ADD COLUMN 生成 `AFTER \`前驱\``/`FIRST`：前驱=源 ordinal-1 起向左找首个目标
存活列（同名存活→用它；被改名→用改名后目标名（CHANGE 先执行）；被删→左移）；
TestDiffDefs_AddColumnPosition 四形态锁定。**顺带确证两条边界**：① 表达式默认值
`DEFAULT (uuid())` 在 GTID 源上被 MySQL ERROR 1674（unsafe）拒绝——场景在真 CDC
环境不可达，产品无需处理；② AUTO_INCREMENT 属性变更（源端去 AI）不生成对账语句
（attr diff 只比 Nullable/Comment/Default）→ 挂窗静默分歧（低危，KNOWN 候选——
F1-11 探针实证，恢复 ALTER 后自愈）。文档：RUNBOOK §5-2（skip 投影语义）/
arch 08（skip 修复段）/ TESTCASES DDL-03（补 skip 后 DML 探针要求）+ DDL-16 新增。

**上线阻断项修复批次 + 修复后全量形式化验证 ALL_PASS（2026-12-01 傍晚）**：用户拍板
B3 TLS 豁免（局域网部署定位；内网前提显式化进 RUNBOOK §8/GUIDE §9-6）并令修复其余项。
**B1**（三轮-1）：startAdminServer 增 stop 参数，监听失败触发停机（口径对齐 metrics）；
回归 TestStartAdminServer_ListenFailFast/DisabledReturnsNil（cmd/gocdc/admin_weblisten_test.go）。
**B2**（三轮-3，安全）：两层——服务端护栏 config.LostMaskParams（PUT rules 同类型去参
→ 422 不落盘；换算法/整列删 mask=显式意图放行）接线 config_edit.go；前端按完整修法
实现 `列=算法(参数=值)` 双向编解码（ruleDraft.ts parseMask/formatMask，带参以对象形态
提交参数不丢；旧实现丢 keep/salt_env 的行为连带 3 个断言更新为正确语义）。
**B8**（用户拍板修复）：① diffDefs attr 条件纳入 AUTO_INCREMENT（仅主键集不变时，
主键变更场景仍由 PK 分支前置/后置处理避免 1075 时序冲突）；② ON UPDATE 子句透传
（ColDef.OnUpdate 从 EXTRA 截取，colDefSQL 输出原文含 fsp）。文档：docs/BLOCKERS-2026-12-01.md
（新建，8 项含证据/方案/验收/实现记录；B3 WAIVED 留审批人与复启条件）+ RUNBOOK §8 +
GUIDE §9-6。测试增量：cmd 2 单测 + api 2 测试（4+5 分支）+ ddlgen 4 场景 + vitest
44 用例（dist 重建）。**验证**：Windows 全量单测绿 + rerun_all.sh 六阶段 ALL_PASS
（l1_race/envA/envB/l2/l3_v2/e2e，含 B1/B2/B8 修复的二进制；F1-11 AI 探针在修复后
语义反转正确：去 AI 变更现走白名单 auto 应用、目标收敛）+ Windows L1 EXIT=0。
上线剩余：B4 灾备文档+演练、B6 CI 门禁、B7 告警/binlog 对表、B5 影子期（等 CICD 镜像）。
工作区全部改动仍未提交，等用户指令分批 commit。

**2026-12-04 生产 1048 事故根治：行像×缓存结构漂移守卫（未提交）**：dev 生产 live 表
upsert 报 Error 1048（create_at/create_by cannot be null），源/目标库均无 NULL——NULL
是管线自己造的。根因=源端 DDL 中位加列 × 缓存表结构未随行像刷新 × transform 位置
zip（MINIMAL 无列名）错位 × on_convert_error=null 默认策略：类型兼容的列静默写错值、
不兼容的列转换失败置 null → 目标端 NOT NULL 约束兜底 1048（即 2026-11-09 记录的
RUNBOOK §5-4 间隙行已知限制，本次生产实证）。**修复=漂移守卫+可验证自动重对齐**
（用户拍板「根治但不要大工程」，否决纯拦停与语句级演进）：
- internal/transform/drift.go（新）：行像按其 TABLE_MAP 逐列类型字节（ColumnType，
  MINIMAL 必有）与缓存 meta 按 12 类类型族比对。等长全匹配=零拷贝热路径；首个不
  匹配位 k + 长度差 d 定位单簇加/删列 → 剔除漂移列（缺失侧按列默认值补值=源端
  ALTER 后旧行真实读值、多余侧丢弃=skip 语义）、其余列按位复位并全列复验——复验
  不过=不可验证漂移，errDrift 显式拦停（ReasonSchemaDrift，fail_event 语义 →
  PAUSED），绝不静默 zip；等长单列类型变更保持 2026-11-09 值域容错（仅计数
  family_mismatch）；尾部加列保持 2026-11-28 补值自愈；快照/生成列等无类型序列
  形态防御回退历史语义。顺带修掉 skip 策略下中位新列值错写插入点老列的单列污染 bug。
- transform.go：RowInput.RowTypes（pipeline worker 传 u.Rows.Table.ColumnType）；
  noteRealign（指标 column="<realigned>" + 每表首见 warn，warnOnce 通用去重）；
  convert.go fail()/zeroDatePolicy 补每列首见 warn（此前只进计数，null 降级到目标
  端 1048 才暴露且无从定位）。
- sink/mysql/mysql.go：run.evIDs（cap 8）入 classifyExec 错误文本「事件样例」——
  MySQL 行级错误不指明行，凭 event_id 直接定位源端行与失败值。
- 残余（文档化）：同类型族内换序/移位类型指纹相同守卫不可见，彻底关闭需源库
  binlog_row_metadata=FULL 列名对齐（DBA 参数，独立事项）。
- 测试 drift_repro_test.go 八用例（两原事故形态反向断言守卫修正后取真值 + 重放
  窗口/尾部补值/拦停/等长容错/快照路径/族映射表）。文档 RUNBOOK §5-4 与 arch08
  同步重写。验证：Windows 全仓 + WSL -race 五包 + WSL -race 集成（PipelineE2E 真实
  binlog + DDLMultiChangeApprove/DDLPolicies/DDLAutoAll 间隙行）全绿；全量
  rerun_all.sh 六阶段复跑（本条目写入后执行）。

**2026-12-05 目标端列序收敛闭环（未提交）**：外部 RCA 复核（「DDL 位置子句静默退化」）
按三路代码考古定界——根因 1（解析层锚点带引号匹配失败）与持久化污染环节在本仓
**不存在**（无 DDL 列子句解析层：结构副本 DDL 后从 information_schema 现查、DDL 持久化
仅 SQL 文本+决策、列序从不落盘）；根因 2 以另一形态**真实存在**：diffDefs 同名列从不
比较 Ordinal——源端纯挪列（MODIFY ... AFTER 定义不变）零语句、收敛循环判「已一致」
照常 ack，列序漂移永久静默存留（F-1 只覆盖加列入口），且启动核对不读 ORDINAL_POSITION
= 零检测面零收敛语句零巡检。用户三决策（AskUserQuestion）：范围=列序收敛闭环；纯挪列
不进白名单转审批（MODIFY 位置子句需重建表）；存量漂移启动核对**拒绝启动**。实现：
- internal/sink/mysql/ddlgen.go：diffDefs 维护目标列序**模拟态** sim（CHANGE 换名/ADD
  插位/DROP 移除随语句顺序演化）→ 对期望终态（源列序）插入排序式对齐生成
  MODIFY ... AFTER/FIRST 挪列语句（KindMoveColumn 白名单外；锚点在模拟态解析、
  单轮收敛确定性；语句只追加不改写既有语句语义=模拟与执行严格同构）；生成列
  （EXTRA 含 GENERATED）不可挪（表达式未捕获，MODIFY 抹掉生成属性）——错位集含
  生成列整表放弃挪列、Summary 明示。ColDef.Generated 捕获。
- **顺带修 F-1 潜伏 bug（锚点解析）**：prevSurvivingCol 改 prevSurvivingColSim——同批
  前驱改名时旧实现锚改名**前**旧名（CHANGE 先执行，ADD 引用已不存在的列 → 执行时
  1054，单测只断言文本从未真执行故未炸）；同批多列连加锚旧存活列致相对序倒挂（此前
  须靠挪列语句补救）。锚点按 ADD 执行时刻的模拟态视图解析，两形态一并根治，
  renamedTo 死代码删除。
- internal/sink/mysql/schemacheck.go：VerifyTargetTable 增加列序核对（共同列相对序，
  exclude 列不参与）→ TargetCheckResult.OrderMismatch；loadTargetColumns 返回有序列名。
- cmd/gocdc/verify_tables.go：列序失配且非挂起审批表 → 附对账引擎挪列修复建议语句
  （stderr，人工执行后重启或走审批对账）——fail-fast 可直接行动。
- 测试：ddlgen_test（决策矩阵纯挪列行 + ColumnOrderConvergence 五形态含语句回放
  模拟器「顺序执行后列序==源序」不变式 + 生成列放弃 + 锚点修正三用例）+
  schemacheck_order_test（orderSequences 纯函数七形态）+ 集成三件：pipeline
  TestIntegrationDDLColumnOrderConvergence（真库：反引号锚点加列自动收敛 → 纯挪列
  转审批挂起 → VerifyTargetTable 拦截 → approve 列序收敛 → 行按名落位；注意启动核对
  视角须 schemaMgr.Refresh 现查——pause 窗口 Get 是陈旧缓存属设计）、cmd
  TestIntegrationVerifyTargetTablesOrderMismatch（拒启/建议语句/pending 降级/修复放行）。
- 行为变更面：auto 档遇源端纯挪列从「静默 ack」变「转审批挂起」（用户决策）；
  存量漂移部署升级后首次启动 fail-fast（错误清单附修复建议）。
- 文档：arch08 五处（白名单表 ADD 行/白名单外清单/「列序收敛闭环」新段/§3 要点/
  §4 启动核对/§6 速览）、TESTCASES DDL-18/19。
- 验证：Windows 全仓 build/vet/test 绿 + WSL -race sink/mysql+pipeline 绿 +
  WSL 集成 DDL 全家（DDLPolicies/MultiChangeApprove/AutoAll/Expired/GateGC/新
  ColumnOrderConvergence）+ cmd 触库 OrderMismatch 四分支全绿。
