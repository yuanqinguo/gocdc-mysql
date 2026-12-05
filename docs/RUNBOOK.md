# gocdc 运维手册（Runbook）

> 完整 SLA/拓扑/参数速查见 docs/arch/；多源设计见 docs/prd/。本文只写故障处置
> 动作。**全部运维操作经 admin Web（`/api/v1`，HTTP Basic 单用户名密码 +
> confirm）**——不提供 CLI 子命令（Docker 部署下不应要求进节点执行命令；
> `-h` 只剩服务模式 flag）。个别无 Web 界面的操作（如手工播种位点）用
> etcdctl 直接写对应 key。
>
> **多源部署（`sources[]`）**：源级操作一律走 `/api/v1/sources/{sid}/...`
>（位点回拨/restock/DDL 审批/暂停恢复/verify 全部按源）；旧顶层路由已移除
>（`/position`、`/pipeline/*` 等一律 404），单源部署同样走 `/sources/default/...`。
> etcd 直写键全部下沉一层：
> `/gocdc/{cluster}/sources/{sid}/position|stock/*|pipeline-pause|events/ddl/*`。
> 单源 v1 部署升级后 sid 恒为 `default`。

## 0. 日常检查
- Grafana `gocdc-overview`：leader 状态、事件延迟、位点滞后、暂停规则、DLQ 计数。
- 告警通道：Critical（无 leader / 管线暂停 / 位点保存失败 / DLQ）必报到人。

## 1. 位点回拨（目标端污染需重放）
1. Grafana/DBA 确认污染窗口起点（binlog file+pos）。
2. **先停进程**（运行中回拨的位点会被优雅停机的水位终值覆盖）。
3. Web `POST /api/v1/position`（confirm=SET-POSITION）回拨位点到窗口起点
   （进程已停时也可 etcdctl 直接写 `{prefix}/position`）。
4. 重启进程 → 从新位点重放 → MySQL upsert / MQ 消费端按 event_id 去重消化重复。

## 2. 强制重跑全量（restock）
- Web `POST /api/v1/sources/{sid}/rules/by-schema/{schema}/{table}/restock?confirm=true`
  → 清该表标记并**自动触发该源重走**：排空当前管线（位点终值落盘）→ 重扫
  无 done 标记表（全量，快照对先行持久化）→ 从新快照位点续接增量。无需再
  重启进程；源处于人工暂停态时走 resume 闭环（恢复即重扫）。
- 目标端为幂等 upsert（INSERT ... ON DUPLICATE KEY UPDATE）：重扫按快照值
  覆盖已有行、补插缺失行，目标表无空窗；但**不删除「目标有、源没有」的行**
  ——目标含幽灵行（污染/断档期删行）时先手工清理目标表，或按 §1 位点回拨。
- 排空超时（>15s）会返回错误并保留清标记结果：稍后重试 restock 或重启进程
  完成重扫。调用瞬间失位无需重试——接管节点当选后对无标记表自动重扫。

## 3. 新增表接入
1. 源库建表（白名单外表的建表事件不产生同步——先把表建在源库再接入）。
2. 改配置（rules 加库级/表级规则）：Web「规则页 → 编辑规则」（校验+活体预检+CAS
   写配置中心，`PUT /api/v1/sources/{sid}/rules`）或 etcdctl 直改配置中心键
   （默认 `/config/edu.mall.gocdc/system`；多集群共享 etcd 时为显式区分键，如
   `/gocdc/{cluster}/config`）。
3. 重启（配置不热更；Web 保存成功后可直接「应用并重启」=
   `POST /api/v1/config/apply-restart?confirm=true`，优雅排空+位点终值+resign
   后退出，由编排拉起）。**自动替代**：`pipeline.auto_apply_config: true` 时
   节点自动检测配置中心更新（5s 轮询）并优雅重启应用（follower 先 leader 后
   滚动；新正文预校验不过不重启，告警留痕）——编排化部署建议开启，见 §9.1-2b。
4. 生效链：启动对账对目标缺表自动建表（见下）→ 新表无 stock 标记 → 自动全量 →
   增量接管。

> **目标表自动建表（2026-11-11）**：`targets.mysql.ddl_sync: true` 的源，启动
> 对账对规则覆盖但目标缺表的表按源结构自动 `CREATE TABLE`（含列序/主键/唯一键/
> 注释，08 §2）——目标**库**仍须预建（库级不自动建）；`ddl_sync: false` 或组
> `ddl_policy: ignore` 维持缺表 fail-fast（须预建）。ddl_sync=true 时
> `target_database` 必须显式配置（表级/组级/全局任一；同名回退被加载校验拒绝
> ——防 schema 改动连带在错误的目标库建表）。预检（Web 加表）对缺表给自动建表
> 预告（warning）而非 422 阻断；表存在但结构不符仍阻断。

## 4. 源库主从切换
- GTID 模式：自动续接（推荐生产开启）。
- file:pos 模式：停实例 → 从新主 SHOW BINARY LOG STATUS 取位点 →
  Web `POST /api/v1/position`（confirm=SET-POSITION）写入 → 启动。
  切换间隙丢失不可恢复——强烈建议 GTID。

## 5. DDL 挂起处理（ddl_policy=pause / 白名单外）
> `ddl_policy: auto_all`（全自动档，2026-12-04）不产生挂起：全部对账语句自动执行、
> TRUNCATE 自动镜像清空目标表（执行器未装配降级 pause）——本节流程仅适用
> `pause`/`auto`（白名单外）。代价：源端误删列/误清表无审批闸门直接镜像。

1. 告警 `gocdc_pipeline_paused{reason="ddl"}=1`；Web `GET /api/v1/ddl-events` 查看 SQL
   与差异明细（note 列出全部待执行对账语句及分类）。
2. 评估：approve = **系统自动在目标库执行全部对账变更**（含删列/改名/类型变更/
   缩容/主键变更/唯一索引补建——2026-11-09 起，旧版要求人工先改目标库的行为
   已废除），执行完成复验一致后自动恢复；跳过 → skip（目标保留旧结构，审计留痕；
   2026-12-01 起 skip 后行事件**按目标现存列集投影写入**——行像多出的新列被丢弃并
   计数告警 `EventsFailed{reason="target_column_degraded"}`，管线不中断；人工在目标端
   补齐结构并重启后恢复全列一致）。注意：同一表多条 DDL 的累计差异会在**首个挂起事件**
   中一次性对账（diff 口径 = 源库实时结构 vs 目标），后续 DDL 事件各自复验即自动通过。
3. approve 执行失败（目标端报错）：管线停。人工修复目标库后**直接重启即可**
   ——重放会命中既有 approve 决策直接放行（不重执行），残余差异由后续 DDL 的
   diff 暴露并再次挂起审批，形成自愈闭环。
4. 「DDL burst + 间隙行错位」——**2026-12-04 起由漂移守卫自动处置**：行像
   按其 TABLE_MAP 类型族与缓存结构逐列比对（drift.go），**可定位的中位加/
   删列自动重对齐**（漂移列按默认值补值或丢弃、其余列复位，全列复验匹配才
   放行；每表首见 warn 日志 + `gocdc_convert_errors_total{column="<realigned>",
   action="realigned"}` 计数——重对齐发生即应核对该表 DDL 时间线与结构缓存
   同步）。**不可验证的漂移**（多簇错位等）显式拦停：
   `schema_drift_unverifiable` → PAUSED，恢复=核对该表 DDL 时间线后 restock
   该表（或按 ① 处置）。日志与 sink 错误均带列位/事件样例可直接定位。
   **残余（文档化）**：同类型族内的换序/移位（如 int↔bigint 互换）类型指纹
   相同守卫不可见——彻底关闭需源库 `binlog_row_metadata=FULL`（列名对齐，
   需 DBA 参数）。位点回拨重放窗口跨**尾部** ADD COLUMN 的缺列不属此列：
   2026-11-28 起按列默认值优先补值（含 NOT NULL 隐式默认，TESTCASES DDL-15），
   重放自愈无需处置。预防：DDL 逐条间隔 >1s 执行。
5. TRUNCATE TABLE（任何策略，ignore 除外）一律挂起人工决策：
   **approve = 系统在目标端同步执行 TRUNCATE（数据镜像，2026-11-10 用户纠偏后
   语义）**——源端清空即目标端清空，新写入（自增重置后主键复用）干净落位；
   **skip = 目标保留旧数据副本**（源库疑似误清时的保守选择），此后为文档化
   永久差异，人工处理（人工 TRUNCATE 目标或该表 restock）。目标端 TRUNCATE
   执行失败：人工清空目标后重启，重放按既有决策放行。
6. 挂起等审批期间节点重启：启动核对对有 pending 记录的表**跳过结构 fail-fast**
   （差异属预期中间态），管线起来重放停回同一审批，事件 ID 不变。

## 6. etcd 故障
- 单节点宕机：无影响。quorum 丢失：lease 全过期 → 全节点停管线（安全态）→
  恢复后自动重选（≤ TTL+10s）。写进 SLA 说明。

## 7. 下游迁移（换 Kafka/目标库）
sink 配置变更 + 暂停 → 切换 → 恢复。位点不受影响。

### RocketMQ 下游前置
- topic 须**预先在 broker 创建**（v5 客户端只拉路由不建 topic）：
  `mqadmin updateTopic -n <namesrv> -b <broker:10911> -t <topic> -a +message.type=FIFO`
  （顺序消息必须 FIFO 属性，否则发送报 message type not match → 管线 PAUSED）。
- 默认 topic 名 = `{topic_prefix}{db}_{table}`（点号非法，不得复用 Kafka 命名）。

## 8. 发布前置检查
无暂停规则；lag < 阈值；旧实例已停（server_id 冲突互踢）。
**网络前提**：gocdc 与源库/目标库/etcd 之间为**可信内网**（连接不加密——这是
产品当前的设计前提，见 docs/BLOCKERS-2026-12-01.md B3）。跨不可信网段部署前
必须先启用 TLS 接线。

## 9. 多源运维（sources[]）

### 9.1 多源配置变更 / 新增源
1. 改配置：Web 编辑（`PUT /api/v1/sources/{sid}/rules`，按源整组提交，服务端
   全量校验 + 活体预检 + ModRevision CAS 防并发覆盖）或 etcdctl 直改配置中心键
   （默认 `/config/edu.mall.gocdc/system`；多集群共享 etcd 时为显式区分键）
   （v2 YAML：`sources[]` 数组）→ 滚动重启生效（不热更，现行口径）。
2. **集群重启（2026-11-12 服务级重启落地）**：Web「应用并重启服务」=
   `POST /api/v1/config/apply-restart?confirm=true&scope=cluster`——接住请求的
   节点作为编排者：从节点注册表取 peers（follower 先 leader 后逐个触发标准
   apply-restart，等每个 peer 健康恢复），自己最后重启。响应带逐节点结果，
   失败/超时节点（无编排拉起、凭据不同步、网络不可达）需人工处置——失败的
   节点保持旧配置运行（数据流不断，混跑窗口靠重启其余节点收敛）。
   前提：`node.advertise_addr` 留空时自动按「出口 IP + web 端口」解析注册；
   集群共享同一份配置正文（同一组 Web 凭据）。单节点部署 = 仅重启本节点。
   手工等价操作仍是逐节点 `POST /api/v1/config/apply-restart`（顺序错无数据
   风险，只浪费一轮）。
2b. **配置自动应用（`pipeline.auto_apply_config: true`，默认关）**：开启后无需
   手动重启——各节点轮询配置中心 key 的 ModRevision（5s），检测到更新（≠ 进程
   启动基线）且新正文过 LoadFromRaw 全链预校验后自动走 apply-restart 同链路
   （排空+位点终值+resign，exit 0 交编排拉起），follower 先 leader 后（leader
   延时 20s 等 follower 选主窗口）自动滚动。三道防呆：安定窗口去抖（连续编辑
   只认最终态，窗口内回滚不重启）；预校验不过不重启（防直写 etcd 的坏正文把
   集群打进重启循环，告警留痕，修复后新 revision 再次触发）；同一 revision 只
   处理一次。默认关的原因：自动重启依赖编排层拉起（k8s/compose restart 策略），
   裸进程部署一次配置写入即静默停——编排化部署建议显式 true；file 形态无配置
   中心可轮询，配置无效（装配告警）。
3. 新增源 = 配置加一项 + 重启：新源首启自动全量，其余源照常（各源独立全量，
   不存在「等最慢源」屏障）。**Web 编辑只覆盖既有源的 rules 段**；加源/改
   source/target 连接仍走 etcdctl/配置文件（编辑端点对 file 形态显式 409）。
   ddl_sync=true 的新源：全部 MySQL sink 组须显式 target_database（同名回退
   被加载校验拒绝）；目标**库**预建后，目标缺表由启动对账自动建表（§3）。
4. 跨源目标不相交在启动校验期拦死（MySQL 三元组/Kafka topic/RocketMQ topic
   冲突即拒启）——两个源写同一个 topic/目标表属配置错误。
5. 同一源实例被两个源订阅：server_id 必须显式互异（校验强制），否则互踢。

### 9.2 单源故障处置
- 定位：`/status` sources[] 或 `gocdc_source_up{source}=0` / `gocdc_sources{state="failed"}`。
- 处置：进入该源单源视图按 §1~§7 流程操作，路由带 `/sources/{sid}`；
  其余源不受影响（失败隔离，D5）。
- 某源源库主从切换：GTID 模式自动续传；file:pos 停该源（其他源不停——
  整进程重启仍会全部源同时进入切换窗口，需绝对隔离见多 cluster 形态）。

### 9.3 etcd 键迁移回滚（v2 降级到旧版本二进制）
旧版本代码只认旧键；迁移后降级会「丢」位点（旧键已删）。回滚三步：
1. 停进程；
2. `etcdctl get /gocdc/{cluster}/sources/default/position --print-value-only`
   确认现行位点；
3. `etcdctl put /gocdc/{cluster}/position <上述值>`（手工搬回；stock 与 DDL
   门同理，DDL 门通常量少可只搬 pending 记录）→ 换回旧二进制启动。
位点值结构（model/position.go）与快照标记结构跨版本不变，搬回即可用。

### 9.4 升级检查单（v1 → 多源就绪）
1. 配置正文先改写：顶层 `source/targets/rules` 包一层
   `sources: [{id: "default", ...}]`（id 必须填 `default`——键迁移固定落
   sources/default/，改名即对不上位点）。顶层旧形态已被新二进制拒绝
   （2026-11 移除自动包装）。
2. 新二进制启动一次：日志出现 `etcd_keys_migrated`（键迁移完成，旧
   position/stock/DDL 键搬到 sources/default/）。
3. 指标出现 `source="default"` label（源私有指标 label 化；告警查询同步
   更新——不带 source 的选择器仍命中，sum 类聚合不受影响）。
4. Web 顶栏出现源选择器（多源时；单源隐藏）。

### 9.5 容量规划（部署 checklist）
- 源数上限 64（配置校验硬上限）。
- 目标 MySQL 连接 = Σ 各源 max_open_conns（指向同一实例时全部落同一实例，
  目标库 max_connections 按合计规划）。
- 源库连接 = 每源 `4 + stock.workers`（打向各自源库）。
- GOMEMLIMIT 建议 `N × 150MB + 100MB` 起步；单源内存上界 ≈ 现行单集群，
  进程上界 ≈ N × 单源 + 共享面（数十 MB）。
- leader 切换/重启：全部源同时进入切换窗口（每源中断 ≈ 单次切换窗口，
  同时发生）——需错峰的场景保留多 cluster 形态共存。
