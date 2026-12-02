# gocdc-mysql 形式化验证报告（FV-2026-12-01）

> 方法：将系统建模为标记迁移系统（LTS，模型见 `.verify/formal/MODEL.md`），
> 枚举完整迁移字母表（DML / DDL 16 类 / 生命周期 12 类 / 故障 10 类 / 管理 5 类），
> 对每条覆盖路径在 WSL 真实容器环境**端到端执行**，在每个检查点用**机械判定器**
> （SQL 全行 diff / information_schema 全维比对 / API 状态查询 / 审计核验）检验
> 不变式 I1-I10。判定：PASS（断言全过）/ FAIL（不变式违反→triage）。
> 本次验证基线：commit `c54f58b`（含本次 F-1/F-3/F-4 三项修复）。

## 0. 结论（TL;DR）

| 层级 | 结果 |
|------|------|
| L1 单测（Windows build/vet 双 tags 20 包 + WSL -race 19 包，-count=1；修复后改动包复跑） | ✅ 全绿 |
| L2 集成（testcontainers 18 包，含新增 sink 缺列降级/stock 目标库变更回归——两新回归真库单独复验 ✅） | ✅ 全绿 |
| L3 既有回归（v2 15 组 / ddltest×2 / ddlauto / ddlcluster / stable） | ✅ 全绿（见 §3） |
| F1 DDL 矩阵×auto（K1-K16 白名单面 + DML 交错 + 白名单封闭） | ✅ 33/33 |
| F2 DDL 矩阵×pause→approve/skip（K4-K15 对账全量执行 + 过期放行 + TRUNCATE 镜像） | ✅ 33/33 |
| F3 生命周期矩阵（加/删源、加/删/改表五面、restock、目标库搬移） | ✅ 49/49 |
| F4 时间机器（位点回拨 × 三类默认值补值 × 挂起审批重放幂等） | ✅ 26/26 |

**抓到并修复 3 个产品缺陷**（详见 §5）：
- **F-3（P1）**：DDL skip 后该表下一条 DML 必然 `Error 1054` 熔断管线——
  skip 语义「目标保旧结构、继续同步」自 2026-11-09 刷新纪律引入后即已破坏，
  历史 L3（E3）因缺「skip 后 DML 探针」漏检（TESTCASES §0 组合态缺口的实锤案例）。
- **F-1（P2）**：ADD COLUMN 不带位置子句 → 目标列序永久漂移（I4 保真缺口）。
- **F-4（P1）**：换 `target_database` 后 stock done 标记按 `{db}.{table}` 命中
  → 新目标库 0 行而管线 running 无任何告警（**静默分歧，I2 违反**）——
  本次端到端探针实锤；修复=标记记录解析目标库，变更即失效重扫。

**确证 2 条边界（非缺陷）**：表达式默认值 DDL 在 GTID 源被 MySQL ERROR 1674 拦截
（场景不可达）；AUTO_INCREMENT 属性变更不生成对账语句（挂窗静默分歧，恢复 ALTER
后自愈，KNOWN 候选——见 §5.4）。

## 1. 验证模型与判定器

状态空间 ⟨C 配置, P 每源管线相位, Σ 模式, D 数据, X 位点, G DDL 门, O 集群态⟩
与迁移字母表全枚举见 `.verify/formal/MODEL.md`。机械判定器：

| 判定器 | 检验的不变式 | 实现 |
|--------|------------|------|
| `rows_cmp` | I1 数据等价（列交集投影全行 diff） | 源/目标 information_schema 列清单交集 + ORDER BY 全行 diff |
| `cols_cmp_no` | I1 变体（排除已知容差/丢弃列） | skip 投影丢弃列、CURRENT_TIMESTAMP 事件 Ts 容差列 |
| `schema_cmp` | I4 模式收敛（列/类型/可空/默认/注释/序/EXTRA/主键/唯一索引/表注释全维） | information_schema 三表比对 |
| `pending`/`stateof` | I2 可见性 / I8 活性 | /ddl-events + /sources/{sid}/status 轮询 |
| 位点捕获/回放 | I3 重放幂等 | etcd 位点原文捕获 → 停机回拨 → 终态逐字节 diff |
| 白名单封闭探针 | I7 | 外表 DDL+DML → 目标零痕迹 |
| 双源/双表探针 | I10 隔离 | 操作 (s1,t1) 断言 (s2,t2) 计数稳定 |
| L1 水位/租约单测 | I5/I6 | 既有 TestWatermark_NeverAhead / TestIntegrationStoreGate |

## 2. DDL 全类别矩阵（新增 F 套件，`.verify/formal/fddl/`）

环境：fddl-src(13706 ROW+FULL+GTID)/fddl-dst(13707)/fddl-etcd(13779)，
shop.orders（auto 策略）+ hr.staff（pause 策略），file 形态单节点。

### 2.1 F1 = 白名单面 × auto（33 断言，全绿）
K3a 尾部加列 / K3b 中间位加列（AFTER，F-1 修复后列序收敛）/ K5 varchar 扩容
（200 字符无损）/ K11 表+列注释 / K12 默认值变更+可空性翻转 / K15 非唯一索引
CREATE/DROP（零挂起零干预）/ K1 白名单内 CREATE / 表达式默认值可达性边界
（ERROR 1674）/ DDL×DML 交错稳态（行-DDL-行 barrier）/ I7 白名单封闭 /
AUTO_INCREMENT 属性探针。每步：I1 + I4 + 零挂起 + running。

### 2.2 F2 = 白名单外 × pause→approve/skip（33 断言，全绿）
K4 删列（挂起期 DML 冻结→approve 补投）/ K5' 缩容 / K6 类型变更（DECIMAL→INT）
/ K8 RENAME COLUMN（同位同型推断，数据保留）/ K13 唯一索引补建+删除 /
K14 主键变更（原子换键）/ skip 决策（含 skip 后 DML 探针——F-3 回归位）/
K9 RENAME TABLE 白名单表→外表（approve 过期放行，ErrSourceTableGone）/ K10
TRUNCATE 镜像（approve=目标同步清空、自增重置干净落位）。挂起期管线 paused
（水位冻结）逐例确证。

### 2.3 F4 = 时间机器（26 断言，全绿）
位点回拨重放窗口跨三类已放行 DDL（DDL-15 列默认值优先补值的端到端首证）：
- **显式默认**（`DEFAULT 'B1'`）：历史短行像补值=源端 ALTER 默认值，I1 全行等价；
- **重放幂等 I3**：二次回拨重放终态逐字节一致；
- **decimal 标度展开**（`DEFAULT 0 @ DECIMAL(65,30)`）：'0' → 31 字符零串，两侧等价；
- **CURRENT_TIMESTAMP(3)**：按事件 Ts 还原（非 ALTER 时刻）——秒级容差内、
  NOT NULL 无零值（1048 结构性消除）、重放幂等；其余全列精确等价；
- **挂起 DDL × 回拨**：重放停回同一审批事件 ID（幂等 ID 实证），approve 后收敛。

## 3. 既有资产全量回归

| 套件 | 断言 | 结果 |
|------|------|------|
| L1 Windows（build/vet/vet-integration/test，修复后复跑） | 20 包 | ✅ EXIT=0 |
| L1 WSL -race（修复后改动四包复跑） | pipeline/sink/stock/cmd | ✅ 全绿 |
| L2 testcontainers（18 包，含新增 F-3/F-4 回归） | 全包 | ✅ EXIT=0 |
| v2 15 组（boot/data/pos/ms/ha/outage/ms-ha/ddl/op-pause/api/mq/adv/exceptions/hiprio/extra，含重试轮） | 149+ RESULT=PASS | ✅ 首轮全过（终态失败组=[]） |
| ddltest 套件一/二 | 27 / 37 | ✅ 27/0 + 37/0（链内复跑） |
| ddlauto（自动建表/加表全链/负例） | 26 | ✅ 26/0 |
| ddlcluster（双节点集群服务级重启编排，3 迭代） | 25 | ✅ 25/0 |
| stable（双源 600s 负载 × 穿越服务级重启，8 表收敛） | 25 | ✅ 通过 |

**套件资产腐化修复（非产品）**：ddlcluster/00_reset 此前依赖 11-12 会话残留的
hr/crm 源表（容器被 ddlauto 重置销毁后预检 422 连锁 12 FAIL）→ 补自播种四表后
25/25；stable 链缺 up.sh（节点 runner 未起 → dst 恒空）→ envE2E 补 up/down。
教训复录 11-04：「验收脚本类资产必须实跑一轮」——容器状态依赖同样属于资产腐化面。

## 4. 生命周期矩阵（新增 F 套件，`.verify/formal/lc/`）

环境：lc-src1/lc-src2/lc-dst/lc-etcd（配置中心形态 `/gocdc/fv-lc/config`，
Web API + apply-restart 全链驱动）。

### 4.1 已确证语义（PASS）
- **加数据源**（L4）：etcd 正文追加 sources[] → 重启 → 新源独立全量+增量续流，
  其余源零扰动（无「等最慢源」屏障，RUNBOOK §9.1 语义一致）；
- **删数据源**（L5）：正文手术移除 → 重启 → sources=1、src1 位点续传零丢失；
  src2 位点键残留 etcd（无害遗留，观察记录）；
- **加表**（L1）：源建表+预插数据 → check_only 预检带「自动建表」预告 →
  PUT rules（CAS）→ apply-restart → 自动建表+精准 stock（旧表 done 跳过）→ 增量；
- **改表·mask**（L3b）：`mask_columns: {phone: phone}` → 新事件目标脱敏 →
  去除后明文恢复（存量脱敏值保持至下次更新，文档化）；
- **改表·exclude**（L3c）：排除列落 NULL → 去除后恢复投递；
- **改表·do_stock**（L3d）：false 接入只增量不回填 → 翻 true 重启补全量
  （upsert 幂等收敛）；
- **restock API**（L6）：清标记自动重走（计数稳定）+ 审计留痕 + 后续流正常；
- **删表**（L2）：移出白名单 → 零事件投递（封闭）、旧副本保留、邻表不受扰。

### 4.2 F-4 缺陷现场（已修复）
换 `target_database`（users td_shop1 → td_shop1b）：修复前 done 标记按
`shop1.users` 命中 → td_shop1b.users **0 行**、管线 running 无告警（I2 静默分歧
实锤）；修复后 boot 判定目标库变更 → 整表重扫 → 新库行数收敛（P8c/P10a 转 PASS，
见 §4.3 终验数字）。

### 4.3 终验数字
F3 生命周期矩阵 **49 PASS / 0 FAIL**（00_reset 清态起跑）。F-4 修复实证：
users 换 target_database（td_shop1 → td_shop1b）后 boot 判定变更 → 整表重扫 →
新库 7 行=源（P8c ✓），后续 P10 收尾三表 I1 全等（users@td_shop1b / products@td_shop1 /
prods2@td_shop1）。其余阶段数字见 §4.1。

## 5. 缺陷清单与处置

### 5.1 F-3（P1，已修复）skip 后 1054 熔断
- **现象**：pause 挂起 → skip → 该表下一条 DML upsert `Error 1054 Unknown column`
  不可重试 → 管线 PAUSED。F2-7a/b 当场抓到（node.log 全链留痕）。
- **根因**：DDL 到达时无条件 `schemaMgr.Refresh`（worker.go:419 原实现）→
  skip 释放后 meta=源新结构、目标=旧结构 → 写入列集 ⊋ 目标列集。
- **修复**：① 刷新时机纪律——到达不刷，各出口按需刷（ignore 出口 / auto apply
  循环内 / approve 循环内）；skip 保持旧列集，宽行像被 transform 投影丢弃+计数
  告警（=文档化「差异人工处理」）。② mysql sink 缺列投影降级兜底：Error 1054 →
  按目标 information_schema 现存列集重写重试一次（主键列不可能被丢），丢弃列
  `EventsFailed{reason="target_column_degraded"}` 计数 + WARN；覆盖「skip 后重启、
  meta 未缓存、首行即新 schema」残余边界。
- **回归**：TestHandleDDL_SkipDoesNotRefreshSchemaCache /
  TestHandleDDL_IgnoreRefreshesSchemaCache（计数加载器观测刷新时机）+
  TestIntegrationSinkTargetColumnDegradation（真库降级→补列→完整落库）+
  F2-7/F3-P4 端到端。
- **文档**：RUNBOOK §5-2、arch 08、TESTCASES DDL-03（补 skip 后 DML 探针要求）+
  DDL-16。

### 5.2 F-1（P2，已修复）ADD COLUMN 列序漂移
- **现象**：中间位加列（AFTER order_no）→ 目标加在尾部，列序永久漂移；
  schema_cmp 逐例违反（F1-2c/3c/4b/5c/6c/9c/11c/C4-f 全部归因于此）。
- **影响**：CDC 数据面按列名绑定不受影响；结构保真（I4）与人工对目标直写场景受损。
- **修复**：ddlgen ADD COLUMN 生成 `AFTER \`前驱\``/`FIRST`——前驱=源 ordinal-1
  起向左找首个目标存活列（同名存活→用它；被改名→用改名后目标名（CHANGE 先执行）；
  被删→左移；无→FIRST）。TestDiffDefs_AddColumnPosition 四形态锁定。

### 5.3 F-4（P1，已修复）换 target_database 静默分歧
- **现象**：表级 target_database 迁移 → 重启 → done 标记按 `{db}.{table}` 命中
  跳过 stock → 新目标库 0 行、旧库冻结，管线 running 无告警（P8 探针实锤）。
- **修复**：Marker 增加 `target_db` 字段（done 写入解析目标库）；runStock 跳过/
  断点续扫判定遇目标库变更即失效整表重扫；旧版标记（无字段）维持原语义=
  升级兼容（存量部署无迁移危害）。键空间不动。
- **回归**：TestIntegrationMarkerTargetDBChange（etcd 真库四分支：未装配/旧标记/
  一致/变更/大小写）+ F3-P8 端到端（修复后 P8c 全量收敛）。
- **升级说明**：若历史部署曾换过 target_database（罕见），升级后首次重启仍需
  对该表手动 restock 一次（旧标记无 target_db 字段无法判别）。

### 5.4 边界确证（非缺陷，记入 KNOWN 候选）
1. **表达式默认值**：`DEFAULT (uuid())` 在 GTID+binlog 源被 MySQL ERROR 1674
   （unsafe statement）拒绝——CDC 环境场景不可达，产品无需处理（F1-8a）。
2. **AUTO_INCREMENT 属性变更**：源端去 AI（类型/PK 不变）不生成对账语句
   （attr diff 仅比 Nullable/Comment/Default）→ 挂窗内目标残留 AI=静默模式分歧；
   源端恢复 AI 后自愈（F1-11 探针）。CDC 数据面不受影响（PK 寻址/行像无关 AI）。
   处置建议：KNOWN 或补 attr 比对，留用户拍板。
3. **skip 的存量行边界**：skip 期间写入的行，其新列值被投影丢弃；人工对齐目标
   后存量行不自动补值（新事件恢复、存量需 UPDATE/restock）——文档化永久差异
   （F2-8d 以排除列判定器确证）。

## 6. 验证过程记录（测试资产 triage）
验证期间修掉的本套件自身缺陷（不影响产品结论，记录备查）：etcdctl docker exec
需 `-i` 传 stdin；容器内 endpoints 须 2379（非宿主映射口）；file 形态启动须
`-config-file`；`/config/raw` 键名小写 `yaml`；PUT rules 的 mask_columns 是
对象形态 `{col: 算法}`；正文手术终止锚须匹配 `node: {}` flow 形态；行判定器在
skip/容差场景须用列交集/排除列投影。

## 7. 复跑指引与复现性实证
```bash
wsl bash -c 'cd /mnt/d/workers/worker/qingfly/gocdc-mysql && \
  bash .verify/formal/rerun_all.sh'
# 单命令全链：l1_race → envA(F1/F2/F4) → envB(F3) → l2 → l3_v2 → e2e（串行）
# Windows L1 并行：.verify/formal/l1_win.bat
# 前置：L2 独立跑用 .verify/v2/l2_integration.sh
```
**复现性实证（2026-12-01 15:06-16:36）**：同一代码、清态、单命令重跑全部六阶段
——**ALL_PASS**（l1_race 18 包 / envA 92 断言 / envB 49 断言 / l2 18 包 / l3_v2 15 组
首轮全过 / e2e 27+37+26+25+stable 全 0 FAIL）。

**复跑过程如实记录（重要）**：首次尝试在 L2 阶段出现一批失败，签名全部为基础设施型
（docker.sock i/o timeout、容器就绪超时、etcd 连接重置、elector OnLost 时延断言
12.6s>8s 被负载拉爆），零产品缺陷签名；随后 **WSL 服务整体挂死（Wsl/Service/
0x8007274c）**——根因：本机 WSL VM 仅 ~7.9GB 内存，envA/envB 遗留的 8 个常驻
MySQL 容器叠加 L2 testcontainers 并发把 daemon 饿死。处置：`wsl --shutdown` 重建
+ rerun_all.sh 的 clean_all 在每阶段间 `docker rm -f` 全部套件容器释放内存 → 重跑
ALL_PASS。**这恰好实证了判定纪律**：基础设施签名（超时/连接类）重跑即消、不计缺陷；
产品缺陷签名（不变式违反 + 产品日志留痕 + 可跨环境复现）才计入。「复跑全绿」证明的
是判定可复现，不是数学意义上的证明——时序型断言在有界窗口下永远存在环境依赖的
统计风险，链脚本已把最大的 flake 源（跨套件容器内存挤压）内置消除。
