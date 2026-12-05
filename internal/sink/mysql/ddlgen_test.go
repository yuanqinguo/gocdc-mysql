package mysql

import (
	"database/sql"
	"regexp"
	"strings"
	"testing"

	"gocdc/internal/model"
)

// diffDefs 决策矩阵（2026-11-09 全量对账改造）：全部差异类别必须产出可执行
// 语句 + 正确的白名单标记——approve 必炸陷阱（非白名单差异无语句可执行）的
// 回归防线。
func nd(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }

func TestDiffDefs_DecisionMatrix(t *testing.T) {
	cases := []struct {
		name        string
		src, tgt    *tableDef
		wantKinds   []string // 语句种类（执行序）
		wantWhite   []bool   // 逐条白名单标记
		whitelisted bool     // 整体（auto 判据）
	}{
		{
			name:        "无差异",
			src:         &tableDef{Cols: []ColDef{{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint", Default: nd("")}}, PK: []string{"id"}},
			tgt:         &tableDef{Cols: []ColDef{{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint", Default: nd("")}}, PK: []string{"id"}},
			whitelisted: true,
		},
		{
			name: "加列（白名单）",
			src: &tableDef{Cols: []ColDef{
				{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
				{Name: "memo", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(64)"},
			}, PK: []string{"id"}},
			tgt:         &tableDef{Cols: []ColDef{{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"}}, PK: []string{"id"}},
			wantKinds:   []string{KindAddColumn},
			wantWhite:   []bool{true},
			whitelisted: true,
		},
		{
			name: "删列（白名单外，须生成语句）",
			src:  &tableDef{Cols: []ColDef{{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"}}, PK: []string{"id"}},
			tgt: &tableDef{Cols: []ColDef{
				{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
				{Name: "memo", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(64)"},
			}, PK: []string{"id"}},
			wantKinds:   []string{KindDropColumn},
			wantWhite:   []bool{false},
			whitelisted: false,
		},
		{
			name: "列改名（同位置同类型 → CHANGE，白名单外）",
			src: &tableDef{Cols: []ColDef{
				{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
				{Name: "user_name", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(64)"},
			}, PK: []string{"id"}},
			tgt: &tableDef{Cols: []ColDef{
				{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
				{Name: "name", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(64)"},
			}, PK: []string{"id"}},
			wantKinds:   []string{KindRenameColumn},
			wantWhite:   []bool{false},
			whitelisted: false,
		},
		{
			name: "同名列类型变更（不配对改名，直接 MODIFY）",
			src: &tableDef{Cols: []ColDef{
				{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
				{Name: "amount", Ordinal: 2, ColumnType: "decimal", RawType: "decimal(10,2)"},
			}, PK: []string{"id"}},
			tgt: &tableDef{Cols: []ColDef{
				{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
				{Name: "amount", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(32)"},
			}, PK: []string{"id"}},
			// 同名 = 共有列类型变更（改名配对只作用于名字消失的目标独有列）
			wantKinds:   []string{KindModifyColumn},
			wantWhite:   []bool{false},
			whitelisted: false,
		},
		{
			name:        "类型变更（白名单外，须生成语句）",
			src:         &tableDef{Cols: []ColDef{{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"}}, PK: []string{"id"}},
			tgt:         &tableDef{Cols: []ColDef{{Name: "id", Ordinal: 1, ColumnType: "int", RawType: "int"}}, PK: []string{"id"}},
			wantKinds:   []string{KindModifyColumn},
			wantWhite:   []bool{false},
			whitelisted: false,
		},
		{
			name: "varchar 扩容（白名单）",
			src: &tableDef{Cols: []ColDef{{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
				{Name: "memo", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(128)"}}, PK: []string{"id"}},
			tgt: &tableDef{Cols: []ColDef{{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
				{Name: "memo", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(64)"}}, PK: []string{"id"}},
			wantKinds:   []string{KindModifySafe},
			wantWhite:   []bool{true},
			whitelisted: true,
		},
		{
			name: "varchar 缩容（白名单外）",
			src: &tableDef{Cols: []ColDef{{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
				{Name: "memo", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(32)"}}, PK: []string{"id"}},
			tgt: &tableDef{Cols: []ColDef{{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
				{Name: "memo", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(64)"}}, PK: []string{"id"}},
			wantKinds:   []string{KindModifyColumn},
			wantWhite:   []bool{false},
			whitelisted: false,
		},
		{
			name: "纯挪列（同名列集、列序漂移 → move_column，白名单外）",
			src: &tableDef{Cols: []ColDef{
				{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
				{Name: "memo", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(64)"},
			}, PK: []string{"id"}},
			tgt: &tableDef{Cols: []ColDef{
				{Name: "memo", Ordinal: 1, ColumnType: "varchar", RawType: "varchar(64)"},
				{Name: "id", Ordinal: 2, ColumnType: "bigint", RawType: "bigint"},
			}, PK: []string{"id"}},
			// 源端 MODIFY ... AFTER 纯挪列（定义不变）：此前零语句静默存留，现
			// 生成列序收敛语句（2026-12-05）；MODIFY 位置子句需重建表 → 白名单外
			wantKinds:   []string{KindMoveColumn},
			wantWhite:   []bool{false},
			whitelisted: false,
		},
		{
			name:        "同类型注释/默认值/可空变更（白名单）",
			src:         &tableDef{Cols: []ColDef{{Name: "id", Ordinal: 1, ColumnType: "int", RawType: "int", Nullable: true, Comment: "新注释", Default: nd("5")}}, PK: []string{"id"}},
			tgt:         &tableDef{Cols: []ColDef{{Name: "id", Ordinal: 1, ColumnType: "int", RawType: "int", Comment: "旧注释"}}, PK: []string{"id"}},
			wantKinds:   []string{KindModifySafe},
			wantWhite:   []bool{true},
			whitelisted: true,
		},
		{
			name: "主键变更（自增列随主键保留 → 单条原子 ALTER）",
			src: &tableDef{Cols: []ColDef{
				{Name: "oid", Ordinal: 1, ColumnType: "bigint", RawType: "bigint", AutoInc: true},
				{Name: "uid", Ordinal: 2, ColumnType: "bigint", RawType: "bigint"},
			}, PK: []string{"oid"}},
			tgt: &tableDef{Cols: []ColDef{
				{Name: "oid", Ordinal: 1, ColumnType: "bigint", RawType: "bigint", AutoInc: true},
				{Name: "uid", Ordinal: 2, ColumnType: "bigint", RawType: "bigint"},
			}, PK: []string{"uid"}},
			// tgt 旧主键列 uid 非自增 → 无前置；新主键列 oid 双方都已自增 → 无后置；
			// DROP+ADD 合并单条（分开执行 DROP PRIMARY KEY 对自增列报 1075）
			wantKinds:   []string{KindPKChange},
			wantWhite:   []bool{false},
			whitelisted: false,
		},
		{
			name: "旧主键自增列退出主键（前置去自增 + 原子换键）",
			src: &tableDef{Cols: []ColDef{
				{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
				{Name: "uid", Ordinal: 2, ColumnType: "bigint", RawType: "bigint"},
			}, PK: []string{"uid"}},
			tgt: &tableDef{Cols: []ColDef{
				{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint", AutoInc: true},
				{Name: "uid", Ordinal: 2, ColumnType: "bigint", RawType: "bigint"},
			}, PK: []string{"id"}},
			// tgt 旧主键 id 自增且退出新主键 → 先 MODIFY 去自增，再单条 DROP+ADD
			wantKinds:   []string{KindDropAutoInc, KindPKChange},
			wantWhite:   []bool{false, false},
			whitelisted: false,
		},
		{
			name: "新主键列源端自增目标未自增（原子换键 + 后置恢复）",
			src: &tableDef{Cols: []ColDef{
				{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
				{Name: "uid", Ordinal: 2, ColumnType: "bigint", RawType: "bigint", AutoInc: true},
			}, PK: []string{"uid"}},
			tgt: &tableDef{Cols: []ColDef{
				{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
				{Name: "uid", Ordinal: 2, ColumnType: "bigint", RawType: "bigint"},
			}, PK: []string{"id"}},
			// tgt 旧主键 id 非自增 → 无前置；新主键 uid 源端自增目标非自增 → 后置恢复
			wantKinds:   []string{KindPKChange, KindRestoreAutoInc},
			wantWhite:   []bool{false, false},
			whitelisted: false,
		},
		{
			name:        "表注释（白名单）",
			src:         &tableDef{Cols: []ColDef{{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"}}, PK: []string{"id"}, Comment: "新表注释"},
			tgt:         &tableDef{Cols: []ColDef{{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"}}, PK: []string{"id"}, Comment: "旧表注释"},
			wantKinds:   []string{KindTableComment},
			wantWhite:   []bool{true},
			whitelisted: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := diffDefs(tc.src, tc.tgt, "dstdb", "t1")
			if len(res.Stmts) != len(tc.wantKinds) {
				t.Fatalf("语句数 %d != 期望 %d；got=%+v", len(res.Stmts), len(tc.wantKinds), res.AllStmts())
			}
			for i, k := range tc.wantKinds {
				if res.Stmts[i].Kind != k {
					t.Errorf("语句[%d] kind=%s 期望 %s（SQL=%s）", i, res.Stmts[i].Kind, k, res.Stmts[i].SQL)
				}
				if res.Stmts[i].Whitelisted != tc.wantWhite[i] {
					t.Errorf("语句[%d]（%s）白名单标记=%v 期望 %v", i, res.Stmts[i].Kind, res.Stmts[i].Whitelisted, tc.wantWhite[i])
				}
				if strings.TrimSpace(res.Stmts[i].SQL) == "" || strings.TrimSpace(res.Stmts[i].Why) == "" {
					t.Errorf("语句[%d] SQL/Why 不得为空（审计与执行依赖）", i)
				}
			}
			if res.Whitelisted != tc.whitelisted {
				t.Errorf("整体白名单=%v 期望 %v（summary=%s）", res.Whitelisted, tc.whitelisted, res.Summary)
			}
			// 便捷访问器一致性
			if got := len(res.WhitelistedStmts()); got != countWhitelisted(res.Stmts) {
				t.Errorf("WhitelistedStmts 数 %d != countWhitelisted %d", got, countWhitelisted(res.Stmts))
			}
		})
	}
}

// 混合批次（用户场景：一次审批须覆盖全部累计变更）：加列+删列+改名+类型变更。
func TestDiffDefs_MultiChangeBatch(t *testing.T) {
	src := &tableDef{Cols: []ColDef{
		{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
		{Name: "buyer_name", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(64)"}, // rename from user_name
		{Name: "amount", Ordinal: 3, ColumnType: "decimal", RawType: "decimal(12,2)"},   // type change
		{Name: "channel", Ordinal: 4, ColumnType: "int", RawType: "int"},                // new column
	}, PK: []string{"id"}}
	tgt := &tableDef{Cols: []ColDef{
		{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
		{Name: "user_name", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(64)"},
		{Name: "amount", Ordinal: 3, ColumnType: "int", RawType: "int"},
		{Name: "legacy", Ordinal: 4, ColumnType: "varchar", RawType: "varchar(16)"}, // dropped
	}, PK: []string{"id"}}

	res := diffDefs(src, tgt, "dstdb", "orders")
	if res.Whitelisted {
		t.Fatal("混合批次必须判非白名单（auto 转 pause）")
	}
	if len(res.AllStmts()) < 4 {
		t.Fatalf("须覆盖全部四类变更，got %d 条: %v", len(res.AllStmts()), res.AllStmts())
	}
	var hasRename, hasDrop, hasType, hasAdd bool
	for _, s := range res.Stmts {
		switch s.Kind {
		case KindRenameColumn:
			hasRename = strings.Contains(s.SQL, "CHANGE COLUMN `user_name` `buyer_name`")
		case KindDropColumn:
			hasDrop = strings.Contains(s.SQL, "DROP COLUMN `legacy`")
		case KindModifyColumn:
			hasType = strings.Contains(s.SQL, "MODIFY COLUMN") && strings.Contains(s.SQL, "`amount`")
		case KindAddColumn:
			hasAdd = strings.Contains(s.SQL, "ADD COLUMN") && strings.Contains(s.SQL, "`channel`")
		}
	}
	if !hasRename || !hasDrop || !hasType || !hasAdd {
		t.Fatalf("四类变更覆盖不全 rename=%v drop=%v type=%v add=%v; stmts=%+v",
			hasRename, hasDrop, hasType, hasAdd, res.Stmts)
	}
}

// 同位置同 DATA_TYPE 即配对改名（既定启发式）：varchar(16)→varchar(32) 改名
// 一条 CHANGE 覆盖（宽度差异随源定义采纳）。
func TestDiffDefs_RenamePairsSameFamilyWidth(t *testing.T) {
	src := &tableDef{Cols: []ColDef{
		{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
		{Name: "memo2", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(32)"},
	}, PK: []string{"id"}}
	tgt := &tableDef{Cols: []ColDef{
		{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
		{Name: "memo1", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(16)"},
	}, PK: []string{"id"}}
	res := diffDefs(src, tgt, "dstdb", "t1")
	if len(res.Stmts) != 1 || res.Stmts[0].Kind != KindRenameColumn {
		t.Fatalf("同位置同 DATA_TYPE 须配对为改名: %+v", res.Stmts)
	}
	if !strings.Contains(res.Stmts[0].SQL, "CHANGE COLUMN `memo1` `memo2` varchar(32)") {
		t.Fatalf("CHANGE 语句须采纳源定义（含新宽度）: %s", res.Stmts[0].SQL)
	}
}

// 目标表缺失 → CREATE TABLE 白名单（结构含列序/主键/注释）。
func TestDiffDefs_CreateTable(t *testing.T) {
	src := &tableDef{Cols: []ColDef{
		{Name: "b", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(8)"},
		{Name: "a", Ordinal: 1, ColumnType: "int", RawType: "int", AutoInc: true},
	}, PK: []string{"a"}, Comment: "注"}
	res := diffDefs(src, &tableDef{}, "dstdb", "t_new")
	if !res.CreateTable || !res.Whitelisted || len(res.Stmts) != 1 || res.Stmts[0].Kind != KindCreateTable {
		t.Fatalf("CREATE TABLE 场景判定错误: %+v", res)
	}
	// 列序保序（a 在 b 前——旧实现按列名排序近似，违反源列序）
	sqlText := res.Stmts[0].SQL
	if strings.Index(sqlText, "`a` int") > strings.Index(sqlText, "`b` varchar") {
		t.Fatalf("CREATE 语句须保持源列序: %s", sqlText)
	}
	if !strings.Contains(sqlText, "PRIMARY KEY (`a`)") || !strings.Contains(sqlText, "AUTO_INCREMENT") {
		t.Fatalf("CREATE 语句须含主键与自增: %s", sqlText)
	}
}

// TestColDefSQL_DefaultForms 列默认值生成（2026-11-16 review 二轮）：
// datetime/timestamp 字面量默认值必须加引号（information_schema 返回裸字面量，
// 原样拼接生成非法 SQL）；CURRENT_TIMESTAMP 函数形态保持不加引号。
func TestColDefSQL_DefaultForms(t *testing.T) {
	cases := []struct {
		name string
		c    ColDef
		want string
	}{
		{"datetime 字面量默认", ColDef{Name: "created", ColumnType: "datetime", RawType: "datetime", Default: nd("2020-01-01 00:00:00")}, "DEFAULT '2020-01-01 00:00:00'"},
		{"datetime 函数默认", ColDef{Name: "created", ColumnType: "datetime", RawType: "datetime", Default: nd("CURRENT_TIMESTAMP")}, "DEFAULT CURRENT_TIMESTAMP"},
		{"timestamp fsp 函数默认", ColDef{Name: "ts", ColumnType: "timestamp", RawType: "timestamp(6)", Default: nd("CURRENT_TIMESTAMP(6)")}, "DEFAULT CURRENT_TIMESTAMP(6)"},
		{"int 默认加引号", ColDef{Name: "n", ColumnType: "int", RawType: "int", Default: nd("0")}, "DEFAULT '0'"},
		{"varchar 默认加引号", ColDef{Name: "s", ColumnType: "varchar", RawType: "varchar(8)", Default: nd("x")}, "DEFAULT 'x'"},
	}
	for _, tc := range cases {
		got := colDefSQL(tc.c)
		if !strings.Contains(got, tc.want) {
			t.Fatalf("%s: colDefSQL=%q 缺 %q", tc.name, got, tc.want)
		}
	}
}

// 唯一索引对账（2026-11-10 重启拒启陷阱修复）：源端 ADD UNIQUE INDEX 必须生成
// 补建语句（非白名单）；目标多余唯一索引生成 DROP INDEX。
func TestDiffDefs_UniqueIndex(t *testing.T) {
	base := func() *tableDef {
		return &tableDef{Cols: []ColDef{{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"}}, PK: []string{"id"}}
	}
	src := base()
	src.Unique = []model.UniqueIndex{{Name: "uq_code", Parts: []model.UniqueIndexPart{{Column: "code"}}}}
	tgt := base()

	res := diffDefs(src, tgt, "dstdb", "t1")
	if res.Whitelisted {
		t.Fatal("索引差异应判非白名单（挂起审批）")
	}
	found := false
	for _, s := range res.Stmts {
		if s.Kind == KindAddUniqueIndex && strings.Contains(s.SQL, "ADD UNIQUE INDEX `uq_code` (`code`)") {
			found = true
		}
	}
	if !found {
		t.Fatalf("未生成补建唯一索引语句: %+v", res.Stmts)
	}

	// 反向：目标多余索引 → DROP INDEX
	res2 := diffDefs(base(), src, "dstdb", "t1")
	dropped := false
	for _, s := range res2.Stmts {
		if s.Kind == KindDropIndex && strings.Contains(s.SQL, "DROP INDEX `uq_code`") {
			dropped = true
		}
	}
	if !dropped {
		t.Fatalf("未生成删多余索引语句: %+v", res2.Stmts)
	}

	// 两端一致 → 无语句
	res3 := diffDefs(src, src, "dstdb", "t1")
	if len(res3.Stmts) != 0 {
		t.Fatalf("索引一致不应有语句: %+v", res3.Stmts)
	}
}

// TestDiffDefs_AddColumnPosition：ADD COLUMN 位置子句（2026-12-01 F-1 列序保真）——
// 中间位加列落 AFTER 前驱、首位列落 FIRST、前驱被改名用改名后目标名、前驱被删左移。
func TestDiffDefs_AddColumnPosition(t *testing.T) {
	// 中间位：memo(3) 插在 name(2) 后 → AFTER `name`
	src := &tableDef{Cols: []ColDef{
		{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
		{Name: "name", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(64)"},
		{Name: "memo", Ordinal: 3, ColumnType: "varchar", RawType: "varchar(128)"},
	}, PK: []string{"id"}}
	tgt := &tableDef{Cols: []ColDef{
		{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
		{Name: "name", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(64)"},
	}, PK: []string{"id"}}
	res := diffDefs(src, tgt, "dstdb", "t1")
	if len(res.Stmts) != 1 || !strings.Contains(res.Stmts[0].SQL, "AFTER `name`") {
		t.Fatalf("中间位加列应带 AFTER 前驱: %+v", res.Stmts)
	}

	// 首位列：flag(1) 插最前 → FIRST
	src2 := &tableDef{Cols: []ColDef{
		{Name: "flag", Ordinal: 1, ColumnType: "tinyint", RawType: "tinyint"},
		{Name: "id", Ordinal: 2, ColumnType: "bigint", RawType: "bigint"},
	}, PK: []string{"id"}}
	tgt2 := &tableDef{Cols: []ColDef{{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"}}, PK: []string{"id"}}
	res2 := diffDefs(src2, tgt2, "dstdb", "t1")
	if len(res2.Stmts) != 1 || !strings.Contains(res2.Stmts[0].SQL, " FIRST") {
		t.Fatalf("首位加列应带 FIRST: %+v", res2.Stmts)
	}

	// 前驱被改名（同位同型配对）：after_name(3) 的前驱 user_name(2) 在目标侧
	// 名为 target_user → CHANGE 先执行（改名后目标列名为 user_name），ADD 锚点
	// 须用执行时刻存在的名字（旧实现锚改名前旧名 target_user → 执行时 1054，
	// 2026-12-05 锚点解析修正）
	src3 := &tableDef{Cols: []ColDef{
		{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
		{Name: "user_name", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(64)"},
		{Name: "after_name", Ordinal: 3, ColumnType: "varchar", RawType: "varchar(32)"},
	}, PK: []string{"id"}}
	tgt3 := &tableDef{Cols: []ColDef{
		{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
		{Name: "target_user", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(64)"},
	}, PK: []string{"id"}}
	res3 := diffDefs(src3, tgt3, "dstdb", "t1")
	if len(res3.Stmts) != 2 {
		t.Fatalf("应生成 CHANGE+ADD 两条: %+v", res3.Stmts)
	}
	if !strings.Contains(res3.Stmts[1].SQL, "AFTER `user_name`") {
		t.Fatalf("前驱被改名时应 AFTER 改名后（执行时刻存在）的列名: %+v", res3.Stmts[1].SQL)
	}

	// 同批多列连加：c3(4) 的前驱 c2(3) 同批先加 → 直接锚 c2（旧实现只看目标
	// 现状锚 c1，两列相对序倒挂、须靠挪列语句补救，2026-12-05 修正）
	src4 := &tableDef{Cols: []ColDef{
		{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
		{Name: "c1", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(8)"},
		{Name: "c2", Ordinal: 3, ColumnType: "varchar", RawType: "varchar(8)"},
		{Name: "c3", Ordinal: 4, ColumnType: "varchar", RawType: "varchar(8)"},
	}, PK: []string{"id"}}
	tgt4 := &tableDef{Cols: []ColDef{
		{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
		{Name: "c1", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(8)"},
	}, PK: []string{"id"}}
	res4 := diffDefs(src4, tgt4, "dstdb", "t1")
	if len(res4.Stmts) != 2 {
		t.Fatalf("同批两列连加应各一条 ADD（无挪列补救）: %+v", res4.AllStmts())
	}
	if !strings.Contains(res4.Stmts[1].SQL, "AFTER `c2`") {
		t.Fatalf("同批连加应锚同批先前加的列: %+v", res4.Stmts[1].SQL)
	}

	// 前驱真被删（源侧 ordinal 有空洞）：c3(4) 的前驱 c2(3) 源端已删（ordinal
	// 跳号）→ 左移锚到 c1(2)
	src5 := &tableDef{Cols: []ColDef{
		{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
		{Name: "c1", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(8)"},
		{Name: "c3", Ordinal: 4, ColumnType: "varchar", RawType: "varchar(8)"},
	}, PK: []string{"id"}}
	tgt5 := &tableDef{Cols: []ColDef{
		{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
		{Name: "c1", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(8)"},
	}, PK: []string{"id"}}
	res5 := diffDefs(src5, tgt5, "dstdb", "t1")
	var addSQL string
	for _, st := range res5.Stmts {
		if st.Kind == KindAddColumn {
			addSQL = st.SQL
		}
	}
	if !strings.Contains(addSQL, "AFTER `c1`") {
		t.Fatalf("前驱被删应左移到最近存活列: %s (all=%+v)", addSQL, res5.AllStmts())
	}
}

// applyOrderStmt 模拟一条本包生成的列级 ALTER 对列序的影响（仅列序语义：
// ADD 插位 / MODIFY±位置子句移位 / CHANGE 原位改名 / DROP 移除；无位置子句
// 的 MODIFY 不影响列序）。列序收敛测试用它逐条回放 diffDefs 产物，验证
// 「语句顺序执行后目标列序 == 源列序」这一核心不变式。
func applyOrderStmt(sim []string, sqlText string) []string {
	switch {
	case strings.Contains(sqlText, "ADD COLUMN "):
		name, after := posClauseOf(sqlText, "ADD COLUMN ")
		if after == "\x00first" {
			return insertStrAt(sim, 0, name)
		}
		if after == "" {
			return append(sim, name)
		}
		return insertStrAfter(sim, after, name)
	case strings.Contains(sqlText, "MODIFY COLUMN "):
		name, after := posClauseOf(sqlText, "MODIFY COLUMN ")
		if after == "" {
			return sim // 无位置子句：原位改定义，列序不变
		}
		j := indexOfStr(sim, name)
		if j < 0 {
			return sim
		}
		sim = append(sim[:j], sim[j+1:]...)
		if after == "\x00first" {
			return insertStrAt(sim, 0, name)
		}
		return insertStrAfter(sim, after, name)
	case strings.Contains(sqlText, "CHANGE COLUMN "):
		re := regexp.MustCompile("CHANGE COLUMN `([^`]+)` `([^`]+)`")
		m := re.FindStringSubmatch(sqlText)
		if m == nil {
			return sim
		}
		for i := range sim {
			if sim[i] == m[1] {
				sim[i] = m[2]
				break
			}
		}
		return sim
	case strings.Contains(sqlText, "DROP COLUMN "):
		re := regexp.MustCompile("DROP COLUMN `([^`]+)`")
		m := re.FindStringSubmatch(sqlText)
		if m == nil {
			return sim
		}
		if j := indexOfStr(sim, m[1]); j >= 0 {
			sim = append(sim[:j], sim[j+1:]...)
		}
		return sim
	}
	return sim
}

// posClauseOf 提取语句尾部的位置子句：返回列名与锚点（"\x00first" = FIRST、
// "" = 无子句、其余 = AFTER 锚点名）。列名取动词短语后第一个反引号标识符，
// 锚点取语句尾部 FIRST / AFTER `x`（本包生成器恒置尾）。
func posClauseOf(sqlText, verb string) (col, after string) {
	rest := sqlText[strings.Index(sqlText, verb)+len(verb):]
	if rest[0] == '`' {
		if end := strings.IndexByte(rest[1:], '`'); end >= 0 {
			col = rest[1 : 1+end]
		}
	}
	switch {
	case strings.HasSuffix(sqlText, " FIRST"):
		return col, "\x00first"
	case strings.Contains(sqlText, " AFTER `"):
		tail := sqlText[strings.LastIndex(sqlText, " AFTER `")+len(" AFTER `"):]
		if end := strings.IndexByte(tail, '`'); end >= 0 {
			return col, tail[:end]
		}
	}
	return col, ""
}

// TestDiffDefs_ColumnOrderConvergence 列序收敛闭环（2026-12-05）：同名列纯
// 列序漂移（源端 MODIFY ... AFTER 定义不变）此前零语句、收敛循环判「已一致」
// 照常 ack——列序漂移永久静默存留。现生成 KindMoveColumn（白名单外），
// 语句顺序执行后目标列序必须等于源列序（单轮收敛）。
func TestDiffDefs_ColumnOrderConvergence(t *testing.T) {
	col := func(name string, ord int) ColDef {
		return ColDef{Name: name, Ordinal: ord, ColumnType: "int", RawType: "int"}
	}
	cases := []struct {
		name string
		src  *tableDef
		tgt  *tableDef
	}{
		{
			name: "单列错位",
			src:  &tableDef{Cols: []ColDef{col("a", 1), col("b", 2), col("c", 3)}, PK: []string{"a"}},
			tgt:  &tableDef{Cols: []ColDef{col("a", 1), col("c", 2), col("b", 3)}, PK: []string{"a"}},
		},
		{
			name: "首位列错位",
			src:  &tableDef{Cols: []ColDef{col("a", 1), col("b", 2)}, PK: []string{"a"}},
			tgt:  &tableDef{Cols: []ColDef{col("b", 1), col("a", 2)}, PK: []string{"a"}},
		},
		{
			name: "整体倒序",
			src:  &tableDef{Cols: []ColDef{col("a", 1), col("b", 2), col("c", 3), col("d", 4)}, PK: []string{"a"}},
			tgt:  &tableDef{Cols: []ColDef{col("d", 1), col("c", 2), col("b", 3), col("a", 4)}, PK: []string{"a"}},
		},
		{
			name: "挪列+同批加列组合",
			src:  &tableDef{Cols: []ColDef{col("a", 1), col("b", 2), col("c", 3)}, PK: []string{"a"}},
			tgt:  &tableDef{Cols: []ColDef{col("c", 1), col("a", 2)}, PK: []string{"a"}},
		},
		{
			name: "挪列+同批删列组合",
			src:  &tableDef{Cols: []ColDef{col("c", 1), col("a", 2)}, PK: []string{"a"}},
			tgt:  &tableDef{Cols: []ColDef{col("a", 1), col("b", 2), col("c", 3)}, PK: []string{"a"}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := diffDefs(tc.src, tc.tgt, "dstdb", "t1")
			if res.Whitelisted {
				t.Fatalf("挪列语句白名单外（auto 转审批），整体须判非白名单: %+v", res)
			}
			// 回放全部语句，验证列序收敛到源序
			sim := make([]string, 0, len(tc.tgt.Cols))
			for _, c := range tc.tgt.Cols {
				sim = append(sim, c.Name)
			}
			for _, st := range res.Stmts {
				sim = applyOrderStmt(sim, st.SQL)
			}
			want := make([]string, 0, len(tc.src.Cols))
			for _, c := range tc.src.Cols {
				want = append(want, c.Name)
			}
			if strings.Join(sim, ",") != strings.Join(want, ",") {
				t.Fatalf("语句顺序执行后列序未收敛到源序:\n  got  %v\n  want %v\n  stmts=%v", sim, want, res.AllStmts())
			}
			// 挪列语句必须逐条带 KindMoveColumn + 非白名单 + 非空 Why（审计依赖）
			for _, st := range res.Stmts {
				if strings.Contains(st.SQL, "MODIFY COLUMN") &&
					(strings.HasSuffix(st.SQL, " FIRST") || strings.Contains(st.SQL, " AFTER `")) {
					if st.Kind != KindMoveColumn || st.Whitelisted || st.Why == "" {
						t.Fatalf("挪列语句标记错误: %+v", st)
					}
				}
			}
		})
	}

	// 列序一致（同列集同序）→ 零语句（回归：不引入噪音语句）
	srcEq := &tableDef{Cols: []ColDef{col("a", 1), col("b", 2)}, PK: []string{"a"}}
	tgtEq := &tableDef{Cols: []ColDef{col("a", 1), col("b", 2)}, PK: []string{"a"}}
	if res := diffDefs(srcEq, tgtEq, "dstdb", "t1"); len(res.Stmts) != 0 || !res.Whitelisted {
		t.Fatalf("列序一致不得生成语句: %+v", res.Stmts)
	}

	// 生成列错位 → 放弃挪列（不可 MODIFY：表达式未捕获会抹掉生成属性），
	// 零语句 + Summary 明示未收敛。错位集须含生成列本身（挪普通列跨过生成列
	// 不在其列——那不需要动生成列，仍可安全收敛）
	srcGen := &tableDef{Cols: []ColDef{{Name: "g", Ordinal: 1, ColumnType: "int", RawType: "int", Generated: true}, col("a", 2)}, PK: []string{"a"}}
	tgtGen := &tableDef{Cols: []ColDef{col("a", 1), {Name: "g", Ordinal: 2, ColumnType: "int", RawType: "int", Generated: true}}, PK: []string{"a"}}
	resGen := diffDefs(srcGen, tgtGen, "dstdb", "t1")
	if len(resGen.Stmts) != 0 {
		t.Fatalf("生成列错位须放弃挪列（零语句）: %+v", resGen.AllStmts())
	}
	if !strings.Contains(resGen.Summary, "列序漂移未收敛") {
		t.Fatalf("Summary 须明示列序未收敛: %s", resGen.Summary)
	}

	// 类型变更+错位 → 两条语句（MODIFY 改定义 + 挪列；取舍：不合并进一条
	// 带位置子句的 MODIFY，保持模拟态与执行严格同构）
	srcMix := &tableDef{Cols: []ColDef{col("a", 1), {Name: "b", Ordinal: 2, ColumnType: "bigint", RawType: "bigint"}}, PK: []string{"a"}}
	tgtMix := &tableDef{Cols: []ColDef{{Name: "b", Ordinal: 1, ColumnType: "int", RawType: "int"}, col("a", 2)}, PK: []string{"a"}}
	resMix := diffDefs(srcMix, tgtMix, "dstdb", "t1")
	var kinds []string
	for _, st := range resMix.Stmts {
		kinds = append(kinds, st.Kind)
	}
	if len(resMix.Stmts) != 2 || kinds[0] != KindModifyColumn || kinds[1] != KindMoveColumn {
		t.Fatalf("类型变更+错位应生成 MODIFY+MOVE 两条: %v", resMix.AllStmts())
	}
}

// TestDiffDefs_AutoIncAttrAndOnUpdate：BLOCKERS B8 两个语义边界——
// ① 主键集不变时 AUTO_INCREMENT 属性差异生成 ModifySafe（此前静默分歧）；
// ② 主键变更时不在此生成（由 PK 分支前后置处理，避免 1075 时序冲突）；
// ③ ON UPDATE 子句透传（二轮-2a：此前目标 DDL 不带该属性）。
func TestDiffDefs_AutoIncAttrAndOnUpdate(t *testing.T) {
	pkOnly := func() *tableDef {
		return &tableDef{Cols: []ColDef{
			{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint"},
		}, PK: []string{"id"}}
	}

	// ① 同 PK，源端去 AI → attr 调整（MODIFY 不带 AUTO_INCREMENT）
	src := pkOnly()
	tgt := pkOnly()
	tgt.Cols[0].AutoInc = true
	res := diffDefs(src, tgt, "dstdb", "t1")
	if len(res.Stmts) != 1 || res.Stmts[0].Kind != KindModifySafe || !res.Whitelisted {
		t.Fatalf("同 PK 去 AI 应生成白名单内 attr 调整: %+v", res.Stmts)
	}
	if strings.Contains(res.Stmts[0].SQL, "AUTO_INCREMENT") {
		t.Fatalf("去 AI 的 MODIFY 不应带 AUTO_INCREMENT: %s", res.Stmts[0].SQL)
	}

	// ② 反向：目标缺 AI → MODIFY 带 AUTO_INCREMENT
	res2 := diffDefs(tgt, src, "dstdb", "t1")
	if len(res2.Stmts) != 1 || !strings.Contains(res2.Stmts[0].SQL, "AUTO_INCREMENT") {
		t.Fatalf("补 AI 的 MODIFY 应带 AUTO_INCREMENT: %+v", res2.Stmts)
	}

	// ③ 主键变更 + AI 列：attr 分支不生成 AI 语句（PK 分支前后置处理）
	src3 := &tableDef{Cols: []ColDef{
		{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint", AutoInc: true},
		{Name: "code", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(32)"},
	}, PK: []string{"id"}}
	tgt3 := &tableDef{Cols: []ColDef{
		{Name: "id", Ordinal: 1, ColumnType: "bigint", RawType: "bigint", AutoInc: true},
		{Name: "code", Ordinal: 2, ColumnType: "varchar", RawType: "varchar(32)"},
	}, PK: []string{"id", "code"}}
	res3 := diffDefs(src3, tgt3, "dstdb", "t1")
	for _, st := range res3.Stmts {
		if st.Kind == KindModifySafe {
			t.Fatalf("主键变更时 attr 分支不得生成 AI 调整（1075 时序冲突）: %+v", res3.Stmts)
		}
	}
	if len(res3.Stmts) == 0 || res3.Stmts[0].Kind != KindPKChange {
		t.Fatalf("应仅生成主键变更语句: %+v", res3.Stmts)
	}

	// ④ ON UPDATE 透传：colDefSQL 输出 EXTRA 原文（含 fsp）
	c := ColDef{Name: "seen_at", ColumnType: "datetime", RawType: "datetime(3)",
		OnUpdate: "CURRENT_TIMESTAMP(3)"}
	sqlText := colDefSQL(c)
	if !strings.Contains(sqlText, "ON UPDATE CURRENT_TIMESTAMP(3)") {
		t.Fatalf("colDefSQL 应透传 ON UPDATE: %s", sqlText)
	}
	// diffDefs 全链（源为准）：源有 ON UPDATE、目标无 → attr 调整且语句带 ON UPDATE；
	// 反向（目标多出 ON UPDATE）→ 语句不带 ON UPDATE = 移除
	src4 := pkOnly()
	tgt4 := pkOnly()
	src4.Cols[0].OnUpdate = "CURRENT_TIMESTAMP(3)"
	res4 := diffDefs(src4, tgt4, "dstdb", "t1")
	if len(res4.Stmts) != 1 || !strings.Contains(res4.Stmts[0].SQL, "ON UPDATE CURRENT_TIMESTAMP(3)") {
		t.Fatalf("源有 ON UPDATE 应生成带子句的 attr 调整: %+v", res4.Stmts)
	}
	res5 := diffDefs(tgt4, src4, "dstdb", "t1")
	if len(res5.Stmts) != 1 || strings.Contains(res5.Stmts[0].SQL, "ON UPDATE") {
		t.Fatalf("目标多出 ON UPDATE 应生成移除型调整: %+v", res5.Stmts)
	}
}
