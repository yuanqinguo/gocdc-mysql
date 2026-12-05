package transform

import (
	"errors"
	"testing"

	"gocdc/internal/model"
)

// 2026-12-04 生产 1048 事故回归套件（edu.boat.merge.live upsert 报
// create_at/create_by cannot be null，源/目标库均无 NULL）。
//
// 根因：源端 DDL 中位加列 × 缓存表结构未随行像刷新 × 位置 zip 错位 ×
// on_convert_error=null。修复 = 漂移守卫（drift.go）：行像按 TABLE_MAP
// 类型族对齐到缓存列位，可定位的中位漂移自动重对齐，不可验证的漂移拦停。
// 本文件锁定守卫各分支行为；原事故的两个 1048 形态在 ①② 中转为「守卫
// 修正后取真值」的反向断言。

// liveStaleMeta 缓存表结构（DDL 前，43 列）：live 生产真实列序，不含新加列。
func liveStaleMeta() *model.TableMeta {
	return &model.TableMeta{
		Schema: "boat", Table: "live", Version: 7,
		Columns: []model.Column{
			{Name: "id", Type: model.TypeBigint, IsPK: true},
			{Name: "stage_id", Type: model.TypeBigint},
			{Name: "subject_id", Type: model.TypeBigint},
			{Name: "grade_ids", Type: model.TypeVarchar},
			{Name: "type", Type: model.TypeTinyint},
			{Name: "sale_type", Type: model.TypeTinyint},
			{Name: "platform", Type: model.TypeVarchar},
			{Name: "title", Type: model.TypeVarchar},
			{Name: "desc", Type: model.TypeTinytext},
			{Name: "cover_key", Type: model.TypeVarchar},
			{Name: "status", Type: model.TypeTinyint},
			{Name: "live_status", Type: model.TypeTinyint},
			{Name: "pre_show_video_key", Type: model.TypeVarchar},
			{Name: "actual_start_time", Type: model.TypeBigint},
			{Name: "actual_end_time", Type: model.TypeBigint},
			{Name: "start_time", Type: model.TypeBigint},
			{Name: "end_time", Type: model.TypeBigint},
			{Name: "live_addr", Type: model.TypeText},
			{Name: "teacher_id", Type: model.TypeBigint},
			{Name: "appendix", Type: model.TypeText},
			{Name: "push_config_id", Type: model.TypeBigint},
			{Name: "push_url", Type: model.TypeVarchar},
			{Name: "push_secret", Type: model.TypeVarchar},
			{Name: "replay_key", Type: model.TypeVarchar},
			{Name: "is_deleted", Type: model.TypeTinyint},
			{Name: "like_count", Type: model.TypeInt},
			{Name: "like_push", Type: model.TypeTinyint},
			{Name: "create_at", Type: model.TypeDatetime},
			{Name: "update_at", Type: model.TypeDatetime},
			{Name: "create_by", Type: model.TypeBigint},
			{Name: "update_by", Type: model.TypeBigint},
			{Name: "coupon_id", Type: model.TypeBigint},
			{Name: "source_duration_ms", Type: model.TypeBigint},
			{Name: "play_mode", Type: model.TypeTinyint},
			{Name: "source_video_key", Type: model.TypeVarchar},
			{Name: "source_video_name", Type: model.TypeVarchar},
			{Name: "source_type", Type: model.TypeTinyint},
			{Name: "source_live_id", Type: model.TypeBigint},
			{Name: "replay_interaction", Type: model.TypeTinyint},
			{Name: "replay_comment", Type: model.TypeTinyint},
			{Name: "replay_coupon", Type: model.TypeTinyint},
			{Name: "cst_list_show", Type: model.TypeTinyint},
			{Name: "replay_quick_comment", Type: model.TypeTinyint},
			{Name: "replay_like", Type: model.TypeTinyint},
		},
		PKColumns: []string{"id"},
	}
}

// liveRowValues 源端一行干净数据（按缓存列序）——所有值均合法非 NULL。
func liveRowValues() map[string]any {
	return map[string]any{
		"id": int64(363), "stage_id": int64(1), "subject_id": int64(2),
		"grade_ids": "1,2,3", "type": int64(1), "sale_type": int64(-1),
		"platform": "yy-live", "title": "测试直播", "desc": "intro",
		"cover_key": "cos-key", "status": int64(1), "live_status": int64(2),
		"pre_show_video_key": "", "actual_start_time": int64(0),
		"actual_end_time": int64(0), "start_time": int64(1737000000),
		"end_time": int64(1737100000), "live_addr": "rtmp://addr",
		"teacher_id": int64(88), "appendix": `{"k":"v"}`,
		"push_config_id": int64(0), "push_url": "", "push_secret": "",
		"replay_key": "replay.m3u8", "is_deleted": int64(0),
		"like_count": int64(3), "like_push": int64(1),
		"create_at": "2026-01-15 10:30:00", "update_at": "2026-03-01 12:00:00",
		"create_by": int64(1001), "update_by": int64(1002),
		"coupon_id": int64(0), "source_duration_ms": int64(0),
		"play_mode": int64(1), "source_video_key": "", "source_video_name": "",
		"source_type": int64(0), "source_live_id": int64(0),
		"replay_interaction": int64(1), "replay_comment": int64(1),
		"replay_coupon": int64(1), "cst_list_show": int64(-1),
		"replay_quick_comment": int64(1), "replay_like": int64(1),
	}
}

// driftTypes 按（可能含漂移列的）列序构造行像类型字节序列。
func driftTypes(cols []model.Column) []byte {
	types := make([]byte, len(cols))
	for i := range cols {
		switch columnFamily(&cols[i]) {
		case famInt:
			types[i] = 8 // bigint（族内具体码位不影响比对）
		case famDecimal:
			types[i] = 246
		case famFloat:
			types[i] = 4
		case famDouble:
			types[i] = 5
		case famYear:
			types[i] = 13
		case famDate:
			types[i] = 10
		case famTime:
			types[i] = 19
		case famDatetime:
			types[i] = 12
		case famString:
			types[i] = 253
		case famBytes:
			types[i] = 252
		case famJSON:
			types[i] = 245
		case famBit:
			types[i] = 16
		default:
			types[i] = 255
		}
	}
	return types
}

// insertCol 在 stale 列序的 at 位插入漂移列，返回新列序与插入位。
func insertCol(cols []model.Column, at int, col model.Column) ([]model.Column, int) {
	out := make([]model.Column, 0, len(cols)+1)
	out = append(out, cols[:at]...)
	out = append(out, col)
	out = append(out, cols[at:]...)
	return out, at
}

func liveRow(t *testing.T, meta *model.TableMeta) []any {
	t.Helper()
	vals := liveRowValues()
	row := make([]any, 0, len(meta.Columns))
	for i := range meta.Columns {
		v, ok := vals[meta.Columns[i].Name]
		if !ok {
			t.Fatalf("fixture 缺列值: %s", meta.Columns[i].Name)
		}
		row = append(row, v)
	}
	return row
}

// ① 原事故形态一：NOT NULL DEFAULT ” 新列插在 update_at 与 create_by 之间
// （行像比缓存多一列）。守卫重对齐后 create_by 取回真值——不再造 NULL；
// update_by/coupon_id 不再静默错拿邻列值。
func TestDriftGuard_MidAddRowsNewerRealigned(t *testing.T) {
	stale := liveStaleMeta()
	raw := liveRow(t, stale)

	driftedCols, k := insertCol(stale.Columns, 30, // update_at(idx 29) 之后
		model.Column{Name: "remark", Type: model.TypeVarchar, RawType: "varchar(64)"})
	drifted := append([]any{}, raw[:k]...)
	drifted = append(drifted, "") // remark 默认值
	drifted = append(drifted, raw[k:]...)
	types := driftTypes(driftedCols)

	tr := New(Options{})
	ev, err := tr.Row(RowInput{
		Meta: stale, Type: model.EventInsert, EventID: "repro:1",
		After: drifted, RowTypes: types,
	})
	if err != nil {
		t.Fatalf("重对齐不应失败: %v", err)
	}
	if v := ev.After["create_by"]; v != int64(1001) {
		t.Fatalf("create_by 应取回真值 1001（原事故此处被造为 NULL→1048），实际 %#v", v)
	}
	if v := ev.After["update_by"]; v != int64(1002) {
		t.Fatalf("update_by 应为真值 1002（原事故静默错拿 1001），实际 %#v", v)
	}
	if v := ev.After["coupon_id"]; v != int64(0) {
		t.Fatalf("coupon_id 应为真值 0（原事故静默错拿 1002），实际 %#v", v)
	}
	if v := ev.After["update_at"]; v != "2026-03-01 12:00:00" {
		t.Fatalf("update_at 应为真值，实际 %#v", v)
	}
}

// ② 原事故形态二：可空新列插在 like_push 与 create_at 之间，行像携带 nil。
// 守卫剔除 nil 漂移值，create_at 取回真值——不再被造为 NULL→1048。
func TestDriftGuard_NullableMidAddRealigned(t *testing.T) {
	stale := liveStaleMeta()
	raw := liveRow(t, stale)

	driftedCols, k := insertCol(stale.Columns, 28, // like_push(idx 27) 之后
		model.Column{Name: "ext", Type: model.TypeVarchar, Nullable: true})
	drifted := append([]any{}, raw[:k]...)
	drifted = append(drifted, nil) // 加列后写入的行该列为 NULL
	drifted = append(drifted, raw[k:]...)

	tr := New(Options{})
	ev, err := tr.Row(RowInput{
		Meta: stale, Type: model.EventInsert, EventID: "repro:2",
		After: drifted, RowTypes: driftTypes(driftedCols),
	})
	if err != nil {
		t.Fatalf("重对齐不应失败: %v", err)
	}
	if v := ev.After["create_at"]; v != "2026-01-15 10:30:00" {
		t.Fatalf("create_at 应取回真值（原事故此处被造为 NULL→1048），实际 %#v", v)
	}
	if v := ev.After["create_by"]; v != int64(1001) {
		t.Fatalf("create_by 应为真值 1001，实际 %#v", v)
	}
}

// ③ 反方向（位点回拨重放窗口）：缓存多一个中位新列（tinyint DEFAULT '1'），
// 行像是 DDL 前的旧行。重对齐后新列按默认值补值（= 源端 ALTER 后旧行的实际
// 读值），其余列取真值——2026-11-28 补值语义从中位漂移同样生效。
func TestDriftGuard_MidAddMetaNewerReplayWindow(t *testing.T) {
	stale := liveStaleMeta()
	raw := liveRow(t, stale)

	newCols, _ := insertCol(stale.Columns, 28, // like_push 之后
		model.Column{Name: "x", Type: model.TypeTinyint, HasDefault: true, Default: "1"})
	newMeta := *stale
	newMeta.Columns = newCols
	types := driftTypes(stale.Columns) // 旧行像 = 旧列序类型

	tr := New(Options{})
	ev, err := tr.Row(RowInput{
		Meta: &newMeta, Type: model.EventInsert, EventID: "repro:3",
		After: raw, RowTypes: types,
	})
	if err != nil {
		t.Fatalf("重对齐不应失败: %v", err)
	}
	if v := ev.After["x"]; v != int64(1) {
		t.Fatalf("漂移列 x 应按默认值补值 1，实际 %#v", v)
	}
	if v := ev.After["create_at"]; v != "2026-01-15 10:30:00" {
		t.Fatalf("create_at 应为真值，实际 %#v", v)
	}
	if v := ev.After["create_by"]; v != int64(1001) {
		t.Fatalf("create_by 应为真值 1001，实际 %#v", v)
	}
	if v := ev.After["replay_like"]; v != int64(1) {
		t.Fatalf("尾列 replay_like 应为真值（重对齐后不再被补值顶替），实际 %#v", v)
	}
}

// ④ 尾部加列（前缀全匹配）保持 2026-11-28 语义：尾部缺列补值、重放自愈。
func TestDriftGuard_TailAddBackfillUnchanged(t *testing.T) {
	stale := liveStaleMeta()
	raw := liveRow(t, stale)

	newCols := append(append([]model.Column{}, stale.Columns...),
		model.Column{Name: "flag", Type: model.TypeTinyint, HasDefault: true, Default: "1"})
	newMeta := *stale
	newMeta.Columns = newCols

	tr := New(Options{})
	ev, err := tr.Row(RowInput{
		Meta: &newMeta, Type: model.EventInsert, EventID: "repro:4",
		After: raw, RowTypes: driftTypes(stale.Columns),
	})
	if err != nil {
		t.Fatalf("不应失败: %v", err)
	}
	if v := ev.After["flag"]; v != int64(1) {
		t.Fatalf("尾部新列应补默认值 1，实际 %#v", v)
	}
	if v := ev.After["create_by"]; v != int64(1001) {
		t.Fatalf("create_by 应为真值，实际 %#v", v)
	}
}

// ⑤ 多处漂移（两簇插入）无法安全重对齐 → 显式拦停（PAUSED），绝不静默 zip。
func TestDriftGuard_UnverifiableDriftPauses(t *testing.T) {
	stale := liveStaleMeta()
	raw := liveRow(t, stale)

	// 两簇漂移：varchar 插在 idx 5、datetime 插在 idx 25。
	cols1, _ := insertCol(stale.Columns, 5,
		model.Column{Name: "a", Type: model.TypeVarchar})
	cols2, _ := insertCol(cols1, 26,
		model.Column{Name: "b", Type: model.TypeDatetime})
	drifted := append([]any{}, raw[:5]...)
	drifted = append(drifted, "")
	drifted = append(drifted, raw[5:26]...)
	drifted = append(drifted, nil)
	drifted = append(drifted, raw[26:]...)

	tr := New(Options{})
	_, err := tr.Row(RowInput{
		Meta: stale, Type: model.EventInsert, EventID: "repro:5",
		After: drifted, RowTypes: driftTypes(cols2),
	})
	var ce *ConvertError
	if !errors.As(err, &ce) || ce.Reason != ReasonSchemaDrift || !ce.IsFailEvent() {
		t.Fatalf("不可验证漂移应拦停 schema_drift_unverifiable（fail_event），实际 err=%v", err)
	}
}

// ⑥ 等长 + 族不匹配（类型变更间隙行）：保留 zip 走容错转换（2026-11-09
// narrowIntFloat 语义不变），不拦停。
func TestDriftGuard_EqualCountFamilyMismatchTolerated(t *testing.T) {
	stale := liveStaleMeta()
	raw := liveRow(t, stale)
	raw[6] = int64(123) // platform（varchar）位收到整型——类型变更间隙形态

	types := driftTypes(stale.Columns)
	types[6] = 8 // 该位行像实际是 bigint

	tr := New(Options{})
	ev, err := tr.Row(RowInput{
		Meta: stale, Type: model.EventInsert, EventID: "repro:6",
		After: raw, RowTypes: types,
	})
	if err != nil {
		t.Fatalf("等长族不匹配应走容错转换不拦停: %v", err)
	}
	if v := ev.After["platform"]; v != "123" {
		t.Fatalf("platform 应按 varchar 收编整型文本，实际 %#v", v)
	}
}

// ⑦ 快照路径（RowTypes=nil）保持历史语义：无守卫、多余尾列忽略。
func TestDriftGuard_SnapshotPathLegacy(t *testing.T) {
	stale := liveStaleMeta()
	raw := liveRow(t, stale)
	drifted := append(append([]any{}, raw...), "tail-extra")

	tr := New(Options{})
	ev, err := tr.Row(RowInput{
		Meta: stale, Type: model.EventInsert, EventID: "repro:7", After: drifted,
	})
	if err != nil {
		t.Fatalf("不应失败: %v", err)
	}
	if v := ev.After["create_by"]; v != int64(1001) {
		t.Fatalf("create_by 应为真值，实际 %#v", v)
	}
}

// ⑧ 类型族映射抽查（协议码位 ↔ meta 规范化类型）。
func TestBinlogFamilyMap(t *testing.T) {
	cases := []struct {
		code byte
		want string
	}{
		{1, famInt}, {2, famInt}, {3, famInt}, {8, famInt}, {9, famInt},
		{0, famDecimal}, {246, famDecimal},
		{4, famFloat}, {5, famDouble}, {13, famYear},
		{10, famDate}, {14, famDate}, {11, famTime}, {19, famTime},
		{7, famDatetime}, {12, famDatetime}, {17, famDatetime}, {18, famDatetime},
		{15, famString}, {253, famString}, {254, famString},
		{249, famBytes}, {250, famBytes}, {251, famBytes}, {252, famBytes},
		{245, famJSON}, {16, famBit}, {255, famOther},
	}
	for _, tc := range cases {
		if got := binlogFamily(tc.code); got != tc.want {
			t.Fatalf("binlogFamily(%d) = %s, want %s", tc.code, got, tc.want)
		}
	}
	metaCases := []struct {
		typ  string
		want string
	}{
		{model.TypeTinyint, famInt}, {model.TypeBigint, famInt},
		{model.TypeDecimal, famDecimal}, {model.TypeFloat, famFloat},
		{model.TypeDouble, famDouble}, {model.TypeYear, famYear},
		{model.TypeDate, famDate}, {model.TypeDatetime, famDatetime},
		{model.TypeTimestamp, famDatetime}, {model.TypeTime, famTime},
		{model.TypeChar, famString}, {model.TypeVarchar, famString},
		{model.TypeBinary, famString}, {model.TypeVarbinary, famString},
		{model.TypeEnum, famString}, {model.TypeSet, famString},
		{model.TypeText, famBytes}, {model.TypeBlob, famBytes},
		{model.TypeLongtext, famBytes}, {model.TypeJSON, famJSON},
		{model.TypeBit, famBit},
	}
	for _, tc := range metaCases {
		col := model.Column{Name: "c", Type: tc.typ}
		if got := columnFamily(&col); got != tc.want {
			t.Fatalf("columnFamily(%s) = %s, want %s", tc.typ, got, tc.want)
		}
	}
}
