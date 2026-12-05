package transform

import (
	"fmt"

	"gocdc/internal/model"
)

// 行像 × 缓存结构漂移守卫（2026-12-04 生产 1048 事故根治）。
//
// 背景：binlog_row_metadata=MINIMAL 下行像无列名，transform 只能按位置
// zip（meta.Columns[i] ← raw[i]）。源端 DDL 中位加列而缓存结构未随之刷新
// 时，插入点之后整体错位一格：类型兼容的列静默写错值；类型不兼容的列
// 转换失败 → on_convert_error=null → 管线自己造出 NULL → 目标端 NOT NULL
// 约束 1048（edu.boat.merge.live create_at/create_by 实证，RUNBOOK §5-4）。
//
// 守卫：每个 RowsEvent 携带其 TABLE_MAP 的逐列类型字节（replication.
// TableMapEvent.ColumnType，MINIMAL 下必有）。按「类型族」与缓存 meta 逐列
// 比对，可定位的漂移（中位加/删列簇）自动重对齐——剔除漂移列、其余列按位
// 复位，并全列复验类型族匹配；不可验证的漂移显式拦停（ReasonSchemaDrift，
// IsFailEvent=true → 管线 PAUSED），绝不静默 zip。
//
// 已知残余（文档化）：同类型族内的换序/移位（如 int↔bigint 互换、int 列
// 插进整型连片区）类型指纹相同，守卫不可见——彻底关闭需源库
// binlog_row_metadata=FULL 按列名对齐。

// binlog 类型族（协议列类型字节 → 比对用粗粒度族）。
//
// 族内差异（tinyint↔bigint、varchar(32)↔varchar(64)、text 长度档位）放行：
// 值域变化由 convertValue 的兼容转换（narrowIntFloat 等，2026-11-09）接管；
// 族间差异才视为漂移信号。
const (
	famInt      = "int"      // 1 tinyint 2 smallint 3 int 8 bigint 9 int24
	famDecimal  = "decimal"  // 0 decimal 246 newdecimal
	famFloat    = "float"    // 4
	famDouble   = "double"   // 5
	famYear     = "year"     // 13
	famDate     = "date"     // 10 date 14 newdate
	famTime     = "time"     // 11 time 19 time2
	famDatetime = "datetime" // 7 timestamp 12 datetime 17 timestamp2 18 datetime2
	famString   = "string"   // 15 varchar 253 varstring 254 string(char/binary/enum/set)
	famBytes    = "bytes"    // 249 tinyblob 250 blob 251 mediumblob 252 longblob（含 text 家族）
	famJSON     = "json"     // 245
	famBit      = "bit"      // 16
	famOther    = "other"    // 255 geometry 等；仅与 other 匹配（不误拦生僻类型）
)

// binlogFamily 协议类型字节 → 类型族。
func binlogFamily(code byte) string {
	switch code {
	case 1, 2, 3, 8, 9:
		return famInt
	case 0, 246:
		return famDecimal
	case 4:
		return famFloat
	case 5:
		return famDouble
	case 13:
		return famYear
	case 10, 14:
		return famDate
	case 11, 19:
		return famTime
	case 7, 12, 17, 18:
		return famDatetime
	case 15, 253, 254:
		return famString
	case 249, 250, 251, 252:
		return famBytes
	case 245:
		return famJSON
	case 16:
		return famBit
	default:
		return famOther
	}
}

// columnFamily 缓存 meta 列（information_schema 规范化类型名）→ 类型族。
// enum/set 在 binlog 中以 STRING(254) 交付、binary 家族同理归 string；
// text 家族以 BLOB 族字节交付归 bytes。
func columnFamily(col *model.Column) string {
	switch col.Type {
	case model.TypeTinyint, model.TypeSmallint, model.TypeMediumint,
		model.TypeInt, model.TypeBigint:
		return famInt
	case model.TypeDecimal:
		return famDecimal
	case model.TypeFloat:
		return famFloat
	case model.TypeDouble:
		return famDouble
	case model.TypeYear:
		return famYear
	case model.TypeDate:
		return famDate
	case model.TypeTime:
		return famTime
	case model.TypeDatetime, model.TypeTimestamp:
		return famDatetime
	case model.TypeChar, model.TypeVarchar, model.TypeBinary,
		model.TypeVarbinary, model.TypeEnum, model.TypeSet:
		return famString
	case model.TypeTinytext, model.TypeText, model.TypeMediumtext,
		model.TypeLongtext, model.TypeTinyblob, model.TypeBlob,
		model.TypeMediumblob, model.TypeLongblob:
		return famBytes
	case model.TypeJSON:
		return famJSON
	case model.TypeBit:
		return famBit
	default:
		return famOther
	}
}

// alignResult 行像对齐结果。
type alignResult struct {
	vals    []any  // 与 meta.Columns 对齐的值；present[i]=false 时 vals[i] 无意义
	present []bool // meta 列是否有行像值（false = 漂移剔除列/缺失列，走补值）
	// realigned 发生了中位漂移重对齐（剔除 raw[k:k+d] 或 meta[k:k+d] 漂移列）
	realigned bool
	// extraDropped 前缀全匹配时尾部多余的行像值数（skip 语义：丢弃并计数）
	extraDropped int
	// familyMismatches 等长 zip 下类型族不匹配的 meta 列下标（保留 zip 走
	// 容错转换，计数可见；不拦停——值域兼容由 convertValue 接管）
	familyMismatches []int
}

// alignRow 将行像 raw 对齐到 meta 列位（漂移守卫核心）。
//
// rowTypes 为空 = 快照/未知路径（历史语义：多余尾列忽略、短列尾部补值，
// 不设防——文本协议按列名取值无漂移面）。守卫路径分四档：
//
//	等长 + 全匹配            → 原样 zip（热路径零分配）
//	等长 + 有族不匹配        → 保留 zip + 计 family_mismatch（11-09 容错语义）
//	变长 + 前缀全匹配        → 尾部加列（多=丢弃 / 缺=尾部补值），历史语义不变
//	变长 + 首个不匹配在 k    → 单簇漂移假设：剔除 k 起的 d 列后按位复位，
//	                          全列复验匹配才放行（realigned）；否则拦停
//
// 首个不匹配位 k 与长度差 d 唯一确定重对齐方式，且复验覆盖 k 之后的全部
// 列位——错误的重对齐假设必然在复验处暴露，退化为显式拦停而非错值放行。
func alignRow(meta *model.TableMeta, raw []any, rowTypes []byte) (alignResult, error) {
	n := len(meta.Columns)
	if len(rowTypes) == 0 || len(rowTypes) != len(raw) {
		// 快照路径 / 类型序列缺失或与行像不符（含生成列表等罕见形态——
		// 行像与 TABLE_MAP 列数不一致时守卫失去比对基准，防御回退历史语义）
		present := make([]bool, n)
		for i := 0; i < n && i < len(raw); i++ {
			present[i] = true
		}
		extra := 0
		if len(raw) > n {
			extra = len(raw) - n
		}
		return alignResult{vals: raw, present: present, extraDropped: extra}, nil
	}

	m := len(raw)
	rFam := make([]string, m)
	for i, c := range rowTypes {
		rFam[i] = binlogFamily(c)
	}
	mFam := make([]string, n)
	for i := range meta.Columns {
		mFam[i] = columnFamily(&meta.Columns[i])
	}

	// firstMismatch 首个族不匹配位（比对范围 min(n, m)）。
	k := -1
	for i := 0; i < n && i < m; i++ {
		if mFam[i] != rFam[i] {
			k = i
			break
		}
	}

	switch {
	case m == n:
		if k < 0 {
			return alignResult{vals: raw, present: allTrue(n)}, nil
		}
		// 等长族不匹配：等长 zip 的位次未变，值域兼容交由 convertValue
		// （2026-11-09 narrowIntFloat 语义），逐列计数可见即可。
		mis := make([]int, 0, 4)
		for i := k; i < n; i++ {
			if mFam[i] != rFam[i] {
				mis = append(mis, i)
			}
		}
		return alignResult{vals: raw, present: allTrue(n), familyMismatches: mis}, nil

	case m > n:
		if k < 0 {
			// 前缀全匹配：多余值在尾部（skip 后加列/位序未变的加列）→ 丢弃
			return alignResult{vals: raw[:n:n], present: allTrue(n),
				extraDropped: m - n}, nil
		}
		// 漂移假设：raw[k : k+d] 为插入列簇，meta[j] ← raw[j+d]（j ≥ k）。
		d := m - n
		for j := k; j < n; j++ {
			if mFam[j] != rFam[j+d] {
				return alignResult{}, errDrift(meta, k, d, mFam[j], rFam[j+d])
			}
		}
		vals := make([]any, 0, n)
		vals = append(vals, raw[:k]...)
		vals = append(vals, raw[k+d:]...)
		return alignResult{vals: vals, present: allTrue(n), realigned: true}, nil

	default: // m < n
		if k < 0 {
			// 前缀全匹配：尾部缺列（位点回拨跨尾部 ADD COLUMN）→ 补值
			present := make([]bool, n)
			for i := 0; i < m; i++ {
				present[i] = true
			}
			return alignResult{vals: raw, present: present}, nil
		}
		// 漂移假设：meta[k : k+d] 为缓存多出的插入列簇，meta[j+d] ← raw[j]。
		d := n - m
		for j := k; j < m; j++ {
			if mFam[j+d] != rFam[j] {
				return alignResult{}, errDrift(meta, k, d, mFam[j+d], rFam[j])
			}
		}
		vals := make([]any, n)
		present := make([]bool, n)
		for j := 0; j < k; j++ {
			vals[j], present[j] = raw[j], true
		}
		// [k, k+d) = 缓存多出的漂移列：无行像值 → 补值（列默认值语义 =
		// 源端 ALTER 后旧行的实际读值）
		for j := k; j < m; j++ {
			vals[j+d], present[j+d] = raw[j], true
		}
		return alignResult{vals: vals, present: present, realigned: true}, nil
	}
}

// errDrift 不可验证的漂移：显式拦停（fail_event 语义 → 管线 PAUSED）。
// 绝不回退到静默 zip——错位写坏的数据比暂停贵得多。
func errDrift(meta *model.TableMeta, k, d int, want, got string) error {
	return &ConvertError{
		Schema: meta.Schema, Table: meta.Table,
		Reason:   ReasonSchemaDrift,
		Strategy: StrategyFailEvent,
		Err: fmt.Errorf("行像与缓存结构在列位 %d 漂移 %d 列且无法安全重对齐（该位期望族 %s、重对齐后实际族 %s）——多为多条中位 DDL 叠加或结构缓存失步，请核对该表 DDL 时间线并按 RUNBOOK §5-4 处置",
			k, d, want, got),
	}
}

func allTrue(n int) []bool {
	p := make([]bool, n)
	for i := range p {
		p[i] = true
	}
	return p
}
