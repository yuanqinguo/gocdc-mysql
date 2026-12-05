package transform

import (
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"gocdc/internal/logging"
	"gocdc/internal/metrics"
	"gocdc/internal/model"
)

// on_convert_error 策略（04 §7）。
const (
	StrategyNull      = "null"       // 置 NULL + 计数（默认）
	StrategyZero      = "zero"       // 按类别零值 + 计数
	StrategyFailEvent = "fail_event" // 整事件失败（不可重试 → PAUSED + 告警）
)

// decimal_as 形态（04 §7）。
const (
	DecimalAsString = "string" // 无损（默认）
	DecimalAsFloat  = "float"  // 兼容旧消费方，有精度风险
)

// zero_datetime_as 形态（04 §7）。
const (
	ZeroDatetimeNull   = "null"   // 置 NULL + 计数（默认）
	ZeroDatetimeString = "string" // 原样字符串透传
)

// Options 转换器选项（来自 config.Pipeline + source.timezone，装配层映射）。
type Options struct {
	Timezone       *time.Location   // source.timezone：DATETIME/TIMESTAMP 解释时区；nil = UTC
	OnConvertError string           // Strategy*；空 = null
	DecimalAs      string           // Decimal*；空 = string
	ZeroDatetimeAs string           // ZeroDatetime*；空 = null
	Metrics        *metrics.Metrics // 可 nil（单测）
	SourceID       string           // 指标 source label（多源；空 = 单源/测试）
}

// Transformer 值转换与事件构建（全量/增量共用同一实例，04 §7 补充规则）。
// 并发安全：Row 可被多 worker 同时调用。
type Transformer struct {
	opts Options

	mu       sync.Mutex
	maskers  map[model.MaskSpec]masker // 脱敏规格 → 算法实例缓存
	warnSeen map[string]bool           // 首见告警去重键（防漂移窗口/脏数据日志洪泛）
}

// New 构建转换器（选项缺省值在此统一填平）。
func New(opts Options) *Transformer {
	if opts.Timezone == nil {
		opts.Timezone = time.UTC
	}
	if opts.OnConvertError == "" {
		opts.OnConvertError = StrategyNull
	}
	if opts.DecimalAs == "" {
		opts.DecimalAs = DecimalAsString
	}
	if opts.ZeroDatetimeAs == "" {
		opts.ZeroDatetimeAs = ZeroDatetimeNull
	}
	return &Transformer{opts: opts, maskers: map[model.MaskSpec]masker{}}
}

func (t *Transformer) loc() *time.Location { return t.opts.Timezone }

// RowInput 单行事件的转换输入。
//
// Before/After 是原始列值切片，下标与 Meta.Columns 一一对应：
// 增量来自 go-mysql RowsEvent.Rows() 的一行，全量来自文本协议扫描行。
type RowInput struct {
	Meta *model.TableMeta
	Rule *model.Rule // 可 nil：无规则时全列透传、不脱敏

	Before []any // 前像原始值（UPDATE/DELETE；INSERT 为 nil）
	After  []any // 后像原始值（INSERT/UPDATE；DELETE 为 nil）

	// RowTypes 行像逐列 binlog 类型字节（RowsEvent.Table.ColumnType，MINIMAL
	// 必有）。漂移守卫输入（drift.go）：nil = 快照/未知路径，守卫跳过、
	// 保持历史 zip 语义。
	RowTypes []byte

	Type      model.EventType
	Phase     string // 空 = model.PhaseBinlog
	EventID   string
	Ts        uint64
	XID       uint64
	SourcePos model.Position
}

// Row 转换一行并构建 model.Event（05 §2.1）。
//
// 处理链：值转换 → exclude/mask → Event（10 §2 单点实现，增量全量自动一致）。
// 策略 fail_event 下任一列转换失败即返回错误（*ConvertError，且 IsFailEvent()=true）。
func (t *Transformer) Row(in RowInput) (*model.Event, error) {
	meta := in.Meta
	if meta == nil {
		return nil, &ConvertError{Reason: ReasonUnsupported, Strategy: t.opts.OnConvertError,
			Err: errNilMeta}
	}
	switch in.Type {
	case model.EventInsert:
		if in.After == nil {
			return nil, errImage("INSERT", "after")
		}
	case model.EventDelete:
		if in.Before == nil {
			return nil, errImage("DELETE", "before")
		}
	case model.EventUpdate:
		if in.Before == nil || in.After == nil {
			return nil, errImage("UPDATE", "before+after")
		}
	default:
		return nil, errImage(string(in.Type), "行事件类型")
	}

	// 列名 → 脱敏规格（主键列豁免：红线 10 §4，配置校验拦截在先，此处防御）
	rule := in.Rule
	masks := map[string]model.MaskSpec{}
	if rule != nil {
		for _, c := range meta.Columns {
			if c.IsPK {
				continue
			}
			if spec, ok := rule.MaskColumns[c.Name]; ok {
				masks[c.Name] = spec
			}
		}
	}

	var (
		before, after map[string]any
		err           error
	)
	if in.Before != nil {
		if before, err = t.image(meta, rule, masks, in.Before, in.RowTypes, in.Ts); err != nil {
			return nil, err
		}
	}
	if in.After != nil {
		if after, err = t.image(meta, rule, masks, in.After, in.RowTypes, in.Ts); err != nil {
			return nil, err
		}
	}

	// 寻址主键：真实主键优先；无主键表退回规则 order_by_column（05 §5.1 伪主键）
	pkCols := meta.PKColumns
	if len(pkCols) == 0 && rule != nil && rule.OrderByColumn != "" {
		pkCols = []string{rule.OrderByColumn}
	}
	src := after
	if src == nil {
		src = before // DELETE：从前像寻址
	}
	pk, err := t.pkMap(meta, pkCols, src)
	if err != nil {
		return nil, err
	}

	phase := in.Phase
	if phase == "" {
		phase = model.PhaseBinlog
	}
	return &model.Event{
		EventID:       in.EventID,
		Type:          in.Type,
		Phase:         phase,
		Database:      meta.Schema,
		Table:         meta.Table,
		Ts:            in.Ts,
		SourcePos:     in.SourcePos,
		XID:           in.XID,
		Pk:            pk,
		Before:        before,
		After:         after,
		Columns:       t.columnMeta(meta, rule),
		SchemaVersion: meta.Version,
	}, nil
}

// image 转换一幅像（before/after）为列名→已脱敏值 map；
// exclude 列物理移除（10 §2），主键列永不被 exclude（防御性保留）。
func (t *Transformer) image(meta *model.TableMeta, rule *model.Rule,
	masks map[string]model.MaskSpec, raw []any, rowTypes []byte,
	eventTs uint64) (map[string]any, error) {
	out := make(map[string]any, len(meta.Columns))
	// 漂移守卫（2026-12-04 生产 1048 事故根治）：行像先按 TABLE_MAP 类型族
	// 对齐到缓存列位——可定位的中位漂移自动重对齐（漂移列补值/丢弃），不可
	// 验证的漂移显式拦停（ReasonSchemaDrift → PAUSED），绝不静默 zip。
	al, aerr := alignRow(meta, raw, rowTypes)
	if aerr != nil {
		return nil, aerr
	}
	if al.realigned {
		t.noteRealign(meta)
	}
	for _, i := range al.familyMismatches {
		t.countError(meta, meta.Columns[i].Name, "family_mismatch")
	}
	if al.extraDropped > 0 {
		// 行像比 schema 新（skip 语义 / 重放中结构漂移竞态）：多余列忽略 + 计数。
		t.countError(meta, "<extra>", t.opts.OnConvertError)
	}
	for i := range meta.Columns {
		col := &meta.Columns[i]
		if !al.present[i] {
			// 该列无行像值——两类场景：
			// ① 位点回拨重放窗口 / 中位加列重对齐：漂移列或缺失尾列（时间机器
			//    问题——DDL 早已 Settled，结构无法回退）；
			// ② 漂移竞态。补值优先级见 backfill（2026-11-28：列默认值优先，
			//    修复跨 ADD COLUMN 重放的 1048）；fail_event 策略保持上抛
			//    （红线=绝不静默——计数告警必发生；无条件 fatal 会让回拨
			//    重放在第一个已放行的 ADD COLUMN 处死锁、只能 restock 解）。
			v, ferr := t.backfill(meta, col, len(raw), eventTs)
			if ferr != nil {
				return nil, ferr
			}
			if isExcluded(rule, col.Name) {
				continue
			}
			if v != nil {
				if spec, ok := masks[col.Name]; ok {
					// 脱敏红线（10 §4）：补值不豁免——默认值文本可能敏感
					// （如手机号形态的列默认值）
					m, merr := t.maskerFor(spec)
					if merr != nil {
						return nil, &ConvertError{
							Schema: meta.Schema, Table: meta.Table, Column: col.Name,
							Category: category(col), Reason: ReasonUnsupported,
							Strategy: t.opts.OnConvertError, Err: merr,
						}
					}
					v = m.Apply(v)
				}
			}
			out[col.Name] = v
			continue
		}
		if isExcluded(rule, col.Name) {
			continue
		}
		v, err := t.convertValue(meta, col, al.vals[i])
		if err != nil {
			return nil, err
		}
		if spec, ok := masks[col.Name]; ok {
			m, err := t.maskerFor(spec)
			if err != nil {
				return nil, &ConvertError{
					Schema: meta.Schema, Table: meta.Table, Column: col.Name,
					Category: category(col), Reason: ReasonUnsupported,
					Strategy: t.opts.OnConvertError, Err: err,
				}
			}
			v = m.Apply(v)
		}
		out[col.Name] = v
	}
	return out, nil
}

// noteRealign 中位漂移重对齐告警：每次计数（指标全量口径）+ 每表首见打
// warn（漂移窗口内可能连续多行，避免日志洪泛）。
func (t *Transformer) noteRealign(meta *model.TableMeta) {
	t.countError(meta, "<realigned>", "realigned")
	t.warnOnce("realign:"+meta.Schema+"."+meta.Table,
		"行像与缓存结构漂移：已按类型族自动重对齐（中位加/删列；漂移列按默认值补齐或丢弃）——请核对该表 DDL 时间线与结构缓存同步（RUNBOOK §5-4）",
		zap.String("db", meta.Schema), zap.String("table", meta.Table))
}

// warnOnce 每键首见 warn（指标口径全量计数，日志口径每键一次——防脏数据
// /漂移窗口逐行洪泛）。
func (t *Transformer) warnOnce(key, msg string, fields ...zap.Field) {
	t.mu.Lock()
	if t.warnSeen == nil {
		t.warnSeen = map[string]bool{}
	}
	first := !t.warnSeen[key]
	t.warnSeen[key] = true
	t.mu.Unlock()
	if first {
		logging.L().Warn(msg, fields...)
	}
}

// actionDefault 补值指标 action 标签（gocdc_convert_errors_total 的 action 维度；
// 与策略名并列，与 zero_date 同类）：缺失尾列按「列默认值/隐式默认」补齐。
const actionDefault = "default"

// backfill 短行缺失列补值（2026-11-28：修复位点回拨重放窗口跨 ADD COLUMN 的
// Error 1048——NOT NULL 列原补 NULL 显式绑参，目标端必拒写）。
//
// 补值优先级：
//  1. fail_event 策略 → 上抛（ADV-13 既定红线：显式选择者不静默降级）；
//  2. 列显式默认值（HasDefault）→ columnDefault 解析 + convertValue 按列类别
//     收敛（输出类型契约与正常转换一致）；CURRENT_TIMESTAMP 用事件 Ts 还原；
//  3. NOT NULL 无显式默认 → 类别零值（= MySQL 隐式默认，即源端 ALTER 后
//     历史行的实际读值——补 NULL 不是合法候选，零值才是源端真相）；
//  4. 其余（可空无默认）→ on_convert_error 策略（null→nil / zero→类别零值）。
//
// 计数告警必发生（红线=绝不静默）：2/3 命中记 action=default；4 走
// t.fail 记策略名。默认值解析失败时 2→3→4 逐级兜底（见 columnDefault）。
func (t *Transformer) backfill(meta *model.TableMeta, col *model.Column, have int, eventTs uint64) (any, error) {
	if t.opts.OnConvertError == StrategyFailEvent {
		return t.fail(meta, col, category(col), ReasonColumnCount,
			errColumnCount(have, len(meta.Columns)))
	}
	if raw, ok := t.columnDefault(col, eventTs); ok {
		// convertValue 输出类型契约与正常转换一致（int64/uint64/string/float64/
		// []byte/json.RawMessage）；null 策略下解析失败会返回 nil——raw 非 nil
		// 而 v 为 nil 即降级发生，落向隐式默认/策略兜底。
		if v, err := t.convertValue(meta, col, raw); err == nil && (raw == nil || v != nil) {
			t.countError(meta, col.Name, actionDefault)
			return v, nil
		}
	}
	if !col.Nullable {
		t.countError(meta, col.Name, actionDefault)
		return zeroValue(category(col)), nil
	}
	return t.fail(meta, col, category(col), ReasonColumnCount,
		errColumnCount(have, len(meta.Columns)))
}

// columnDefault 解析列默认值为补值输入（false = 无可安全解析的默认值，逐级兜底）。
//
// information_schema.COLUMN_DEFAULT 原文形态（裸字面量形态经 2026-11-16 review
// 二轮-1 对真库确证）：裸字面量（数值/字符串/日期时间）、CURRENT_TIMESTAMP[(fsp)]
// /NOW[(fsp)]、b'01'（bit）、带引号字面量（部分版本/表达式字面量形态）、NULL 文本
// （防御：该形态通常以 SQL NULL 交付即 HasDefault=false）。
//
// 表达式默认（DEFAULT (expr)，8.0.13+）拒绝解析（括号包裹形态或日期/数值类别
// 解析不过）→ 兜底，绝不把表达式文本当数据透传。
func (t *Transformer) columnDefault(col *model.Column, eventTs uint64) (any, bool) {
	if !col.HasDefault {
		return nil, false
	}
	d := strings.TrimSpace(col.Default)
	if strings.EqualFold(d, "NULL") {
		return nil, true // 显式 DEFAULT NULL：补值即 NULL（可空列专属，NOT NULL 声明不出此形态）
	}
	if s, ok := unquoteLiteral(d); ok {
		d = s // 带引号形态先去引号，与裸字面量同路
	}
	switch category(col) {
	case catDatetime, catTimestamp:
		if s, ok := currentTimestampDefault(d, eventTs, t.loc()); ok {
			return s, true
		}
		if !validDatetimeLiteral(d) {
			return nil, false
		}
	case catDate:
		if !validDateLiteral(d) {
			return nil, false
		}
	case catTime:
		if !validTimeLiteral(d) {
			return nil, false
		}
	case catBit:
		if v, ok := bitDefault(d); ok {
			return v, true
		}
		return nil, false
	default:
		// 字符/枚举/set/json/二进制/数值类别：裸字面量交给 convertValue 按类别
		// 收敛校验（数值类别解析失败自然兜底）；括号包裹形态判表达式拒绝。
		if isExpressionText(d) {
			return nil, false
		}
	}
	return d, true
}

// currentTimestampDefault CURRENT_TIMESTAMP/NOW[(fsp)]（大小写不敏感）→ 事件 Ts
// 按源时区格式化。用事件 Ts 而非重放时刻：补值确定性（同一事件重放补同一值，
// 幂等不被重放时刻污染）+ 语义忠实（该默认=行写入时刻）。
func currentTimestampDefault(d string, eventTs uint64, loc *time.Location) (string, bool) {
	s := strings.ToLower(d)
	if i := strings.IndexByte(s, '('); i >= 0 {
		s = s[:i]
	}
	if s = strings.TrimSpace(s); s != "current_timestamp" && s != "now" {
		return "", false
	}
	return time.Unix(int64(eventTs), 0).In(loc).Format(mysqlTimeFormat), true
}

// bitDefault b'0101' 形态的 BIT 默认值 → uint64（convertValue 的 bit 类别接受 uint64 直传）。
func bitDefault(d string) (uint64, bool) {
	if len(d) < 3 || d[0] != 'b' && d[0] != 'B' || d[1] != '\'' || d[len(d)-1] != '\'' {
		return 0, false
	}
	digits := d[2 : len(d)-1]
	var out uint64
	for i := 0; i < len(digits); i++ {
		if c := digits[i]; c == '0' || c == '1' {
			if out>>63 != 0 { // 超 64 位：形态外（BIT 上限 64），走兜底
				return 0, false
			}
			out = out<<1 | uint64(c-'0')
			continue
		}
		return 0, false
	}
	return out, true
}

// unquoteLiteral 带引号字面量形态 'it”s' → it's（” 为转义单引号，与
// normalize.parseQuotedList 同规则）。
func unquoteLiteral(d string) (string, bool) {
	if len(d) < 2 || d[0] != '\'' || d[len(d)-1] != '\'' {
		return "", false
	}
	return strings.ReplaceAll(d[1:len(d)-1], "''", "'"), true
}

// isExpressionText 括号包裹形态 = 表达式默认（DEFAULT (expr)）：拒绝解析走兜底。
// 字面量误伤面 = 首尾恰为括号的字面量文本（罕见，兜底为隐式默认/策略处置并计数）。
func isExpressionText(d string) bool {
	return len(d) >= 2 && d[0] == '(' && d[len(d)-1] == ')'
}

// validDatetimeLiteral DATETIME/TIMESTAMP 字面量形态（日期可单独成立，秒/分数秒可省；
// 零日期解析失败 → 兜底 → 类别零值恰好同值）。表达式文本必不过 → 兜底。
func validDatetimeLiteral(d string) bool {
	for _, layout := range []string{mysqlTimeFracFmt, mysqlTimeFormat, "2006-01-02 15:04", mysqlDateFormat} {
		if _, err := time.Parse(layout, d); err == nil {
			return true
		}
	}
	return false
}

// validDateLiteral DATE 字面量形态（零日期解析失败 → 兜底 → 类别零值同值）。
func validDateLiteral(d string) bool {
	_, err := time.Parse(mysqlDateFormat, d)
	return err == nil
}

// validTimeLiteral TIME 字面量形态：[-]h…:mm:ss（小时可 >24 可负，MySQL TIME 语义）。
func validTimeLiteral(d string) bool {
	s := strings.TrimPrefix(d, "-")
	parts := strings.Split(s, ":")
	if len(parts) != 3 {
		return false
	}
	for i, p := range parts {
		if p == "" {
			return false
		}
		for j := 0; j < len(p); j++ {
			if p[j] < '0' || p[j] > '9' {
				return false
			}
		}
		if i == 0 && len(p) > 3 { // 小时段上限 838（3 位）；形态外走兜底
			return false
		}
	}
	return true
}

// pkMap 提取主键列→值（脱敏前的转换值，禁脱敏禁排除，05 §2.1/10 §4）。
func (t *Transformer) pkMap(meta *model.TableMeta, pkCols []string, src map[string]any) (map[string]any, error) {
	if len(pkCols) == 0 {
		return nil, &ConvertError{
			Schema: meta.Schema, Table: meta.Table,
			Reason: ReasonUnsupported, Strategy: t.opts.OnConvertError,
			Err: errNoPK,
		}
	}
	pk := make(map[string]any, len(pkCols))
	for _, name := range pkCols {
		col, _ := meta.ColumnByName(name)
		if col == nil {
			return nil, &ConvertError{
				Schema: meta.Schema, Table: meta.Table, Column: name,
				Reason: ReasonUnsupported, Strategy: t.opts.OnConvertError,
				Err: errPKColumn,
			}
		}
		v, ok := src[name]
		if !ok || v == nil {
			// 主键值缺失/NULL：无法寻址，必须上抛（DELETE 无前像主键即数据异常）
			return nil, &ConvertError{
				Schema: meta.Schema, Table: meta.Table, Column: name,
				Category: category(col), Reason: ReasonUnsupported,
				Strategy: t.opts.OnConvertError, Err: errPKNil,
			}
		}
		pk[name] = v
	}
	return pk, nil
}

// columnMeta 构建列元信息 map（消息 columns 字段；exclude 列不出现，
// mask 列标注算法，decimal 标注标度与 as_string）。
func (t *Transformer) columnMeta(meta *model.TableMeta, rule *model.Rule) map[string]model.ColumnMeta {
	out := make(map[string]model.ColumnMeta, len(meta.Columns))
	for i := range meta.Columns {
		col := &meta.Columns[i]
		if isExcluded(rule, col.Name) {
			continue
		}
		cm := model.ColumnMeta{Type: col.Type, Precision: col.Precision, Scale: col.Scale}
		if col.Type == model.TypeDecimal && t.opts.DecimalAs == DecimalAsString {
			cm.AsString = true
		}
		if rule != nil && !col.IsPK { // 主键永不脱敏（红线）；防御性双保险
			if spec, ok := rule.MaskColumns[col.Name]; ok {
				cm.Masked = spec.Type
			}
		}
		out[col.Name] = cm
	}
	return out
}

// maskerFor 取（带缓存的）脱敏算法实例。MaskSpec 为可比结构，可作 map key。
func (t *Transformer) maskerFor(spec model.MaskSpec) (masker, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if m, ok := t.maskers[spec]; ok {
		return m, nil
	}
	m, err := buildMasker(spec)
	if err != nil {
		return nil, err
	}
	t.maskers[spec] = m
	return m, nil
}

// countError 转换异常计数（11 §1 gocdc_convert_errors_total{db,table,column,action}）。
func (t *Transformer) countError(meta *model.TableMeta, column, action string) {
	if t.opts.Metrics == nil {
		return
	}
	t.opts.Metrics.ConvertErrors.WithLabelValues(t.opts.SourceID, meta.Schema, meta.Table, column, action).Inc()
}

func isExcluded(rule *model.Rule, col string) bool {
	if rule == nil {
		return false
	}
	for _, c := range rule.ExcludeColumns {
		if c == col {
			return true
		}
	}
	return false
}

// Redactor 日志脱敏视图（实现 logging.RowRedactor，10 §5）：
// exclude 列整列删除、mask 列替换为脱敏值；输入行必须是已转换值。
//
// rules 为编译后的规则表，key = "db.table" 小写（装配层注入）。
type Redactor struct {
	rules map[string]*model.Rule
	t     *Transformer
}

// 编译期断言：Redactor 满足日志层接口。
var _ logging.RowRedactor = (*Redactor)(nil)

func NewRedactor(rules map[string]*model.Rule) *Redactor {
	return &Redactor{rules: rules, t: New(Options{})}
}

func (r *Redactor) Redact(schema, table string, row map[string]any) map[string]any {
	if row == nil {
		return nil
	}
	rule := r.rules[schema+"."+table]
	if rule == nil {
		return row
	}
	out := make(map[string]any, len(row))
	for col, v := range row {
		if isExcluded(rule, col) {
			continue
		}
		if spec, ok := rule.MaskColumns[col]; ok {
			m, err := r.t.maskerFor(spec)
			if err != nil {
				// 算法不可用：宁可整列不打（漏列可察觉），不可漏脱敏（10 §5）
				continue
			}
			v = m.Apply(v)
		}
		out[col] = v
	}
	return out
}
