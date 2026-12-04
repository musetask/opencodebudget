package main

import (
	"database/sql"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// statFilter 是 steps/tool_calls/collector_runs 上的附加过滤维度。
// 零值表示不过滤，新增维度时只加字段，不改调用方语义。
type statFilter struct {
	machine string
}

// cond 返回 column = ? 条件；空过滤返回空串。
func (f statFilter) cond(column string) (string, []any) {
	if f.machine == "" {
		return "", nil
	}
	return column + " = ?", []any{f.machine}
}

// firstFilter 取第一个过滤条件，供 variadic 参数使用（最多一个）。
func firstFilter(filters []statFilter) statFilter {
	if len(filters) == 0 {
		return statFilter{}
	}
	return filters[0]
}

// Percentile 用 nearest-rank 法。空样本返回 -1，调用方打印为 "-"。
func Percentile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return -1
	}
	cp := append([]float64(nil), sorted...)
	sort.Float64s(cp)
	if q <= 0 {
		return cp[0]
	}
	if q >= 1 {
		return cp[len(cp)-1]
	}
	// nearest-rank: ceil(q*n) 第几个（1-based）
	rank := int(q*float64(len(cp)) + 0.999999999)
	if rank < 1 {
		rank = 1
	}
	if rank > len(cp) {
		rank = len(cp)
	}
	return cp[rank-1]
}

// num 把整数档位（毫秒或 token）打印成整数，-1（无样本）打印 "-"。
func num(v float64) string {
	if v < 0 {
		return "-"
	}
	return fmt.Sprintf("%.0f", v)
}

// ms 是 num 的耗时别名，保留原调用点的可读性。
func ms(v float64) string { return num(v) }

// ctxBucketCond 把 s|m|l 翻成 context_chars 上的 SQL 条件。
func ctxBucketCond(bucket string) (string, bool) {
	switch bucket {
	case "s":
		return `context_chars < 30000`, true
	case "m":
		return `context_chars >= 30000 AND context_chars <= 120000`, true
	case "l":
		return `context_chars > 120000`, true
	default:
		return "", false
	}
}

// trustedTokenCond 是唯一可信的单步 token 归属白名单。
//
// message 预留给 assistant message 的最终 usage，snapshot_delta 预留给可证明
// 单步归属的快照差值；当前 v3 尚不产生这两种可信记录。
// missing/ambiguous 表示无法按请求确定归属，
// 记录层会把 token 保持为 NULL；这里仍显式限定白名单，避免将来某个版本把
// 旧会话累计值被无条件当成单步原值统计。
func trustedTokenCond() string {
	return `token_quality IN ('message', 'snapshot_delta')`
}

// stepsCTE 只负责耗时窗口：先按时间窗过滤 V2+ 的完整序列（含未完成行），
// 再在过滤后的行上算 LEAD，最后外层按耗时/token 两套独立口径过滤。
//
// 时间窗必须放在 LEAD 之前：窗口外的下一步不应参与边界样本的 suspect 判定，
// 否则 [since, until) 的第一个样本会被窗口外的完成时间误判。
//
// dedupe=true 时先按 (session_id, message_id) 归并重试行：同一 message 只保留
// 一条，优先 quality='exact'，否则取最新 ts。message_id 为 NULL 的行（旧记录、
// 非 message 行）不参与归并。归并发生在 LEAD 之前，避免重试行把相邻 step 误判
// 为 suspect。
//
// token 不再在这里做“会话累计值差分”：v1/v2 的累计 token 没有任何可靠的
// 单步归属，差分只会把错位数据洗白。可信 token 必须是记录层写入的单步原值，
// 查询层直接搬运，不做二次差分。
func stepsCTE(w timeWindow, dedupe bool, filters ...statFilter) (string, []any) {
	where := "s.capture_version >= 2"
	var args []any
	if w.hasSince {
		where += " AND s.ts >= ?"
		args = append(args, w.since)
	}
	if w.hasUntil {
		where += " AND s.ts < ?"
		args = append(args, w.until)
	}
	if cond, fargs := firstFilter(filters).cond("s.machine"); cond != "" {
		where += " AND " + cond
		args = append(args, fargs...)
	}
	if !dedupe {
		return `
WITH win AS (
  SELECT s.*,
    LEAD(s.ts) OVER (PARTITION BY s.session_id, s.kind ORDER BY s.ts, s.id) AS next_ts
  FROM steps s
  WHERE ` + where + `
)
`, args
	}
	return `
WITH dedup AS (
  SELECT s.*,
    ROW_NUMBER() OVER (
      PARTITION BY s.session_id, s.message_id,
        CASE WHEN s.message_id IS NULL THEN s.id ELSE 0 END
      ORDER BY CASE WHEN s.quality = 'exact' THEN 0 ELSE 1 END, s.ts DESC, s.id DESC
    ) AS row_num
  FROM steps s
  WHERE ` + where + `
),
win AS (
  SELECT *,
    LEAD(ts) OVER (PARTITION BY session_id, kind ORDER BY ts, id) AS next_ts
  FROM dedup
  WHERE row_num = 1
)
`, args
}

// suspectExpr 标出疑似错位行：同一 session+kind 的请求边界中，本行声称的
// 完成时间晚于下一步开始时间。它只服务于耗时统计；token_quality 是独立
// 维度，suspect 行只要 token 归属可信仍然可以进入 token 统计。
const suspectExpr = `CASE
  WHEN next_ts IS NOT NULL AND total_ms IS NOT NULL AND ts + total_ms > next_ts
    THEN 1 ELSE 0 END`

// stepQueryOptions 描述库能力和查询口径，避免用一串位置参数传布尔值。
type stepQueryOptions struct {
	hasTokenQuality bool // steps.token_quality 是否存在
	hasCacheRead    bool // steps.cache_read 是否存在
	dedupe          bool // 同一 (session_id, message_id) 只保留一条
	machine         string
}

// buildStepsQuery 组装 steps 查询。耗时和 token 是两个独立入口：
//
//   - 耗时：status='completed' AND capture_version>=2 AND quality IN ('exact','bounded')
//   - token：token_quality IN ('message','snapshot_delta')，直接取单步原值
//   - cache：与 token 同一白名单，只有可信 usage 才暴露 cache_read
//
// hasTokenQuality=false 时（尚未迁移的旧库）完全不引用 token_quality 列，
// 查询仍能跑，只是 token/cache 样本为空。
func buildStepsQuery(task, provider, model, kind, bucket string, opts stepQueryOptions, w timeWindow, durations ...string) (string, []any) {
	intervalExpr, modelExpr := "CASE WHEN quality = 'bounded' THEN total_ms END", "NULL"
	if len(durations) == 2 {
		intervalExpr, modelExpr = durations[0], durations[1]
	}
	tokenOK := "0"
	tokIn := "NULL"
	tokOut := "NULL"
	cacheOK := "0"
	cacheRead := "NULL"
	tokenFilter := ""
	if opts.hasTokenQuality {
		cond := trustedTokenCond()
		tokenOK = "CASE WHEN " + cond + " THEN 1 ELSE 0 END"
		tokIn = "CASE WHEN " + cond + " THEN input_tokens END"
		tokOut = "CASE WHEN " + cond + " THEN output_tokens END"
		tokenFilter = " OR token_ok = 1"
		if opts.hasCacheRead {
			cacheOK = "CASE WHEN " + cond + " THEN 1 ELSE 0 END"
			cacheRead = "CASE WHEN " + cond + " THEN cache_read END"
		}
	}

	cte, args := stepsCTE(w, opts.dedupe)
	query := cte + `
SELECT ts, agent, kind, ` + intervalExpr + `, ttft_ms, ` + modelExpr + `, suspect, latency_ok,
  ` + tokenOK + ` AS token_ok,
  ` + tokIn + ` AS tok_in,
  ` + tokOut + ` AS tok_out,
  ` + cacheOK + ` AS cache_ok,
  ` + cacheRead + ` AS cache_read_val
FROM (
  SELECT *, ` + suspectExpr + ` AS suspect,
    CASE WHEN status = 'completed' AND quality IN ('exact', 'bounded')
      THEN 1 ELSE 0 END AS latency_ok
  FROM win
)
WHERE (latency_ok = 1` + tokenFilter + `)`
	if task != "" {
		query += ` AND agent = ?`
		args = append(args, task)
	}
	if provider != "" {
		query += ` AND provider = ?`
		args = append(args, provider)
	}
	if model != "" {
		query += ` AND model = ?`
		args = append(args, model)
	}
	if kind != "" {
		query += ` AND kind = ?`
		args = append(args, kind)
	}
	if cond, ok := ctxBucketCond(bucket); ok {
		query += ` AND ` + cond
	}
	if opts.machine != "" {
		query += ` AND machine = ?`
		args = append(args, opts.machine)
	}
	query += ` ORDER BY session_id, ts, id`
	return query, args
}

// groupAgg 是按 task+kind 聚合后的样本集合。耗时与 token 各自计数：
// n 只数未被剔除的耗时样本，tokIn/tokOut 只装可信单步 token。
type groupAgg struct {
	label      string
	bucket     string
	n          int
	dropped    int
	total      []float64
	ttft       []float64
	model      []float64
	tokIn      []float64
	tokOut     []float64
	cache      []float64
	cacheDenom []float64 // 每个 cache 样本配对的 input+cache_read
}

// aggregateSamples 把查询结果聚合成输出分组。耗时样本按 suspect 剔除；
// token 样本不受 suspect 影响，也不参与耗时计数——两套口径不互相污染。
func aggregateSamples(samples []stepSample, keepSuspect bool) ([]*groupAgg, []string) {
	return aggregateSamplesWithBucket(samples, keepSuspect, "")
}

// aggregateSamplesWithBucket 在 bucket=day|hour 时按 ts 先分桶再聚合。
// 分桶后按标签排序，保证时间序列按时间先后输出。
func aggregateSamplesWithBucket(samples []stepSample, keepSuspect bool, bucket string) ([]*groupAgg, []string) {
	groups := map[string]*groupAgg{}
	order := []string{}
	for _, s := range samples {
		label := "task=" + s.agent + " kind=" + s.kind
		b := ""
		if bucket != "" {
			b = bucketLabel(s.ts, bucket)
			label = "bucket=" + b + " " + label
		}
		a := groups[label]
		if a == nil {
			a = &groupAgg{label: label, bucket: b}
			groups[label] = a
			order = append(order, label)
		}
		if s.latencyOK {
			if s.suspect && !keepSuspect {
				a.dropped++
			} else {
				a.n++
				if s.total.Valid {
					a.total = append(a.total, s.total.Float64)
				}
				if s.ttft.Valid {
					a.ttft = append(a.ttft, s.ttft.Float64)
				}
				if s.model.Valid {
					a.model = append(a.model, s.model.Float64)
				}
			}
		}
		if s.tokenOK {
			if s.inTok.Valid {
				a.tokIn = append(a.tokIn, s.inTok.Float64)
			}
			if s.outTok.Valid {
				a.tokOut = append(a.tokOut, s.outTok.Float64)
			}
		}
		if s.cacheOK && s.cacheRead.Valid {
			a.cache = append(a.cache, s.cacheRead.Float64)
			// 分母要求 input_tokens 与 cache_read 同时可信，缺一个就不配对。
			if s.inTok.Valid {
				a.cacheDenom = append(a.cacheDenom, s.inTok.Float64+s.cacheRead.Float64)
			}
		}
	}
	out := make([]*groupAgg, 0, len(order))
	for _, label := range order {
		out = append(out, groups[label])
	}
	if bucket != "" {
		sort.SliceStable(out, func(i, j int) bool { return out[i].label < out[j].label })
	}
	return out, order
}

// cacheRatio 用窗口内总和算 cache_read/(input+cache_read)。分母为 0 时返回
// "-"，避免把“没有 cache 样本”报成 0%。
func cacheRatio(cache, denom []float64) string {
	var c, d float64
	for _, v := range cache {
		c += v
	}
	for _, v := range denom {
		d += v
	}
	if d <= 0 {
		return "-"
	}
	return fmt.Sprintf("%.1f%%", c*100/d)
}

// countSuspect 数疑似错位行，供 stats 报健康状况。窗口在 stepsCTE 内先于
// LEAD 生效，只比较窗口内相邻的 step；message 去重同样先于 LEAD，避免重试
// 行互相误判。旧库缺 message_id 时自动降级为不去重。
func countSuspect(db *sql.DB, w timeWindow, filters ...statFilter) (int, error) {
	dedupe, err := stepsSupportsMessageDedup(db)
	if err != nil {
		return 0, err
	}
	cte, args := stepsCTE(w, dedupe, filters...)
	q := cte + `
SELECT COUNT(*) FROM (
  SELECT ` + suspectExpr + ` AS suspect FROM win
  WHERE status = 'completed' AND capture_version >= 2
    AND quality IN ('exact', 'bounded')
) WHERE suspect = 1`
	var n int
	err = db.QueryRow(q, args...).Scan(&n)
	return n, err
}

// tableColumns 读表的列名。表不存在时返回空集合，调用方按“能力缺失”处理。
func tableColumns(db *sql.DB, table string) (map[string]bool, error) {
	rows, err := db.Query("PRAGMA table_info(" + table + ")")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	cols := map[string]bool{}
	for rows.Next() {
		var cid, notNull, pk int
		var name, typ string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notNull, &dflt, &pk); err != nil {
			return nil, err
		}
		cols[name] = true
	}
	return cols, rows.Err()
}

// stepsHasTokenQuality 判断库是否已迁移出 token_quality 列。
// 旧库没有该列时，查询层降级为“只报耗时”，不能直接引用不存在的列。
func stepsHasTokenQuality(db *sql.DB) (bool, error) {
	cols, err := tableColumns(db, "steps")
	if err != nil {
		return false, err
	}
	return cols["token_quality"], nil
}

// stepsSupportsMessageDedup 判断 steps 是否已有 message_id 列。旧库没有该列时
// 无法按 message 归并，调用方必须退回去重前的视图。
func stepsSupportsMessageDedup(db *sql.DB) (bool, error) {
	cols, err := tableColumns(db, "steps")
	if err != nil {
		return false, err
	}
	return cols["message_id"], nil
}

// validBucket 只接受空串、day、hour。
func validBucket(mode string) bool {
	return mode == "" || mode == "day" || mode == "hour"
}

// bucketLabel 把毫秒时间戳按 UTC 归到 day/hour 桶，与 window header 的 UTC
// 口径一致，避免同一账本在不同时区机器上输出不同桶名。
func bucketLabel(ts int64, mode string) string {
	t := time.UnixMilli(ts).UTC()
	if mode == "hour" {
		return t.Format("2006-01-02T15")
	}
	return t.Format("2006-01-02")
}

// bucketSQL 返回列上的分桶表达式，必须与 bucketLabel 保持同一 UTC 口径。
func bucketSQL(mode, column string) string {
	layout := "%Y-%m-%d"
	if mode == "hour" {
		layout = "%Y-%m-%dT%H"
	}
	return fmt.Sprintf("strftime('%s', %s/1000, 'unixepoch')", layout, column)
}

// bucketSequence 枚举显式窗口覆盖的所有 day/hour 桶（含首尾截断）：
// 3 天窗口即使中间某天没有数据，也会输出 4 个日桶。没有显式窗口时返回 nil，
// 调用方改用数据里实际出现的桶。
func bucketSequence(w timeWindow, mode string) []string {
	if !w.hasSince || !w.hasUntil {
		return nil
	}
	unit := 24 * time.Hour
	layout := "2006-01-02"
	if mode == "hour" {
		unit = time.Hour
		layout = "2006-01-02T15"
	}
	step := unit.Milliseconds()
	start := time.UnixMilli(w.since).UTC().Truncate(unit)
	var out []string
	for ts := start.UnixMilli(); ts < w.until; ts += step {
		out = append(out, time.UnixMilli(ts).UTC().Format(layout))
	}
	return out
}

// tableExists 用于 collector_runs 这种“新版才有的表”。
func tableExists(db *sql.DB, table string) (bool, error) {
	var n int
	err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master
		WHERE type = 'table' AND name = ?`, table).Scan(&n)
	return n > 0, err
}

// countRows 数表内满足 extra 且落在 [since, until) 的行。extra 只允许内部
// 常量条件（不带占位符），窗口和 machine 参数由调用方传入的过滤器追加。
func countRows(db *sql.DB, table string, w timeWindow, extra string, filters ...statFilter) (int, error) {
	query := "SELECT COUNT(*) FROM " + table
	var conds []string
	var args []any
	if extra != "" {
		// 括号保护 extra 里的 OR，确保窗口条件与整个 extra 是 AND 关系。
		conds = append(conds, "("+extra+")")
	}
	if cond, wargs := w.where("ts"); cond != "" {
		conds = append(conds, cond)
		args = append(args, wargs...)
	}
	if cond, fargs := firstFilter(filters).cond("machine"); cond != "" {
		conds = append(conds, cond)
		args = append(args, fargs...)
	}
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	var n int
	err := db.QueryRow(query, args...).Scan(&n)
	return n, err
}

// countDistinct 数窗口内某列的不同值，例如 sessions。
func countDistinct(db *sql.DB, table, column string, w timeWindow, filters ...statFilter) (int, error) {
	query := "SELECT COUNT(DISTINCT " + column + ") FROM " + table
	var conds []string
	var args []any
	if cond, wargs := w.where("ts"); cond != "" {
		conds = append(conds, cond)
		args = append(args, wargs...)
	}
	if cond, fargs := firstFilter(filters).cond("machine"); cond != "" {
		conds = append(conds, cond)
		args = append(args, fargs...)
	}
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	var n int
	err := db.QueryRow(query, args...).Scan(&n)
	return n, err
}

// completionSourceCount 是 stats --sources 的一行：同一 kind/status 下某个
// completion_source（NULL/空串归为 unknown）的 V2+ 计数。
type completionSourceCount struct {
	Kind   string
	Status string
	Source string
	N      int
}

// countCompletionSources 汇总全部 kind 的 V2+ 结算来源。
func countCompletionSources(db *sql.DB, w timeWindow, filters ...statFilter) ([]completionSourceCount, bool, error) {
	return countCompletionSourcesFor(db, "", w, filters...)
}

// countCompletionSourcesFor 汇总 V2+ 的结算来源，kind 非空时只统计该类型
// （如 title 独立质量指标）。返回 ok=false 表示旧库缺少 completion_source
// 或 capture_version 列，不能把“列不存在”报成 0。
func countCompletionSourcesFor(db *sql.DB, kind string, w timeWindow, filters ...statFilter) ([]completionSourceCount, bool, error) {
	cols, err := tableColumns(db, "steps")
	if err != nil {
		return nil, false, err
	}
	if !cols["completion_source"] || !cols["capture_version"] {
		return nil, false, nil
	}
	query := `SELECT kind, status, source, COUNT(*) FROM (
		SELECT kind,
			COALESCE(NULLIF(status, ''), 'unknown') AS status,
			COALESCE(NULLIF(completion_source, ''), 'unknown') AS source
		FROM steps
		WHERE capture_version >= 2`
	var args []any
	if kind != "" {
		query += " AND kind = ?"
		args = append(args, kind)
	}
	if cond, wargs := w.where("ts"); cond != "" {
		query += " AND " + cond
		args = append(args, wargs...)
	}
	if cond, fargs := firstFilter(filters).cond("machine"); cond != "" {
		query += " AND " + cond
		args = append(args, fargs...)
	}
	query += `
	) GROUP BY kind, status, source`
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, true, err
	}
	defer rows.Close()

	var out []completionSourceCount
	for rows.Next() {
		var c completionSourceCount
		if err := rows.Scan(&c.Kind, &c.Status, &c.Source, &c.N); err != nil {
			return nil, true, err
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, true, err
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Kind != out[j].Kind {
			return out[i].Kind < out[j].Kind
		}
		if out[i].Status != out[j].Status {
			return out[i].Status < out[j].Status
		}
		// unknown 固定排在已知来源之后，便于一眼看到未标记行。
		if (out[i].Source == "unknown") != (out[j].Source == "unknown") {
			return out[j].Source == "unknown"
		}
		return out[i].Source < out[j].Source
	})
	return out, true, nil
}

type qualityCount struct {
	quality string
	n       int
}

// tokenQualityOrder 固定已知质量的输出顺序，未知值排在后面按字典序。
var tokenQualityOrder = map[string]int{
	"message":        0,
	"snapshot_delta": 1,
	"missing":        2,
	"ambiguous":      3,
	"legacy":         4,
}

// countTokenQuality 报 token 质量分组计数。返回 ok=false 表示 steps 还没有
// token_quality 列（旧库），调用方应把它和“计数为 0”区分开。
func countTokenQuality(db *sql.DB, w timeWindow, filters ...statFilter) ([]qualityCount, bool, error) {
	has, err := stepsHasTokenQuality(db)
	if err != nil || !has {
		return nil, has, err
	}
	query := `SELECT token_quality, COUNT(*) FROM steps`
	var conds []string
	var args []any
	if cond, wargs := w.where("ts"); cond != "" {
		conds = append(conds, cond)
		args = append(args, wargs...)
	}
	if cond, fargs := firstFilter(filters).cond("machine"); cond != "" {
		conds = append(conds, cond)
		args = append(args, fargs...)
	}
	if len(conds) > 0 {
		query += ` WHERE ` + strings.Join(conds, " AND ")
	}
	rows, err := db.Query(query+` GROUP BY token_quality`, args...)
	if err != nil {
		return nil, true, err
	}
	return scanTokenQuality(rows)
}

func scanTokenQuality(rows *sql.Rows) ([]qualityCount, bool, error) {
	defer rows.Close()

	var counts []qualityCount
	for rows.Next() {
		var c qualityCount
		if err := rows.Scan(&c.quality, &c.n); err != nil {
			return nil, true, err
		}
		counts = append(counts, c)
	}
	if err := rows.Err(); err != nil {
		return nil, true, err
	}
	sort.Slice(counts, func(i, j int) bool {
		oi, iKnown := tokenQualityOrder[counts[i].quality]
		oj, jKnown := tokenQualityOrder[counts[j].quality]
		switch {
		case iKnown && jKnown:
			return oi < oj
		case iKnown:
			return true
		case jKnown:
			return false
		default:
			return counts[i].quality < counts[j].quality
		}
	})
	return counts, true, nil
}

func formatQualityCounts(counts []qualityCount) string {
	if len(counts) == 0 {
		return "none"
	}
	parts := make([]string, 0, len(counts))
	for _, c := range counts {
		parts = append(parts, fmt.Sprintf("%s=%d", c.quality, c.n))
	}
	return strings.Join(parts, ",")
}

// collectorSummary 是 collector_runs 的汇总，用来观察采集器是否活着、
// 是否还在吞重复/乱序事件。时间仍是记录层的整数毫秒。
type collectorSummary struct {
	runs             int64
	machines         int64
	active           int64
	duplicateEvents  int64
	outOfOrderEvents int64
	lastHeartbeat    sql.NullInt64
}

// collectorWindowConds 把窗口翻成 collector_runs 的“生命周期有交集”条件。
// alias 非空时给列加前缀（如 "a."），供自连接复用。
func collectorWindowConds(alias string, w timeWindow) (string, []any) {
	prefix := ""
	if alias != "" {
		prefix = alias + "."
	}
	var conds []string
	var args []any
	if w.hasUntil {
		conds = append(conds, prefix+"started_at < ?")
		args = append(args, w.until)
	}
	if w.hasSince {
		conds = append(conds, "("+prefix+"stopped_at IS NULL OR "+prefix+"stopped_at > ?)")
		args = append(args, w.since)
	}
	return strings.Join(conds, " AND "), args
}

// collectorStats 汇总 collector_runs。返回 ok=false 表示表还没建，调用方
// 不能把它当成“0 个采集器”。
//
// 显式窗口按“实例生命周期与窗口有交集”筛选：started_at < until 且
// (stopped_at IS NULL 或 stopped_at > since)。没有事件级时间戳可切分，
// duplicate/out_of_order 仍是实例生命周期累计值，窗口只决定纳入哪些实例。
func collectorStats(db *sql.DB, w timeWindow, filters ...statFilter) (collectorSummary, bool, error) {
	ok, err := tableExists(db, "collector_runs")
	if err != nil || !ok {
		return collectorSummary{}, ok, err
	}
	query := `SELECT COUNT(*), COUNT(DISTINCT machine),
		COALESCE(SUM(CASE WHEN stopped_at IS NULL THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(duplicate_events), 0),
		COALESCE(SUM(out_of_order_events), 0),
		MAX(heartbeat_at)
		FROM collector_runs`
	var conds []string
	cond, args := collectorWindowConds("", w)
	if cond != "" {
		conds = append(conds, cond)
	}
	if fcond, fargs := firstFilter(filters).cond("machine"); fcond != "" {
		conds = append(conds, fcond)
		args = append(args, fargs...)
	}
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	var s collectorSummary
	var dup, ooo, last sql.NullInt64
	err = db.QueryRow(query, args...).Scan(
		&s.runs, &s.machines, &s.active, &dup, &ooo, &last)
	if err != nil {
		return collectorSummary{}, true, err
	}
	s.duplicateEvents = dup.Int64
	s.outOfOrderEvents = ooo.Int64
	s.lastHeartbeat = last
	return s, true, nil
}

// toolHealth 汇总工具记录。老库没有 completion_source 时，timeout/after_only
// 保持 0，调用方仍能看 total/completed/running/incomplete。
type toolHealth struct {
	total      int
	completed  int
	running    int
	incomplete int
	other      int
	timeout    int
	afterOnly  int
}

func loadToolHealth(db *sql.DB, w timeWindow, filters ...statFilter) (toolHealth, bool, error) {
	cols, err := tableColumns(db, "tool_calls")
	if err != nil || !cols["ts"] {
		return toolHealth{}, false, err
	}
	var h toolHealth
	count := func(extra string) (int, error) {
		return countRows(db, "tool_calls", w, extra, filters...)
	}
	if h.total, err = count(""); err != nil {
		return h, true, err
	}
	if h.completed, err = count(`status='completed'`); err != nil {
		return h, true, err
	}
	if h.running, err = count(`status='running'`); err != nil {
		return h, true, err
	}
	if h.incomplete, err = count(`status='incomplete'`); err != nil {
		return h, true, err
	}
	// error/cancelled 等既非完成也非在途/未完成的行单列，避免 total 对不上。
	h.other = h.total - h.completed - h.running - h.incomplete
	if h.other < 0 {
		h.other = 0
	}
	if cols["completion_source"] {
		if h.timeout, err = count(`status='incomplete' AND completion_source='tool_timeout'`); err != nil {
			return h, true, err
		}
		if h.afterOnly, err = count(`completion_source='after_only'`); err != nil {
			return h, true, err
		}
	}
	return h, true, nil
}

// collectorStopCount 是 stats --sources 的一行：某个停止原因对应的实例数。
type collectorStopCount struct {
	Reason string
	N      int
}

// countCollectorStops 按 stop_reason 汇总采集实例。窗口沿用 collectorStats 的
// “生命周期与窗口有交集”口径；旧库缺少 stop_reason 时返回 ok=false。
func countCollectorStops(db *sql.DB, w timeWindow, filters ...statFilter) ([]collectorStopCount, bool, error) {
	ok, err := tableExists(db, "collector_runs")
	if err != nil || !ok {
		return nil, false, err
	}
	cols, err := tableColumns(db, "collector_runs")
	if err != nil {
		return nil, false, err
	}
	if !cols["stop_reason"] {
		return nil, false, nil
	}
	query := `SELECT COALESCE(NULLIF(stop_reason,''),'unknown'), COUNT(*)
		FROM collector_runs`
	var conds []string
	cond, args := collectorWindowConds("", w)
	if cond != "" {
		conds = append(conds, cond)
	}
	if fcond, fargs := firstFilter(filters).cond("machine"); fcond != "" {
		conds = append(conds, fcond)
		args = append(args, fargs...)
	}
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += ` GROUP BY 1 ORDER BY COUNT(*) DESC, 1`
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, true, err
	}
	defer rows.Close()
	var out []collectorStopCount
	for rows.Next() {
		var c collectorStopCount
		if err := rows.Scan(&c.Reason, &c.N); err != nil {
			return nil, true, err
		}
		out = append(out, c)
	}
	return out, true, rows.Err()
}

// bucketStat 是 stats --bucket 的一行：某个 day/hour 桶内的计数。
// 所有字段都是可加计数，桶内之和等于窗口总数。
type bucketStat struct {
	Bucket     string
	Steps      int
	Completed  int
	Usable     int
	Streaming  int
	Incomplete int
	Legacy     int
	Suspect    int
	ToolCalls  int
}

// maxBuckets 限制 --bucket 的枚举量，避免 --since 10000d --bucket hour 输出
// 十几万行。只在显式窗口枚举空桶时生效。
const maxBuckets = 2400

// loadBucketStats 按 day/hour 分桶汇总 steps / tool_calls。显式窗口会先枚举
// 全部桶（含空桶），全时段只报数据里实际出现的桶。
func loadBucketStats(db *sql.DB, mode string, w timeWindow, dedupe bool, filters ...statFilter) ([]*bucketStat, error) {
	filter := firstFilter(filters)
	byBucket := map[string]*bucketStat{}
	get := func(b string) *bucketStat {
		s := byBucket[b]
		if s == nil {
			s = &bucketStat{Bucket: b}
			byBucket[b] = s
		}
		return s
	}
	seq := bucketSequence(w, mode)
	if len(seq) > maxBuckets {
		return nil, fmt.Errorf("--bucket %s 需要输出 %d 个桶，超过上限 %d；请缩小时间窗", mode, len(seq), maxBuckets)
	}
	for _, b := range seq {
		get(b)
	}

	expr := bucketSQL(mode, "ts")
	stepsQuery := `SELECT ` + expr + ` AS b, COUNT(*),
		COALESCE(SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN status = 'completed' AND capture_version >= 2 AND quality IN ('exact', 'bounded') THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN status = 'streaming' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN status = 'incomplete' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN capture_version < 2 OR quality = 'legacy' THEN 1 ELSE 0 END), 0)
		FROM steps`
	var conds []string
	var args []any
	if cond, wargs := w.where("ts"); cond != "" {
		conds = append(conds, cond)
		args = append(args, wargs...)
	}
	if cond, fargs := filter.cond("machine"); cond != "" {
		conds = append(conds, cond)
		args = append(args, fargs...)
	}
	if len(conds) > 0 {
		stepsQuery += " WHERE " + strings.Join(conds, " AND ")
	}
	stepsQuery += ` GROUP BY 1`
	rows, err := db.Query(stepsQuery, args...)
	if err != nil {
		return nil, err
	}
	if err := func() error {
		defer rows.Close()
		for rows.Next() {
			var b string
			var s bucketStat
			if err := rows.Scan(&b, &s.Steps, &s.Completed, &s.Usable,
				&s.Streaming, &s.Incomplete, &s.Legacy); err != nil {
				return err
			}
			dst := get(b)
			dst.Steps, dst.Completed, dst.Usable = s.Steps, s.Completed, s.Usable
			dst.Streaming, dst.Incomplete, dst.Legacy = s.Streaming, s.Incomplete, s.Legacy
		}
		return rows.Err()
	}(); err != nil {
		return nil, err
	}

	// suspect 依赖窗口内相邻 step，必须走与 steps 输出相同的 CTE。
	cte, cteArgs := stepsCTE(w, dedupe, filter)
	suspectQuery := cte + `
SELECT ` + bucketSQL(mode, "ts") + ` AS b, COUNT(*) FROM (
  SELECT ts, ` + suspectExpr + ` AS suspect FROM win
  WHERE status = 'completed' AND capture_version >= 2
    AND quality IN ('exact', 'bounded')
) WHERE suspect = 1 GROUP BY 1`
	rows, err = db.Query(suspectQuery, cteArgs...)
	if err != nil {
		return nil, err
	}
	if err := func() error {
		defer rows.Close()
		for rows.Next() {
			var b string
			var n int
			if err := rows.Scan(&b, &n); err != nil {
				return err
			}
			get(b).Suspect = n
		}
		return rows.Err()
	}(); err != nil {
		return nil, err
	}

	if ok, err := tableExists(db, "tool_calls"); err != nil {
		return nil, err
	} else if ok {
		if cols, err := tableColumns(db, "tool_calls"); err != nil {
			return nil, err
		} else if cols["ts"] {
			toolsQuery := `SELECT ` + bucketSQL(mode, "ts") + ` AS b, COUNT(*) FROM tool_calls`
			var tconds []string
			var targs []any
			if cond, wargs := w.where("ts"); cond != "" {
				tconds = append(tconds, cond)
				targs = append(targs, wargs...)
			}
			if cond, fargs := filter.cond("machine"); cond != "" {
				tconds = append(tconds, cond)
				targs = append(targs, fargs...)
			}
			if len(tconds) > 0 {
				toolsQuery += " WHERE " + strings.Join(tconds, " AND ")
			}
			toolsQuery += ` GROUP BY 1`
			rows, err := db.Query(toolsQuery, targs...)
			if err != nil {
				return nil, err
			}
			if err := func() error {
				defer rows.Close()
				for rows.Next() {
					var b string
					var n int
					if err := rows.Scan(&b, &n); err != nil {
						return err
					}
					get(b).ToolCalls = n
				}
				return rows.Err()
			}(); err != nil {
				return nil, err
			}
		}
	}

	out := make([]*bucketStat, 0, len(byBucket))
	for _, s := range byBucket {
		out = append(out, s)
	}
	// bucket 标签是定长 ISO 形式，字典序即时间序。
	sort.Slice(out, func(i, j int) bool { return out[i].Bucket < out[j].Bucket })
	return out, nil
}

// titleHealth 是 title 请求的独立健康汇总，与 primary 完全分开统计，
// 避免 title 失败污染 primary 完成率。
type titleHealth struct {
	total          int
	completed      int
	incomplete     int
	bodyObservable int
}

// loadTitleHealth 只统计 kind='title'。返回 ok=false 表示旧库缺少
// completion_source 列，无法判断响应体是否读完。
func loadTitleHealth(db *sql.DB, w timeWindow, filters ...statFilter) (titleHealth, bool, error) {
	cols, err := tableColumns(db, "steps")
	if err != nil {
		return titleHealth{}, false, err
	}
	if !cols["completion_source"] || !cols["kind"] {
		return titleHealth{}, false, nil
	}
	query := `SELECT COUNT(*),
		COALESCE(SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN status = 'incomplete' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN completion_source = 'title_response_end' THEN 1 ELSE 0 END), 0)
		FROM steps WHERE kind = 'title'`
	// 与 title 来源计数使用同一口径：只统计 V2+，旧行没有 completion_source 语义。
	if cols["capture_version"] {
		query += " AND capture_version >= 2"
	}
	var args []any
	if cond, wargs := w.where("ts"); cond != "" {
		query += " AND " + cond
		args = append(args, wargs...)
	}
	if cond, fargs := firstFilter(filters).cond("machine"); cond != "" {
		query += " AND " + cond
		args = append(args, fargs...)
	}
	var h titleHealth
	err = db.QueryRow(query, args...).Scan(&h.total, &h.completed, &h.incomplete, &h.bodyObservable)
	return h, true, err
}

// opsMetrics 是 stats 的运维观测行。未知值用 -1 表示，输出为 "-"。
// 只读，不写库。
type opsMetrics struct {
	dbSizeBytes  int64
	walSizeBytes int64
	shapesRows   int64
	runsPerDay   float64
	overlaps     int64
}

// loadOpsMetrics 汇总长期运行成本：账本/WAL 大小、event_shapes 行数、
// 采集实例密度和重叠实例对数。文件不存在或表缺失时对应字段保持 -1。
func loadOpsMetrics(db *sql.DB, dbPath string, w timeWindow, now int64, filters ...statFilter) (opsMetrics, error) {
	filter := firstFilter(filters)
	m := opsMetrics{
		dbSizeBytes:  -1,
		walSizeBytes: -1,
		shapesRows:   -1,
		runsPerDay:   -1,
		overlaps:     -1,
	}
	if dbPath != "" {
		if st, err := os.Stat(dbPath); err == nil {
			m.dbSizeBytes = st.Size()
		}
		if st, err := os.Stat(dbPath + "-wal"); err == nil {
			m.walSizeBytes = st.Size()
		}
	}
	if ok, err := tableExists(db, "event_shapes"); err != nil {
		return m, err
	} else if ok {
		if err := db.QueryRow("SELECT COUNT(*) FROM event_shapes").Scan(&m.shapesRows); err != nil {
			return m, err
		}
	}
	ok, err := tableExists(db, "collector_runs")
	if err != nil || !ok {
		return m, err
	}
	summary, _, err := collectorStats(db, w, filter)
	if err != nil {
		return m, err
	}
	if days := ledgerSpanDays(db, w); days > 0 {
		m.runsPerDay = float64(summary.runs) / days
	}
	m.overlaps, err = countOverlappingRuns(db, w, now, filter)
	return m, err
}

// ledgerSpanDays 返回计数速率的除数天数。显式窗口直接用窗口长度；
// 全时段取 steps 时间跨度，没有 steps 时退回 collector_runs 生命周期。
// 不足一天按一天算，避免小样本把速率放大。
func ledgerSpanDays(db *sql.DB, w timeWindow) float64 {
	msPerDay := float64((24 * time.Hour) / time.Millisecond)
	if w.hasSince && w.hasUntil {
		return float64(w.until-w.since) / msPerDay
	}
	var min, max sql.NullInt64
	if ok, err := tableExists(db, "steps"); err == nil && ok {
		_ = db.QueryRow("SELECT MIN(ts), MAX(ts) FROM steps").Scan(&min, &max)
	}
	if !min.Valid || !max.Valid {
		_ = db.QueryRow(`SELECT MIN(started_at),
			MAX(COALESCE(stopped_at, heartbeat_at, started_at)) FROM collector_runs`).Scan(&min, &max)
	}
	if !min.Valid || !max.Valid {
		return -1
	}
	days := float64(max.Int64-min.Int64) / msPerDay
	if days < 1 {
		days = 1
	}
	return days
}

// countOverlappingRuns 数时间区间有交集的采集实例对：a 开始早于 b 结束且
// b 开始早于 a 结束。未停止实例用 now 当作结束时间。窗口条件同时作用于
// 两个实例，与 collectorStats 的纳入口径一致。
func countOverlappingRuns(db *sql.DB, w timeWindow, now int64, filters ...statFilter) (int64, error) {
	condA, argsA := collectorWindowConds("a", w)
	condB, argsB := collectorWindowConds("b", w)
	query := `SELECT COUNT(*) FROM collector_runs a JOIN collector_runs b
		ON a.run_id < b.run_id
		AND a.started_at < COALESCE(b.stopped_at, ?)
		AND b.started_at < COALESCE(a.stopped_at, ?)`
	var conds []string
	var whereArgs []any
	if condA != "" {
		conds = append(conds, condA)
		whereArgs = append(whereArgs, argsA...)
	}
	if condB != "" {
		conds = append(conds, condB)
		whereArgs = append(whereArgs, argsB...)
	}
	if f := firstFilter(filters); f.machine != "" {
		conds = append(conds, "a.machine = ?", "b.machine = ?")
		whereArgs = append(whereArgs, f.machine, f.machine)
	}
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	args := append([]any{now, now}, whereArgs...)
	var n int64
	err := db.QueryRow(query, args...).Scan(&n)
	return n, err
}

// dashInt 把 -1 未知值打印成 "-"。
func dashInt(n int64) string {
	if n < 0 {
		return "-"
	}
	return fmt.Sprintf("%d", n)
}

// dashRate 打印一位小数的速率，-1 表示未知。
func dashRate(v float64) string {
	if v < 0 {
		return "-"
	}
	return fmt.Sprintf("%.1f", v)
}

// dashPct 打印百分比，分母为 0 时返回 "-"。
func dashPct(n, total int) string {
	if total <= 0 {
		return "-"
	}
	return fmt.Sprintf("%.1f%%", float64(n)*100/float64(total))
}
