package main

import (
	"database/sql"
	"fmt"
	"sort"
	"strings"

	_ "modernc.org/sqlite"
)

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

// ms 把毫秒数打印成整数，-1（无样本）打印 "-"。
func ms(v float64) string {
	if v < 0 {
		return "-"
	}
	return fmt.Sprintf("%.0f", v)
}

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
// token 不再在这里做“会话累计值差分”：v1/v2 的累计 token 没有任何可靠的
// 单步归属，差分只会把错位数据洗白。可信 token 必须是记录层写入的单步原值，
// 查询层直接搬运，不做二次差分。
func stepsCTE(w timeWindow) (string, []any) {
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
	return `
WITH win AS (
  SELECT s.*,
    LEAD(s.ts) OVER (PARTITION BY s.session_id, s.kind ORDER BY s.ts, s.id) AS next_ts
  FROM steps s
  WHERE ` + where + `
)
`, args
}

// suspectExpr 标出疑似错位行：同一 session+kind 的请求边界中，本行声称的
// 完成时间晚于下一步开始时间。它只服务于耗时统计；token_quality 是独立
// 维度，suspect 行只要 token 归属可信仍然可以进入 token 统计。
const suspectExpr = `CASE
  WHEN next_ts IS NOT NULL AND total_ms IS NOT NULL AND ts + total_ms > next_ts
    THEN 1 ELSE 0 END`

// buildStepsQuery 组装 steps 查询。耗时和 token 是两个独立入口：
//
//   - 耗时：status='completed' AND capture_version>=2 AND quality IN ('exact','bounded')
//   - token：token_quality IN ('message','snapshot_delta')，直接取单步原值
//
// hasTokenQuality=false 时（尚未迁移的旧库）完全不引用 token_quality 列，
// 查询仍能跑，只是 token 样本为空。
func buildStepsQuery(task, provider, model, kind, bucket string, hasTokenQuality bool, w timeWindow, durations ...string) (string, []any) {
	intervalExpr, modelExpr := "CASE WHEN quality = 'bounded' THEN total_ms END", "NULL"
	if len(durations) == 2 {
		intervalExpr, modelExpr = durations[0], durations[1]
	}
	tokenOK := "0"
	tokIn := "NULL"
	tokOut := "NULL"
	tokenFilter := ""
	if hasTokenQuality {
		cond := trustedTokenCond()
		tokenOK = "CASE WHEN " + cond + " THEN 1 ELSE 0 END"
		tokIn = "CASE WHEN " + cond + " THEN input_tokens END"
		tokOut = "CASE WHEN " + cond + " THEN output_tokens END"
		tokenFilter = " OR token_ok = 1"
	}

	cte, args := stepsCTE(w)
	query := cte + `
SELECT ts, agent, kind, ` + intervalExpr + `, ttft_ms, ` + modelExpr + `, suspect, latency_ok,
  ` + tokenOK + ` AS token_ok,
  ` + tokIn + ` AS tok_in,
  ` + tokOut + ` AS tok_out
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
	query += ` ORDER BY session_id, ts, id`
	return query, args
}

// groupAgg 是按 task+kind 聚合后的样本集合。耗时与 token 各自计数：
// n 只数未被剔除的耗时样本，tokIn/tokOut 只装可信单步 token。
type groupAgg struct {
	label   string
	n       int
	dropped int
	total   []float64
	ttft    []float64
	model   []float64
	tokIn   []float64
	tokOut  []float64
}

// aggregateSamples 把查询结果聚合成输出分组。耗时样本按 suspect 剔除；
// token 样本不受 suspect 影响，也不参与耗时计数——两套口径不互相污染。
func aggregateSamples(samples []stepSample, keepSuspect bool) ([]*groupAgg, []string) {
	groups := map[string]*groupAgg{}
	order := []string{}
	for _, s := range samples {
		label := "task=" + s.agent + " kind=" + s.kind
		a := groups[label]
		if a == nil {
			a = &groupAgg{label: label}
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
	}
	out := make([]*groupAgg, 0, len(order))
	for _, label := range order {
		out = append(out, groups[label])
	}
	return out, order
}

// countSuspect 数疑似错位行，供 stats 报健康状况。窗口在 stepsCTE 内先于
// LEAD 生效，只比较窗口内相邻的 step。
func countSuspect(db *sql.DB, w timeWindow) (int, error) {
	cte, args := stepsCTE(w)
	q := cte + `
SELECT COUNT(*) FROM (
  SELECT ` + suspectExpr + ` AS suspect FROM win
  WHERE status = 'completed' AND capture_version >= 2
    AND quality IN ('exact', 'bounded')
) WHERE suspect = 1`
	var n int
	err := db.QueryRow(q, args...).Scan(&n)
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

// tableExists 用于 collector_runs 这种“新版才有的表”。
func tableExists(db *sql.DB, table string) (bool, error) {
	var n int
	err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master
		WHERE type = 'table' AND name = ?`, table).Scan(&n)
	return n > 0, err
}

// countRows 数表内满足 extra 且落在 [since, until) 的行。extra 只允许内部
// 常量条件（不带占位符），窗口参数由 w.where 统一追加。
func countRows(db *sql.DB, table string, w timeWindow, extra string) (int, error) {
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
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	var n int
	err := db.QueryRow(query, args...).Scan(&n)
	return n, err
}

// countDistinct 数窗口内某列的不同值，例如 sessions。
func countDistinct(db *sql.DB, table, column string, w timeWindow) (int, error) {
	query := "SELECT COUNT(DISTINCT " + column + ") FROM " + table
	var args []any
	if cond, wargs := w.where("ts"); cond != "" {
		query += " WHERE " + cond
		args = wargs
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

// countCompletionSources 汇总 V2+ 的结算来源。返回 ok=false 表示旧库缺少
// completion_source 或 capture_version 列，不能把“列不存在”报成 0。
func countCompletionSources(db *sql.DB, w timeWindow) ([]completionSourceCount, bool, error) {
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
	if cond, wargs := w.where("ts"); cond != "" {
		query += " AND " + cond
		args = append(args, wargs...)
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
func countTokenQuality(db *sql.DB, w timeWindow) ([]qualityCount, bool, error) {
	has, err := stepsHasTokenQuality(db)
	if err != nil || !has {
		return nil, has, err
	}
	query := `SELECT token_quality, COUNT(*) FROM steps`
	var args []any
	if cond, wargs := w.where("ts"); cond != "" {
		query += ` WHERE ` + cond
		args = wargs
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

// collectorStats 汇总 collector_runs。返回 ok=false 表示表还没建，调用方
// 不能把它当成“0 个采集器”。
//
// 显式窗口按“实例生命周期与窗口有交集”筛选：started_at < until 且
// (stopped_at IS NULL 或 stopped_at > since)。没有事件级时间戳可切分，
// duplicate/out_of_order 仍是实例生命周期累计值，窗口只决定纳入哪些实例。
func collectorStats(db *sql.DB, w timeWindow) (collectorSummary, bool, error) {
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
	var args []any
	var conds []string
	if w.hasUntil {
		conds = append(conds, "started_at < ?")
		args = append(args, w.until)
	}
	if w.hasSince {
		conds = append(conds, "(stopped_at IS NULL OR stopped_at > ?)")
		args = append(args, w.since)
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

func loadToolHealth(db *sql.DB, w timeWindow) (toolHealth, bool, error) {
	cols, err := tableColumns(db, "tool_calls")
	if err != nil || !cols["ts"] {
		return toolHealth{}, false, err
	}
	var h toolHealth
	count := func(extra string) (int, error) {
		return countRows(db, "tool_calls", w, extra)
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
func countCollectorStops(db *sql.DB, w timeWindow) ([]collectorStopCount, bool, error) {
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
	var args []any
	var conds []string
	if w.hasUntil {
		conds = append(conds, "started_at < ?")
		args = append(args, w.until)
	}
	if w.hasSince {
		conds = append(conds, "(stopped_at IS NULL OR stopped_at > ?)")
		args = append(args, w.since)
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
