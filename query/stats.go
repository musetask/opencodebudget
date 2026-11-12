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

// stepsCTE 只负责耗时窗口：在 V2+ 的完整序列（含未完成行）上算相邻值，
// 外层再按耗时/ token 两套独立口径过滤。
//
// token 不再在这里做“会话累计值差分”：v1/v2 的累计 token 没有任何可靠的
// 单步归属，差分只会把错位数据洗白。可信 token 必须是记录层写入的单步原值，
// 查询层直接搬运，不做二次差分。
const stepsCTE = `
WITH win AS (
  SELECT s.*,
    LEAD(s.ts) OVER (PARTITION BY s.session_id, s.kind ORDER BY s.ts, s.id) AS next_ts
  FROM steps s
  WHERE s.capture_version >= 2
)
`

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
func buildStepsQuery(task, provider, model, kind, bucket string, hasTokenQuality bool, durations ...string) (string, []any) {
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

	query := stepsCTE + `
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
	var args []any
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

// countSuspect 数疑似错位行，供 stats 报健康状况。
func countSuspect(db *sql.DB) (int, error) {
	q := stepsCTE + `
SELECT COUNT(*) FROM (
  SELECT ` + suspectExpr + ` AS suspect FROM win
  WHERE status = 'completed' AND capture_version >= 2
    AND quality IN ('exact', 'bounded')
) WHERE suspect = 1`
	var n int
	err := db.QueryRow(q).Scan(&n)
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
func countTokenQuality(db *sql.DB) ([]qualityCount, bool, error) {
	has, err := stepsHasTokenQuality(db)
	if err != nil || !has {
		return nil, has, err
	}
	rows, err := db.Query(`SELECT token_quality, COUNT(*) FROM steps GROUP BY token_quality`)
	if err != nil {
		return nil, true, err
	}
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
func collectorStats(db *sql.DB) (collectorSummary, bool, error) {
	ok, err := tableExists(db, "collector_runs")
	if err != nil || !ok {
		return collectorSummary{}, ok, err
	}
	var s collectorSummary
	var dup, ooo, last sql.NullInt64
	err = db.QueryRow(`SELECT COUNT(*), COUNT(DISTINCT machine),
		COALESCE(SUM(CASE WHEN stopped_at IS NULL THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(duplicate_events), 0),
		COALESCE(SUM(out_of_order_events), 0),
		MAX(heartbeat_at)
		FROM collector_runs`).Scan(
		&s.runs, &s.machines, &s.active, &dup, &ooo, &last)
	if err != nil {
		return collectorSummary{}, true, err
	}
	s.duplicateEvents = dup.Int64
	s.outOfOrderEvents = ooo.Int64
	s.lastHeartbeat = last
	return s, true, nil
}
