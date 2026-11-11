package main

import (
	"database/sql"
	"fmt"
	"sort"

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

// stepsCTE 是所有 steps 统计共用的窗口：只在 V2 采集数据的完整序列（含未完成行）上算相邻值，
// 外层再按需过滤。耗时边界按 session+kind 分区，避免并发 title/primary 互相判为
// “越过下一步”；token 累计差值仍按 session 计算。差值必须基于全量行算——先过滤
// 会让被滤掉的中间行消失，delta 跨步合并，数字看着正常但归属错了。
//
// prev_in/prev_out 取“本行之前最近的一个非 NULL 值”，不能用 running max：
// 计数回退（compaction、换渠道）之后 max 还停在旧峰值，差值会算错。
const stepsCTE = `
WITH win AS (
  SELECT s.*,
    LAG(s.status) OVER (PARTITION BY s.session_id, s.kind ORDER BY s.ts, s.id) AS prev_status,
    LEAD(s.ts) OVER (PARTITION BY s.session_id, s.kind ORDER BY s.ts, s.id) AS next_ts,
    (SELECT p.input_tokens FROM steps p
      WHERE p.session_id = s.session_id AND p.capture_version >= 2
        AND p.input_tokens IS NOT NULL
        AND (p.ts < s.ts OR (p.ts = s.ts AND p.id < s.id))
      ORDER BY p.ts DESC, p.id DESC LIMIT 1) AS prev_in,
    (SELECT p.output_tokens FROM steps p
      WHERE p.session_id = s.session_id AND p.capture_version >= 2
        AND p.output_tokens IS NOT NULL
        AND (p.ts < s.ts OR (p.ts = s.ts AND p.id < s.id))
      ORDER BY p.ts DESC, p.id DESC LIMIT 1) AS prev_out
  FROM steps s
  WHERE s.capture_version >= 2
)
`

// suspectExpr 标出疑似错位行：同一 session+kind 的请求边界中，本行声称的
// 完成时间晚于下一步开始时间。V2 不再用“前一行是 streaming”推断当前行错位，
// 因为 usage 快照已经不负责结算 step，缺失快照只影响当前行的 token 完整性。
const suspectExpr = `CASE
  WHEN next_ts IS NOT NULL AND total_ms IS NOT NULL AND ts + total_ms > next_ts
    THEN 1 ELSE 0 END`

// deltaExpr 把 session 累计计数转成单步差值。计数回退（compaction、换渠道重置）
// 时该步取全量值：宁可行偏大，也不出负数。prev 已在 stepsCTE 里跳过 NULL 行。
func deltaExpr(cur, prev string) string {
	return fmt.Sprintf(`CASE
  WHEN %[1]s IS NULL THEN NULL
  WHEN %[2]s IS NULL OR %[1]s < %[2]s THEN %[1]s
  ELSE %[1]s - %[2]s END`, cur, prev)
}

// buildStepsQuery 组装 steps 查询。只看 completed 行（token/总量回填完整的）。
func buildStepsQuery(task, provider, model, kind, bucket string) (string, []any) {
	query := stepsCTE + `
SELECT ts, agent, kind, total_ms, ttft_ms, ` + suspectExpr + ` AS suspect,
  ` + deltaExpr("input_tokens", "prev_in") + ` AS d_in,
  ` + deltaExpr("output_tokens", "prev_out") + ` AS d_out
FROM win WHERE status = 'completed'
  AND capture_version >= 2
  AND quality IN ('exact', 'bounded')`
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
