package main

import (
	"database/sql"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
)

// healthCaps 记录库实际提供了哪些健康统计能力。新列缺失不是错误：
// 查询层按“不可用”降级，旧库仍然能报状态和 total_ms 的 bounded 间隔。
type healthCaps struct {
	TotalMs        bool
	StepIntervalMs bool
	ModelMs        bool
	TokenQuality   bool
	CollectorRunID bool
	CompletionSrc  bool
	CollectorRuns  bool
	StopReason     bool
}

// healthGroup 是一个 kind 或 collector+kind 分组。所有 *_rate 的分母都是
// 该分组的全部 steps（g.N），包括未完成和旧版本行。
type healthGroup struct {
	Collector  string
	Kind       string
	Heartbeat  string
	StopReason string

	N                  int
	Completed          int
	Streaming          int
	Incomplete         int
	Timeout            int
	ReclaimedStopped   int
	ReclaimedUntracked int

	ModelN        int
	StepIntervalN int
	TrustedTokenN int

	// -1 表示组内没有 streaming 行。
	OldestStreamingAgeMs int64
}

// collectorHeartbeat 是 collector_runs 里与健康输出相关的心跳信息。
type collectorHeartbeat struct {
	state      string
	stopReason string
}

func healthGroupBy(groupBy string) (string, error) {
	switch groupBy {
	case "", "kind":
		return "kind", nil
	case "collector":
		return "collector", nil
	default:
		return "", fmt.Errorf("未知 group-by=%q（可用 kind|collector）", groupBy)
	}
}

// optionalCol 在列存在时返回列名，否则返回 NULL，保证旧库查询不引用不存在
// 的列。调用方始终按固定列数 Scan。
func optionalCol(cols map[string]bool, name string) string {
	if cols[name] {
		return name
	}
	return "NULL"
}

// loadHealth 读取 steps 并按 kind 或 collector_run_id+kind 聚合成健康分组。
// 它只做 SELECT；新列缺失时降级，不修改数据库。
func loadHealth(db *sql.DB, groupBy string, nowMs int64, w timeWindow, filters ...statFilter) ([]healthGroup, healthCaps, error) {
	groupBy, err := healthGroupBy(groupBy)
	if err != nil {
		return nil, healthCaps{}, err
	}

	cols, err := tableColumns(db, "steps")
	if err != nil {
		return nil, healthCaps{}, err
	}
	caps := healthCaps{
		TotalMs:        cols["total_ms"],
		StepIntervalMs: cols["step_interval_ms"],
		ModelMs:        cols["model_ms"],
		TokenQuality:   cols["token_quality"],
		CollectorRunID: cols["collector_run_id"],
		CompletionSrc:  cols["completion_source"],
	}
	if !cols["ts"] || !cols["kind"] {
		// 没有 steps 表或缺少无法替代的核心列：输出 n=0，而不是报错。
		return nil, caps, nil
	}

	query := `SELECT ts, kind,
		` + optionalCol(cols, "status") + `,
		` + optionalCol(cols, "capture_version") + `,
		` + optionalCol(cols, "quality") + `,
		` + optionalCol(cols, "token_quality") + `,
		` + optionalCol(cols, "collector_run_id") + `,
		` + optionalCol(cols, "completion_source") + `,
		` + optionalCol(cols, "total_ms") + `,
		` + optionalCol(cols, "step_interval_ms") + `,
		` + optionalCol(cols, "model_ms") + `,
		` + optionalCol(cols, "input_tokens") + `,
		` + optionalCol(cols, "output_tokens") + `
		FROM steps`
	var conds []string
	var wargs []any
	if cond, args := w.where("ts"); cond != "" {
		conds = append(conds, cond)
		wargs = append(wargs, args...)
	}
	if cond, fargs := firstFilter(filters).cond("machine"); cond != "" {
		conds = append(conds, cond)
		wargs = append(wargs, fargs...)
	}
	if len(conds) > 0 {
		query += ` WHERE ` + strings.Join(conds, " AND ")
	}
	rows, err := db.Query(query, wargs...)
	if err != nil {
		return nil, caps, err
	}
	defer rows.Close()

	type groupKey struct {
		collector string
		kind      string
	}
	groups := map[groupKey]*healthGroup{}
	var order []groupKey

	for rows.Next() {
		var ts int64
		var kind string
		var status, quality, tokenQuality, collectorRunID, completionSource sql.NullString
		var captureVersion, totalMs, stepIntervalMs, modelMs, inTok, outTok sql.NullInt64
		if err := rows.Scan(&ts, &kind, &status, &captureVersion, &quality,
			&tokenQuality, &collectorRunID, &completionSource,
			&totalMs, &stepIntervalMs, &modelMs, &inTok, &outTok); err != nil {
			return nil, caps, err
		}

		// V1 legacy 行没有采集实例语义（无 runId/回收），不参与健康统计，
		// 否则 untracked 组的“最老悬挂”会被 35 天前的旧数据刷爆。
		if captureVersion.Valid && captureVersion.Int64 < 2 {
			continue
		}

		collector := ""
		collectorLabel := "untracked"
		if groupBy == "collector" && collectorRunID.Valid && collectorRunID.String != "" {
			collector = collectorRunID.String
			collectorLabel = collector
		}
		key := groupKey{kind: kind}
		if groupBy == "collector" {
			key.collector = collector
		}
		g := groups[key]
		if g == nil {
			g = &healthGroup{
				Collector:            collectorLabel,
				Kind:                 kind,
				Heartbeat:            "unknown",
				StopReason:           "unknown",
				OldestStreamingAgeMs: -1,
			}
			groups[key] = g
			order = append(order, key)
		}

		g.N++
		switch status.String {
		case "completed":
			g.Completed++
		case "streaming":
			g.Streaming++
			age := nowMs - ts
			if age < 0 {
				age = 0
			}
			if age > g.OldestStreamingAgeMs {
				g.OldestStreamingAgeMs = age
			}
		case "incomplete":
			g.Incomplete++
		}

		timeout := status.String == "timeout" ||
			quality.String == "timeout" ||
			completionSource.String == "timeout"
		if timeout {
			g.Timeout++
		}
		switch completionSource.String {
		case "collector_stopped":
			g.ReclaimedStopped++
		case "collector_untracked":
			g.ReclaimedUntracked++
		}

		// model_ms 是精确样本，绝不能拿 bounded total_ms 冒充。
		if status.String == "completed" && quality.String == "exact" && modelMs.Valid && modelMs.Int64 >= 0 {
			g.ModelN++
		}

		// 新列有值直接用；旧库或旧行缺失时，只允许 capture>=2 的 bounded
		// total_ms 作为步骤间隔的 fallback。
		latencyOK := status.String == "completed" && captureVersion.Valid && captureVersion.Int64 >= 2 &&
			(quality.String == "exact" || quality.String == "bounded")
		if latencyOK && stepIntervalMs.Valid && stepIntervalMs.Int64 >= 0 {
			g.StepIntervalN++
		} else if latencyOK && !stepIntervalMs.Valid &&
			quality.String == "bounded" && totalMs.Valid && totalMs.Int64 >= 0 {
			g.StepIntervalN++
		}

		trusted := tokenQuality.Valid &&
			(tokenQuality.String == "message" || tokenQuality.String == "snapshot_delta")
		if trusted && (inTok.Valid || outTok.Valid) {
			g.TrustedTokenN++
		}
	}
	if err := rows.Err(); err != nil {
		return nil, caps, err
	}

	out := make([]healthGroup, 0, len(order))
	for _, key := range order {
		out = append(out, *groups[key])
	}
	sort.SliceStable(out, func(i, j int) bool {
		if groupBy == "collector" {
			// 无实例身份的分组固定排最后，醒目且顺序稳定。
			ai := out[i].Collector == "untracked"
			aj := out[j].Collector == "untracked"
			if ai != aj {
				return !ai
			}
			if out[i].Collector != out[j].Collector {
				return out[i].Collector < out[j].Collector
			}
		}
		if out[i].Kind != out[j].Kind {
			return out[i].Kind < out[j].Kind
		}
		return out[i].Collector < out[j].Collector
	})

	if groupBy == "collector" {
		heartbeats, ok, err := loadCollectorHeartbeats(db, nowMs)
		if err != nil {
			return nil, caps, err
		}
		caps.CollectorRuns = ok
		if ok {
			if cols, err := tableColumns(db, "collector_runs"); err == nil {
				caps.StopReason = cols["stop_reason"]
			}
		}
		for i := range out {
			if out[i].Collector == "untracked" {
				continue
			}
			if hb, found := heartbeats[out[i].Collector]; found {
				out[i].Heartbeat = hb.state
				if hb.stopReason != "" {
					out[i].StopReason = hb.stopReason
				}
			}
		}
	}

	return out, caps, nil
}

const collectorStaleMs int64 = 5 * 60 * 1000

// loadCollectorHeartbeats 只在 collector_runs 存在且字段齐全时读取。返回
// ok=false 表示心跳能力不可用，分组里的 heartbeat 保持 unknown。
func loadCollectorHeartbeats(db *sql.DB, nowMs int64) (map[string]collectorHeartbeat, bool, error) {
	exists, err := tableExists(db, "collector_runs")
	if err != nil || !exists {
		return nil, false, err
	}
	cols, err := tableColumns(db, "collector_runs")
	if err != nil {
		return nil, false, err
	}
	if !cols["run_id"] || !cols["heartbeat_at"] || !cols["stopped_at"] {
		return nil, false, nil
	}
	reasonExpr := "NULL"
	if cols["stop_reason"] {
		reasonExpr = "COALESCE(NULLIF(stop_reason,''),'unknown')"
	}
	rows, err := db.Query(`SELECT run_id, heartbeat_at, stopped_at, ` + reasonExpr + ` FROM collector_runs`)
	if err != nil {
		return nil, true, err
	}
	defer rows.Close()

	out := map[string]collectorHeartbeat{}
	for rows.Next() {
		var runID string
		var heartbeat, stopped sql.NullInt64
		var reason sql.NullString
		if err := rows.Scan(&runID, &heartbeat, &stopped, &reason); err != nil {
			return nil, true, err
		}
		state := "unknown"
		switch {
		case stopped.Valid:
			state = "stopped"
		case !heartbeat.Valid:
			state = "stale"
		case heartbeat.Int64 < nowMs-collectorStaleMs:
			state = "stale"
		default:
			state = "active"
		}
		out[runID] = collectorHeartbeat{state: state, stopReason: reason.String}
	}
	return out, true, rows.Err()
}

func healthRate(n, total int) string {
	if total <= 0 {
		return "-"
	}
	return fmt.Sprintf("%.1f%%", 100*float64(n)/float64(total))
}

func healthAge(v int64) string {
	if v < 0 {
		return "-"
	}
	return fmt.Sprintf("%d", v)
}

func healthModelStatus(caps healthCaps) string {
	if caps.ModelMs {
		return "available"
	}
	return "unavailable"
}

func healthIntervalStatus(caps healthCaps) string {
	if caps.StepIntervalMs {
		return "step_interval_ms"
	}
	if caps.TotalMs {
		return "fallback(total_ms)"
	}
	return "unavailable"
}

func healthTokenStatus(caps healthCaps) string {
	if caps.TokenQuality {
		return "available"
	}
	return "absent"
}

func writeHealth(w io.Writer, groupBy string, groups []healthGroup, caps healthCaps) error {
	groupBy, err := healthGroupBy(groupBy)
	if err != nil {
		return err
	}
	capsText := fmt.Sprintf("model_ms=%s step_interval=%s token_quality=%s",
		healthModelStatus(caps), healthIntervalStatus(caps), healthTokenStatus(caps))
	if groupBy == "collector" {
		collectorState := "absent"
		if caps.CollectorRunID {
			collectorState = "available"
		}
		heartbeatState := "unavailable"
		if caps.CollectorRuns {
			heartbeatState = "available"
		}
		stopState := "absent"
		if caps.StopReason {
			stopState = "available"
		}
		capsText += fmt.Sprintf(" collector_run_id=%s heartbeat=%s stop_reason=%s",
			collectorState, heartbeatState, stopState)
	}

	if len(groups) == 0 {
		_, err := fmt.Fprintf(w, "health group_by=%s n=0（无 steps 样本） %s\n", groupBy, capsText)
		return err
	}
	if _, err := fmt.Fprintf(w, "health group_by=%s groups=%d %s\n",
		groupBy, len(groups), capsText); err != nil {
		return err
	}

	for _, g := range groups {
		prefix := fmt.Sprintf("health kind=%s", g.Kind)
		if groupBy == "collector" {
			prefix = fmt.Sprintf("health collector=%s kind=%s", g.Collector, g.Kind)
		}
		line := fmt.Sprintf("%s n=%d completed=%d streaming=%d incomplete=%d timeout=%d reclaimed_stopped=%d reclaimed_untracked=%d",
			prefix, g.N, g.Completed, g.Streaming, g.Incomplete, g.Timeout,
			g.ReclaimedStopped, g.ReclaimedUntracked)
		line += fmt.Sprintf(" completed_rate=%s streaming_rate=%s incomplete_rate=%s timeout_rate=%s reclaimed_stopped_rate=%s reclaimed_untracked_rate=%s",
			healthRate(g.Completed, g.N), healthRate(g.Streaming, g.N), healthRate(g.Incomplete, g.N),
			healthRate(g.Timeout, g.N), healthRate(g.ReclaimedStopped, g.N), healthRate(g.ReclaimedUntracked, g.N))
		line += fmt.Sprintf(" model_ms_n=%d model_ms_rate=%s step_interval_n=%d step_interval_rate=%s",
			g.ModelN, healthRate(g.ModelN, g.N),
			g.StepIntervalN, healthRate(g.StepIntervalN, g.N))
		line += fmt.Sprintf(" trusted_token_n=%d trusted_token_rate=%s oldest_streaming_age_ms=%s",
			g.TrustedTokenN, healthRate(g.TrustedTokenN, g.N),
			healthAge(g.OldestStreamingAgeMs))
		if groupBy == "collector" {
			line += " heartbeat=" + g.Heartbeat
			if caps.StopReason {
				line += " stop_reason=" + g.StopReason
			}
		}
		if _, err := fmt.Fprintln(w, line); err != nil {
			return err
		}
	}
	return nil
}

// printHealth 按 kind 或 collector 输出分组健康行。nowMs 只用于计算
// streaming 年龄和 collector 心跳失联，调用方传入 Unix 毫秒。
func printHealth(db *sql.DB, groupBy string, nowMs int64, w timeWindow, filters ...statFilter) error {
	groups, caps, err := loadHealth(db, groupBy, nowMs, w, filters...)
	if err != nil {
		return err
	}
	return writeHealth(os.Stdout, groupBy, groups, caps)
}
