// Package main 实现 budget 查询层 V1：one-shot 只读 CLI。
//
// 只读保证：sqlite 以 mode=ro 打开，程序内只有 SELECT。
// 输出保持紧凑：一组一行，只给 p50/p90 档位，不倒原始数据。
package main

import (
	"database/sql"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// timeWindow 是 [since, until) 毫秒窗口。hasSince/hasUntil 区分“未指定”与
// 时间戳 0（1970）；未指定时条件不进 SQL，保持全时段行为。
type timeWindow struct {
	since    int64
	until    int64
	hasSince bool
	hasUntil bool
}

func (w timeWindow) specified() bool { return w.hasSince || w.hasUntil }

// where 把窗口翻成某列上的 SQL 条件，供普通查询和 CTE 复用。
func (w timeWindow) where(column string) (string, []any) {
	var conds []string
	var args []any
	if w.hasSince {
		conds = append(conds, column+" >= ?")
		args = append(args, w.since)
	}
	if w.hasUntil {
		conds = append(conds, column+" < ?")
		args = append(args, w.until)
	}
	return strings.Join(conds, " AND "), args
}

// maxWindowDays 取 2^62 纳秒对应的天数（约 146 年），远低于 int64 纳秒
// 溢出点，避免浮点边界恰好舍入到 2^63 后转换结果不确定。
const maxWindowDays = float64(1<<62) / float64(24*time.Hour)

// parseSince 解析 --since：正的 Nd（可带小数）或 RFC3339。
func parseSince(text string, now time.Time) (int64, error) {
	if strings.HasSuffix(text, "d") {
		num := text[:len(text)-1]
		days, err := strconv.ParseFloat(num, 64)
		if err != nil || math.IsNaN(days) || math.IsInf(days, 0) || days <= 0 {
			return 0, fmt.Errorf("invalid --since %q (use positive Nd or RFC3339)", text)
		}
		if days >= maxWindowDays {
			return 0, fmt.Errorf("--since %q is too large (duration overflows)", text)
		}
		d := time.Duration(days * float64(24*time.Hour))
		if d <= 0 {
			return 0, fmt.Errorf("--since %q is too small (duration rounds to zero)", text)
		}
		return now.Add(-d).UnixMilli(), nil
	}
	t, err := time.Parse(time.RFC3339, text)
	if err != nil {
		return 0, fmt.Errorf("invalid --since %q (use positive Nd or RFC3339): %w", text, err)
	}
	return t.UnixMilli(), nil
}

// parseWindow 解析时间窗。两个参数都为空时保持全时段；只给 --since 时
// 上界默认为 now，只给 --until 时下界不设。显式窗口始终是 [since, until)。
func parseWindow(sinceText, untilText string, now time.Time) (timeWindow, error) {
	var w timeWindow
	if untilText != "" {
		t, err := time.Parse(time.RFC3339, untilText)
		if err != nil {
			return w, fmt.Errorf("invalid --until %q (use RFC3339): %w", untilText, err)
		}
		w.until = t.UnixMilli()
		w.hasUntil = true
	}
	if sinceText != "" {
		ms, err := parseSince(sinceText, now)
		if err != nil {
			return w, err
		}
		w.since = ms
		w.hasSince = true
		if !w.hasUntil {
			w.until = now.UnixMilli()
			w.hasUntil = true
		}
	}
	if w.hasSince && w.hasUntil && w.until <= w.since {
		return w, fmt.Errorf("--until (%s) must be after --since (%s)",
			formatWindowTime(w.until), formatWindowTime(w.since))
	}
	return w, nil
}

func formatWindowTime(ms int64) string {
	return time.UnixMilli(ms).UTC().Format(time.RFC3339Nano)
}

// windowHeader 只在显式指定窗口时输出，避免全时段输出多一行噪声。
func windowHeader(w timeWindow) string {
	if !w.specified() {
		return ""
	}
	since, until := "-", "-"
	if w.hasSince {
		since = formatWindowTime(w.since)
	}
	if w.hasUntil {
		until = formatWindowTime(w.until)
	}
	return fmt.Sprintf("window since=%s until=%s", since, until)
}

// printWindow 在显式窗口时打印一行 header；全时段调用不产生输出。
func printWindow(w timeWindow) {
	if h := windowHeader(w); h != "" {
		fmt.Println(h)
	}
}

// stepSample 是一行 steps 样本。耗时与 token 各自带口径标记：
// latencyOK 表示该行计入耗时档位，tokenOK 表示 token 是可信单步原值。
// suspect 只影响耗时，不影响 token。
type stepSample struct {
	ts        int64
	agent     string
	kind      string
	total     sql.NullFloat64
	ttft      sql.NullFloat64
	model     sql.NullFloat64
	latencyOK bool
	tokenOK   bool
	inTok     sql.NullFloat64
	outTok    sql.NullFloat64
	suspect   bool
}

// loadSteps 读匹配样本。token 直接取记录层写入的单步原值，查询层不再对
// session 累计值做差分；hasTokenQuality=false 表示旧库还没迁移出该列。
func loadSteps(db *sql.DB, task, provider, model, kind, bucket string, w timeWindow) ([]stepSample, bool, error) {
	hasTokenQuality, err := stepsHasTokenQuality(db)
	if err != nil {
		return nil, false, err
	}
	cols, err := tableColumns(db, "steps")
	if err != nil {
		return nil, hasTokenQuality, err
	}
	intervalExpr := "CASE WHEN quality = 'bounded' THEN total_ms END"
	if cols["step_interval_ms"] {
		intervalExpr = "COALESCE(step_interval_ms, " + intervalExpr + ")"
	}
	modelExpr := "NULL"
	if cols["model_ms"] {
		modelExpr = "CASE WHEN quality = 'exact' THEN model_ms END"
	}
	query, args := buildStepsQuery(task, provider, model, kind, bucket, hasTokenQuality, w, intervalExpr, modelExpr)
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, hasTokenQuality, err
	}
	defer rows.Close()

	var out []stepSample
	for rows.Next() {
		var s stepSample
		var suspect, latencyOK, tokenOK int
		if err := rows.Scan(&s.ts, &s.agent, &s.kind, &s.total, &s.ttft, &s.model,
			&suspect, &latencyOK, &tokenOK, &s.inTok, &s.outTok); err != nil {
			return nil, hasTokenQuality, err
		}
		s.suspect = suspect == 1
		s.latencyOK = latencyOK == 1
		s.tokenOK = tokenOK == 1
		out = append(out, s)
	}
	return out, hasTokenQuality, rows.Err()
}

// resolveDBPath 与 TS 记录层一致：env > flag > XDG > ~/.local/share。
func resolveDBPath(flagPath string) string {
	if v := os.Getenv("OPENCODE_BUDGET_DB"); v != "" {
		return v
	}
	if flagPath != "" {
		return flagPath
	}
	base := os.Getenv("XDG_DATA_HOME")
	if base == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return ""
		}
		base = filepath.Join(home, ".local", "share")
	}
	return filepath.Join(base, "opencode-budget", "budget.db")
}

func openReadOnly(dbPath string) (*sql.DB, error) {
	if dbPath == "" {
		return nil, fmt.Errorf("db path 为空")
	}
	// mode=ro：只读打开，绝不建库、不写 WAL。
	dsn := "file:" + dbPath + "?mode=ro"
	return sql.Open("sqlite", dsn)
}

func usage() {
	fmt.Fprintf(os.Stderr, `budget - opencodebudget 主动查询层（只读 one-shot CLI）

用法：
  budget steps [--task build] [--provider ladder] [--model xxx] [--kind primary] [--ctx-bucket s|m|l]
               [--tokens] [--keep-suspect] [--since 3d|RFC3339] [--until RFC3339] [--db PATH]
  budget tools [--tool read] [--since 3d|RFC3339] [--until RFC3339] [--db PATH]
  budget stats [--tokens-only] [--sources] [--group-by kind|collector]
               [--since 3d|RFC3339] [--until RFC3339] [--db PATH]

ctx-bucket 按 context_chars 分档：s<30k, m=30k~120k, l>120k。
输出一行一组，只给耗时 exact/bounded 样本数与 p50/p90。
耗时统计要求 capture_version>=2 且 quality=exact|bounded；完成时间越过下一步
开始的样本默认剔除，行尾标 suspect_excluded。suspect 只比较时间窗内的相邻 step。
--tokens 只统计 token_quality=message|snapshot_delta 的单步原始值，不再对
session 累计值做差分；tok_in_n/tok_out_n 是有效 token 样本数，0 表示没有
可信样本（missing/ambiguous/legacy 不参与）。
stats --tokens-only 只输出 token_quality 分组计数，不跑耗时统计。
stats 额外输出 tool_health（completed/running/incomplete/other/timeout/after_only）；
stats --sources 追加按 kind/status/completion_source 的 V2+ 结算来源计数，
以及按 stop_reason 的采集实例停止原因计数，NULL 来源记为 unknown。
step_interval_ms 包含工具/权限等待；model_ms 只统计精确模型耗时，缺失显示 -。
stats --group-by 按请求类型或采集实例+类型显示健康状态、覆盖率和最老悬挂年龄。
--since 接受正的 Nd（如 3d）或 RFC3339；--until 只接受 RFC3339 且必须晚于
--since。两个都不给时统计全时段；给了任一参数时统计左闭右开 [since, until)，
并在结果前打印 window 行。stats 的计数、token、健康分组和采集实例汇总都使用
同一窗口；collector 汇总按与窗口有交集的实例统计。
`)
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "steps":
		runSteps(os.Args[2:])
	case "tools":
		runTools(os.Args[2:])
	case "stats":
		runStats(os.Args[2:])
	case "-h", "--help", "help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "未知子命令：%s\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func runSteps(args []string) {
	fs := flag.NewFlagSet("steps", flag.ExitOnError)
	task := fs.String("task", "", "任务类型（agent，如 build/plan），空=不限")
	provider := fs.String("provider", "", "渠道 ID，空=不限")
	model := fs.String("model", "", "模型 ID，空=不限")
	kind := fs.String("kind", "primary", "请求种类，空=不限")
	bucket := fs.String("ctx-bucket", "", "上下文分档 s|m|l，空=不限")
	tokens := fs.Bool("tokens", false, "额外打印可信单步 token 原值档位")
	keepSuspect := fs.Bool("keep-suspect", false, "保留疑似错位样本（默认剔除）")
	dbPath := fs.String("db", "", "库路径，默认走全局账本")
	sinceText := fs.String("since", "", "起始时间：3d 或 RFC3339")
	untilText := fs.String("until", "", "结束时间：RFC3339，默认现在")
	_ = fs.Parse(args)
	w, err := parseWindow(*sinceText, *untilText, time.Now())
	if err != nil {
		fatal(err)
	}

	db, err := openReadOnly(resolveDBPath(*dbPath))
	if err != nil {
		fatal(err)
	}
	defer db.Close()

	samples, hasTokenQuality, err := loadSteps(db, *task, *provider, *model, *kind, *bucket, w)
	if err != nil {
		fatal(err)
	}
	if *tokens && !hasTokenQuality {
		fmt.Fprintln(os.Stderr, "budget: steps 尚无 token_quality 列，--tokens 暂无可信单步 token（需等待记录层迁移）")
	}

	groups, order := aggregateSamples(samples, *keepSuspect)
	printWindow(w)
	if len(order) == 0 {
		fmt.Println("steps n=0（无匹配样本）")
		return
	}
	for _, a := range groups {
		fmt.Printf("steps %s n=%d step_interval_ms n=%d p50=%s p90=%s model_ms n=%d p50=%s p90=%s ttft_ms n=%d p50=%s p90=%s",
			a.label, a.n,
			len(a.total),
			ms(Percentile(a.total, 0.5)), ms(Percentile(a.total, 0.9)),
			len(a.model), ms(Percentile(a.model, 0.5)), ms(Percentile(a.model, 0.9)),
			len(a.ttft),
			ms(Percentile(a.ttft, 0.5)), ms(Percentile(a.ttft, 0.9)))
		if a.dropped > 0 {
			fmt.Printf(" suspect_excluded=%d", a.dropped)
		}
		if *tokens {
			fmt.Printf(" tok_in_n=%d tok_out_n=%d in_tok p50=%s p90=%s out_tok p50=%s p90=%s",
				len(a.tokIn), len(a.tokOut),
				ms(Percentile(a.tokIn, 0.5)), ms(Percentile(a.tokIn, 0.9)),
				ms(Percentile(a.tokOut, 0.5)), ms(Percentile(a.tokOut, 0.9)))
		}
		fmt.Println()
	}
}

func runTools(args []string) {
	fs := flag.NewFlagSet("tools", flag.ExitOnError)
	tool := fs.String("tool", "", "工具名，空=不限")
	dbPath := fs.String("db", "", "库路径，默认走全局账本")
	sinceText := fs.String("since", "", "起始时间：3d 或 RFC3339")
	untilText := fs.String("until", "", "结束时间：RFC3339，默认现在")
	_ = fs.Parse(args)
	w, err := parseWindow(*sinceText, *untilText, time.Now())
	if err != nil {
		fatal(err)
	}

	db, err := openReadOnly(resolveDBPath(*dbPath))
	if err != nil {
		fatal(err)
	}
	defer db.Close()

	query := `SELECT tool, duration_ms FROM tool_calls WHERE status = 'completed'`
	var qargs []any
	if *tool != "" {
		query += ` AND tool = ?`
		qargs = append(qargs, *tool)
	}
	if cond, wargs := w.where("ts"); cond != "" {
		query += ` AND ` + cond
		qargs = append(qargs, wargs...)
	}
	rows, err := db.Query(query, qargs...)
	if err != nil {
		fatal(err)
	}
	defer rows.Close()

	groups := map[string][]float64{}
	order := []string{}
	total := 0
	for rows.Next() {
		var name string
		var d sql.NullFloat64
		if err := rows.Scan(&name, &d); err != nil {
			fatal(err)
		}
		if _, ok := groups[name]; !ok {
			order = append(order, name)
		}
		total++
		if d.Valid {
			groups[name] = append(groups[name], d.Float64)
		}
	}
	if err := rows.Err(); err != nil {
		fatal(err)
	}
	printWindow(w)
	if total == 0 {
		fmt.Println("tools n=0（无匹配样本）")
		return
	}
	for _, name := range order {
		ds := groups[name]
		fmt.Printf("tools tool=%s n=%d duration_ms p50=%s p90=%s\n",
			name, len(ds), ms(Percentile(ds, 0.5)), ms(Percentile(ds, 0.9)))
	}
}

func runStats(args []string) {
	fs := flag.NewFlagSet("stats", flag.ExitOnError)
	dbPath := fs.String("db", "", "库路径，默认走全局账本")
	sinceText := fs.String("since", "", "起始时间：3d 或 RFC3339")
	untilText := fs.String("until", "", "结束时间：RFC3339，默认现在")
	tokensOnly := fs.Bool("tokens-only", false, "只输出 token_quality 分组计数")
	sourcesFlag := fs.Bool("sources", false, "额外输出 V2+ 结算来源计数（NULL 记为 unknown）")
	groupBy := fs.String("group-by", "", "健康统计分组 kind|collector，空=只输出汇总")
	_ = fs.Parse(args)
	w, err := parseWindow(*sinceText, *untilText, time.Now())
	if err != nil {
		fatal(err)
	}
	if *groupBy != "" && *groupBy != "kind" && *groupBy != "collector" {
		fatal(fmt.Errorf("无效 group-by：%s（应为 kind 或 collector）", *groupBy))
	}

	db, err := openReadOnly(resolveDBPath(*dbPath))
	if err != nil {
		fatal(err)
	}
	defer db.Close()

	quality, hasQuality, err := countTokenQuality(db, w)
	if err != nil {
		fatal(err)
	}
	printWindow(w)
	if *tokensOnly {
		if !hasQuality {
			fmt.Println("token_quality absent（steps 尚无该列）")
			return
		}
		fmt.Printf("token_quality %s\n", formatQualityCounts(quality))
		return
	}

	var steps, done, usable, streaming, incomplete, legacy, sessions, tools int
	if steps, err = countRows(db, "steps", w, ""); err != nil {
		fatal(err)
	}
	if done, err = countRows(db, "steps", w, `status = 'completed'`); err != nil {
		fatal(err)
	}
	if streaming, err = countRows(db, "steps", w, `status = 'streaming'`); err != nil {
		fatal(err)
	}
	if incomplete, err = countRows(db, "steps", w, `status = 'incomplete'`); err != nil {
		fatal(err)
	}
	if legacy, err = countRows(db, "steps", w, `capture_version < 2 OR quality = 'legacy'`); err != nil {
		fatal(err)
	}
	if usable, err = countRows(db, "steps", w, `status = 'completed' AND capture_version >= 2 AND quality IN ('exact', 'bounded')`); err != nil {
		fatal(err)
	}
	suspect, err := countSuspect(db, w)
	if err != nil {
		fatal(err)
	}
	if sessions, err = countDistinct(db, "steps", "session_id", w); err != nil {
		fatal(err)
	}
	if tools, err = countRows(db, "tool_calls", w, ""); err != nil {
		fatal(err)
	}

	line := fmt.Sprintf("stats steps=%d completed=%d usable=%d streaming=%d incomplete=%d legacy=%d suspect=%d sessions=%d tool_calls=%d",
		steps, done, usable, streaming, incomplete, legacy, suspect, sessions, tools)
	if hasQuality {
		line += " token_quality=" + formatQualityCounts(quality)
	} else {
		line += " token_quality=absent"
	}

	summary, hasCollector, err := collectorStats(db, w)
	if err != nil {
		fatal(err)
	}
	if !hasCollector {
		line += " collector_runs=absent"
	} else {
		lastHeartbeat := "-"
		if summary.lastHeartbeat.Valid {
			lastHeartbeat = fmt.Sprintf("%d", summary.lastHeartbeat.Int64)
		}
		line += fmt.Sprintf(" collector_runs=%d collector_machines=%d collector_active=%d collector_duplicate_events=%d collector_out_of_order_events=%d collector_last_heartbeat_ms=%s",
			summary.runs, summary.machines, summary.active,
			summary.duplicateEvents, summary.outOfOrderEvents, lastHeartbeat)
	}

	fmt.Println(line, "db="+resolveDBPath(*dbPath))
	if health, ok, err := loadToolHealth(db, w); err != nil {
		fatal(err)
	} else if ok {
		fmt.Printf("tool_health total=%d completed=%d running=%d incomplete=%d other=%d timeout=%d after_only=%d\n",
			health.total, health.completed, health.running, health.incomplete,
			health.other, health.timeout, health.afterOnly)
	}
	if *sourcesFlag {
		sources, hasSources, err := countCompletionSources(db, w)
		if err != nil {
			fatal(err)
		}
		switch {
		case !hasSources:
			fmt.Println("sources absent（steps 尚无 completion_source/capture_version 列）")
		case len(sources) == 0:
			fmt.Println("sources n=0（无匹配样本）")
		default:
			for _, s := range sources {
				fmt.Printf("sources kind=%s status=%s source=%s n=%d\n",
					s.Kind, s.Status, s.Source, s.N)
			}
		}
		if stops, ok, err := countCollectorStops(db, w); err != nil {
			fatal(err)
		} else if !ok {
			fmt.Println("collector_stop_reason absent（collector_runs 尚无 stop_reason 列）")
		} else if len(stops) == 0 {
			fmt.Println("collector_stops n=0（无匹配实例）")
		} else {
			for _, s := range stops {
				fmt.Printf("collector_stop reason=%s n=%d\n", s.Reason, s.N)
			}
		}
	}
	if *groupBy != "" {
		if err := printHealth(db, *groupBy, time.Now().UnixMilli(), w); err != nil {
			fatal(err)
		}
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "budget:", err)
	os.Exit(1)
}
