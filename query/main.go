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
// suspect 只影响耗时，不影响 token；cacheOK 与 tokenOK 同一白名单。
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
	cacheOK   bool
	cacheRead sql.NullFloat64
	suspect   bool
}

// loadSteps 是默认视图：同一 (session_id, message_id) 的重试行只保留一条。
func loadSteps(db *sql.DB, task, provider, model, kind, bucket string, w timeWindow) ([]stepSample, bool, error) {
	return loadStepsWith(db, task, provider, model, kind, bucket, w, true)
}

// loadStepsWith 读匹配样本。token 直接取记录层写入的单步原值，查询层不再对
// session 累计值做差分；hasTokenQuality=false 表示旧库还没迁移出该列。
// dedupe=false 时保留重试原始视图（--keep-duplicates）。
func loadStepsWith(db *sql.DB, task, provider, model, kind, bucket string, w timeWindow, dedupe bool, filters ...statFilter) ([]stepSample, bool, error) {
	cols, err := tableColumns(db, "steps")
	if err != nil {
		return nil, false, err
	}
	hasTokenQuality := cols["token_quality"]
	intervalExpr := "CASE WHEN quality = 'bounded' THEN total_ms END"
	if cols["step_interval_ms"] {
		intervalExpr = "COALESCE(step_interval_ms, " + intervalExpr + ")"
	}
	modelExpr := "NULL"
	if cols["model_ms"] {
		modelExpr = "CASE WHEN quality = 'exact' THEN model_ms END"
	}
	opts := stepQueryOptions{
		hasTokenQuality: hasTokenQuality,
		hasCacheRead:    cols["cache_read"],
		dedupe:          dedupe && cols["message_id"],
		machine:         firstFilter(filters).machine,
	}
	query, args := buildStepsQuery(task, provider, model, kind, bucket, opts, w, intervalExpr, modelExpr)
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, hasTokenQuality, err
	}
	defer rows.Close()

	var out []stepSample
	for rows.Next() {
		var s stepSample
		var suspect, latencyOK, tokenOK, cacheOK int
		if err := rows.Scan(&s.ts, &s.agent, &s.kind, &s.total, &s.ttft, &s.model,
			&suspect, &latencyOK, &tokenOK, &s.inTok, &s.outTok,
			&cacheOK, &s.cacheRead); err != nil {
			return nil, hasTokenQuality, err
		}
		s.suspect = suspect == 1
		s.latencyOK = latencyOK == 1
		s.tokenOK = tokenOK == 1
		s.cacheOK = cacheOK == 1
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
               [--bucket day|hour] [--tokens] [--keep-suspect] [--keep-duplicates] [--machine ID]
               [--since 3d|RFC3339] [--until RFC3339] [--db PATH]
  budget tools [--tool read] [--group exec|wait|all] [--machine ID]
               [--since 3d|RFC3339] [--until RFC3339] [--db PATH]
  budget stats [--tokens-only] [--sources] [--title] [--group-by kind|collector] [--bucket day|hour]
                [--machine ID] [--since 3d|RFC3339] [--until RFC3339] [--db PATH]
  budget predictions [--kind primary] [--source SOURCE] [--machine ID]
                [--since 3d|RFC3339] [--until RFC3339] [--db PATH]
  budget prune [--older-than 30d|RFC3339] [--dry-run] [--yes] [--db PATH]

prune 是唯一写库的命令：按保留期删除 steps/tool_calls/usage_snapshots/
event_shapes/collector_runs 的历史行。默认 dry-run（以只读方式打开），只
打印每张表将删除的行数；加 --yes 才会在事务里真正删除，且只按时间列删行，
不改任何 quality/token_quality/completion_source 字段。collector_runs 只删
已停止且早于保留期的实例，仍被保留期内的 steps/tool_calls/usage_snapshots
引用的 run_id 会保留。缺表/缺列时该表跳过并输出 skipped。

ctx-bucket 按 context_chars 分档：s<30k, m=30k~120k, l>120k。
--machine 按采集机器指纹过滤 steps/tools/stats 的统计口径。
tools 默认只列普通执行工具（--group exec）；question/permission/subagent 等
交互/等待工具用 --group wait 单列，--group all 输出全部并带 interactive=0|1。
--bucket 按 ts 归到 UTC day|hour 桶；stats 在显式窗口下会补齐空桶。
steps 默认按 (session_id, message_id) 去重：同一 message 只保留一条，优先
quality=exact，否则取最新 ts；--keep-duplicates 输出重试原始视图。旧库缺
message_id 列时自动退回去重前行为。
输出一行一组，只给耗时 exact/bounded 样本数与 p50/p90。
耗时统计要求 capture_version>=2 且 quality=exact|bounded；完成时间越过下一步
开始的样本默认剔除，行尾标 suspect_excluded。suspect 只比较时间窗内的相邻 step。
--tokens 只统计 token_quality=message|snapshot_delta 的单步原始值，不再对
session 累计值做差分；tok_in_n/tok_out_n 是有效 token 样本数，0 表示没有
可信样本（missing/ambiguous/legacy 不参与）。cache_read_n 与 cache_ratio 跟随
同一白名单，ratio=cache_read/(input+cache_read)，无样本时显示 -。
stats --tokens-only 只输出 token_quality 分组计数，不跑耗时统计。
stats 额外输出 tool_health（completed/running/incomplete/other/timeout/after_only）
和一行 ops（db/wal 大小、event_shapes 行数、runs_per_day、overlapping_runs）。
stats --sources 追加按 kind/status/completion_source 的 V2+ 结算来源计数，
以及按 stop_reason 的采集实例停止原因计数，NULL 来源记为 unknown。
stats --title 单独输出 kind=title 的完成率、响应体可观测率和 title_* 来源计数，
不与 primary 的健康率混算。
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
	case "predictions":
		runPredictions(os.Args[2:])
	case "prune":
		runPrune(os.Args[2:])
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
	timeBucket := fs.String("bucket", "", "按 day|hour 时间桶分组，空=不分桶")
	machine := fs.String("machine", "", "机器指纹，空=不限")
	tokens := fs.Bool("tokens", false, "额外打印可信单步 token 与 cache 档位")
	keepSuspect := fs.Bool("keep-suspect", false, "保留疑似错位样本（默认剔除）")
	keepDuplicates := fs.Bool("keep-duplicates", false, "保留同 message 重试行（默认按 message 去重）")
	dbPath := fs.String("db", "", "库路径，默认走全局账本")
	sinceText := fs.String("since", "", "起始时间：3d 或 RFC3339")
	untilText := fs.String("until", "", "结束时间：RFC3339，默认现在")
	_ = fs.Parse(args)
	if !validBucket(*timeBucket) {
		fatal(fmt.Errorf("无效 bucket：%s（应为 day 或 hour）", *timeBucket))
	}
	w, err := parseWindow(*sinceText, *untilText, time.Now())
	if err != nil {
		fatal(err)
	}

	db, err := openReadOnly(resolveDBPath(*dbPath))
	if err != nil {
		fatal(err)
	}
	defer db.Close()

	samples, hasTokenQuality, err := loadStepsWith(db, *task, *provider, *model, *kind, *bucket, w, !*keepDuplicates,
		statFilter{machine: *machine})
	if err != nil {
		fatal(err)
	}
	if *tokens && !hasTokenQuality {
		fmt.Fprintln(os.Stderr, "budget: steps 尚无 token_quality 列，--tokens 暂无可信单步 token（需等待记录层迁移）")
	}

	groups, order := aggregateSamplesWithBucket(samples, *keepSuspect, *timeBucket)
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
			fmt.Printf(" tok_in_n=%d tok_out_n=%d in_tok p50=%s p90=%s out_tok p50=%s p90=%s cache_read_n=%d cache_read p50=%s p90=%s cache_ratio=%s",
				len(a.tokIn), len(a.tokOut),
				num(Percentile(a.tokIn, 0.5)), num(Percentile(a.tokIn, 0.9)),
				num(Percentile(a.tokOut, 0.5)), num(Percentile(a.tokOut, 0.9)),
				len(a.cache),
				num(Percentile(a.cache, 0.5)), num(Percentile(a.cache, 0.9)),
				cacheRatio(a.cache, a.cacheDenom))
		}
		fmt.Println()
	}
}

// waitTools 是交互/等待类工具：耗时主要是等人或等外部代理，不能混进普通
// 工具的执行耗时档位。名单按实测工具名维护。
var waitTools = map[string]bool{
	"question":           true, // 等用户回答
	"permission":         true, // 等权限确认
	"request_permission": true,
	"ask":                true,
	"confirm":            true,
	"elicitation":        true,
	"input":              true,
	"subagent":           true, // 等子代理完成
}

func isWaitTool(name string) bool { return waitTools[name] }

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

// toolDurations 是 tools 命令的聚合结果：按工具名分组，interactive 由调用方
// 用 isWaitTool 判定。
type toolDurations struct {
	order  []string
	groups map[string][]float64
	total  int
}

// loadToolDurations 读取 completed 工具的实际耗时。group 控制交互/等待工具的
// 纳入口径，machine 非空时只统计该机器。
func loadToolDurations(db *sql.DB, tool, group string, w timeWindow, filters ...statFilter) (toolDurations, error) {
	out := toolDurations{groups: map[string][]float64{}}
	query := `SELECT tool, duration_ms FROM tool_calls WHERE status = 'completed'`
	var args []any
	if tool != "" {
		query += ` AND tool = ?`
		args = append(args, tool)
	}
	if cond, wargs := w.where("ts"); cond != "" {
		query += ` AND ` + cond
		args = append(args, wargs...)
	}
	if cond, fargs := firstFilter(filters).cond("machine"); cond != "" {
		query += ` AND ` + cond
		args = append(args, fargs...)
	}
	rows, err := db.Query(query, args...)
	if err != nil {
		return out, err
	}
	defer rows.Close()

	for rows.Next() {
		var name string
		var d sql.NullFloat64
		if err := rows.Scan(&name, &d); err != nil {
			return out, err
		}
		wait := isWaitTool(name)
		if (group == "exec" && wait) || (group == "wait" && !wait) {
			continue
		}
		if _, ok := out.groups[name]; !ok {
			out.order = append(out.order, name)
		}
		out.total++
		if d.Valid {
			out.groups[name] = append(out.groups[name], d.Float64)
		}
	}
	return out, rows.Err()
}

func runTools(args []string) {
	fs := flag.NewFlagSet("tools", flag.ExitOnError)
	tool := fs.String("tool", "", "工具名，空=不限")
	group := fs.String("group", "exec", "工具分组：exec=普通执行，wait=交互/等待，all=全部")
	machine := fs.String("machine", "", "机器指纹，空=不限")
	dbPath := fs.String("db", "", "库路径，默认走全局账本")
	sinceText := fs.String("since", "", "起始时间：3d 或 RFC3339")
	untilText := fs.String("until", "", "结束时间：RFC3339，默认现在")
	_ = fs.Parse(args)
	if *group != "exec" && *group != "wait" && *group != "all" {
		fatal(fmt.Errorf("无效 group：%s（应为 exec、wait 或 all）", *group))
	}
	w, err := parseWindow(*sinceText, *untilText, time.Now())
	if err != nil {
		fatal(err)
	}

	db, err := openReadOnly(resolveDBPath(*dbPath))
	if err != nil {
		fatal(err)
	}
	defer db.Close()

	results, err := loadToolDurations(db, *tool, *group, w, statFilter{machine: *machine})
	if err != nil {
		fatal(err)
	}
	printWindow(w)
	if results.total == 0 {
		fmt.Println("tools n=0（无匹配样本）")
		return
	}
	for _, name := range results.order {
		ds := results.groups[name]
		fmt.Printf("tools tool=%s interactive=%d n=%d duration_ms p50=%s p90=%s\n",
			name, boolInt(isWaitTool(name)), len(ds), ms(Percentile(ds, 0.5)), ms(Percentile(ds, 0.9)))
	}
}

func runPredictions(args []string) {
	fs := flag.NewFlagSet("predictions", flag.ExitOnError)
	kind := fs.String("kind", "", "请求种类，空=不限")
	source := fs.String("source", "", "预测分组来源，空=不限")
	machine := fs.String("machine", "", "机器指纹，空=不限")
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
	samples, exists, err := loadPredictionSamples(db, w, statFilter{machine: *machine}, *kind, *source)
	if err != nil {
		fatal(err)
	}
	printWindow(w)
	if !exists {
		fmt.Println("predictions absent（step_predictions 尚不存在）")
		return
	}
	if len(samples) == 0 {
		fmt.Println("predictions n=0（无匹配样本）")
		return
	}
	for _, a := range aggregatePredictions(samples) {
		fmt.Printf("predictions group=%s n=%d unavailable=%d low_confidence=%d model_ms_n=%d model_abs_error_p50=%s model_p90_coverage=%s step_interval_n=%d step_interval_abs_error_p50=%s step_interval_p90_coverage=%s input_token_n=%d input_abs_error_p50=%s output_token_n=%d output_abs_error_p50=%s\n",
			a.key, a.total, a.unavailable, a.lowConfidence, len(a.model), num(Percentile(a.modelAbs, .5)), pct(a.modelWithinP90, len(a.model)), len(a.interval), num(Percentile(a.intervalAbs, .5)), pct(a.intervalWithinP90, len(a.interval)), len(a.input), num(Percentile(a.inputAbs, .5)), len(a.output), num(Percentile(a.outputAbs, .5)))
	}
}

func runStats(args []string) {
	fs := flag.NewFlagSet("stats", flag.ExitOnError)
	dbPath := fs.String("db", "", "库路径，默认走全局账本")
	sinceText := fs.String("since", "", "起始时间：3d 或 RFC3339")
	untilText := fs.String("until", "", "结束时间：RFC3339，默认现在")
	tokensOnly := fs.Bool("tokens-only", false, "只输出 token_quality 分组计数")
	sourcesFlag := fs.Bool("sources", false, "额外输出 V2+ 结算来源计数（NULL 记为 unknown）")
	titleFlag := fs.Bool("title", false, "额外输出 kind=title 的独立完成率与来源计数")
	groupBy := fs.String("group-by", "", "健康统计分组 kind|collector，空=只输出汇总")
	timeBucket := fs.String("bucket", "", "按 day|hour 时间桶输出计数，空=不分桶")
	machine := fs.String("machine", "", "机器指纹，空=不限")
	_ = fs.Parse(args)
	w, err := parseWindow(*sinceText, *untilText, time.Now())
	if err != nil {
		fatal(err)
	}
	if *groupBy != "" && *groupBy != "kind" && *groupBy != "collector" {
		fatal(fmt.Errorf("无效 group-by：%s（应为 kind 或 collector）", *groupBy))
	}
	if !validBucket(*timeBucket) {
		fatal(fmt.Errorf("无效 bucket：%s（应为 day 或 hour）", *timeBucket))
	}
	filter := statFilter{machine: *machine}

	db, err := openReadOnly(resolveDBPath(*dbPath))
	if err != nil {
		fatal(err)
	}
	defer db.Close()

	quality, hasQuality, err := countTokenQuality(db, w, filter)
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
	if steps, err = countRows(db, "steps", w, "", filter); err != nil {
		fatal(err)
	}
	if done, err = countRows(db, "steps", w, `status = 'completed'`, filter); err != nil {
		fatal(err)
	}
	if streaming, err = countRows(db, "steps", w, `status = 'streaming'`, filter); err != nil {
		fatal(err)
	}
	if incomplete, err = countRows(db, "steps", w, `status = 'incomplete'`, filter); err != nil {
		fatal(err)
	}
	if legacy, err = countRows(db, "steps", w, `capture_version < 2 OR quality = 'legacy'`, filter); err != nil {
		fatal(err)
	}
	if usable, err = countRows(db, "steps", w, `status = 'completed' AND capture_version >= 2 AND quality IN ('exact', 'bounded')`, filter); err != nil {
		fatal(err)
	}
	suspect, err := countSuspect(db, w, filter)
	if err != nil {
		fatal(err)
	}
	if sessions, err = countDistinct(db, "steps", "session_id", w, filter); err != nil {
		fatal(err)
	}
	if tools, err = countRows(db, "tool_calls", w, "", filter); err != nil {
		fatal(err)
	}

	line := fmt.Sprintf("stats steps=%d completed=%d usable=%d streaming=%d incomplete=%d legacy=%d suspect=%d sessions=%d tool_calls=%d",
		steps, done, usable, streaming, incomplete, legacy, suspect, sessions, tools)
	if hasQuality {
		line += " token_quality=" + formatQualityCounts(quality)
	} else {
		line += " token_quality=absent"
	}

	summary, hasCollector, err := collectorStats(db, w, filter)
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
	if ops, err := loadOpsMetrics(db, resolveDBPath(*dbPath), w, time.Now().UnixMilli(), filter); err != nil {
		fatal(err)
	} else {
		fmt.Printf("ops db_size_bytes=%s wal_size_bytes=%s event_shapes_rows=%s runs_per_day=%s overlapping_runs=%s\n",
			dashInt(ops.dbSizeBytes), dashInt(ops.walSizeBytes), dashInt(ops.shapesRows),
			dashRate(ops.runsPerDay), dashInt(ops.overlaps))
	}
	if health, ok, err := loadToolHealth(db, w, filter); err != nil {
		fatal(err)
	} else if ok {
		fmt.Printf("tool_health total=%d completed=%d running=%d incomplete=%d other=%d timeout=%d after_only=%d\n",
			health.total, health.completed, health.running, health.incomplete,
			health.other, health.timeout, health.afterOnly)
	}
	if *sourcesFlag {
		sources, hasSources, err := countCompletionSources(db, w, filter)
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
		if stops, ok, err := countCollectorStops(db, w, filter); err != nil {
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
	if *titleFlag {
		health, ok, err := loadTitleHealth(db, w, filter)
		if err != nil {
			fatal(err)
		}
		switch {
		case !ok:
			fmt.Println("title absent（steps 尚无 completion_source 列）")
		case health.total == 0:
			fmt.Println("title n=0（无匹配样本）")
		default:
			fmt.Printf("title total=%d completed=%d incomplete=%d completion_rate=%s body_observable=%d body_rate=%s\n",
				health.total, health.completed, health.incomplete,
				dashPct(health.completed, health.total),
				health.bodyObservable, dashPct(health.bodyObservable, health.total))
			sources, ok, err := countCompletionSourcesFor(db, "title", w, filter)
			if err != nil {
				fatal(err)
			}
			if !ok {
				fmt.Println("title_source absent（steps 尚无 completion_source 列）")
				break
			}
			for _, s := range sources {
				fmt.Printf("title_source status=%s source=%s n=%d\n", s.Status, s.Source, s.N)
			}
		}
	}
	if *groupBy != "" {
		if err := printHealth(db, *groupBy, time.Now().UnixMilli(), w, filter); err != nil {
			fatal(err)
		}
	}
	if *timeBucket != "" {
		dedupe, err := stepsSupportsMessageDedup(db)
		if err != nil {
			fatal(err)
		}
		buckets, err := loadBucketStats(db, *timeBucket, w, dedupe, filter)
		if err != nil {
			fatal(err)
		}
		if len(buckets) == 0 {
			fmt.Println("stats_bucket n=0（无匹配样本）")
		}
		for _, b := range buckets {
			fmt.Printf("stats_bucket bucket=%s steps=%d completed=%d usable=%d streaming=%d incomplete=%d legacy=%d suspect=%d tool_calls=%d\n",
				b.Bucket, b.Steps, b.Completed, b.Usable, b.Streaming,
				b.Incomplete, b.Legacy, b.Suspect, b.ToolCalls)
		}
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "budget:", err)
	os.Exit(1)
}
