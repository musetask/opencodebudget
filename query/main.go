// Package main 实现 budget 查询层 V1：one-shot 只读 CLI。
//
// 只读保证：sqlite 以 mode=ro 打开，程序内只有 SELECT。
// 输出保持紧凑：一组一行，只给 p50/p90 档位，不倒原始数据。
package main

import (
	"database/sql"
	"flag"
	"fmt"
	"os"
	"path/filepath"
)

// stepSample 是一行 steps 样本：token 已转成单步差值，suspect 标记疑似错位。
type stepSample struct {
	ts      int64
	agent   string
	kind    string
	total   sql.NullFloat64
	ttft    sql.NullFloat64
	dIn     sql.NullFloat64
	dOut    sql.NullFloat64
	suspect bool
}

// loadSteps 读匹配样本。token 的累计→单步换算在 SQL 里做（见 stepsCTE），
// 这里只负责搬运，方便测试。
func loadSteps(db *sql.DB, task, provider, model, kind, bucket string) ([]stepSample, error) {
	query, args := buildStepsQuery(task, provider, model, kind, bucket)
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []stepSample
	for rows.Next() {
		var s stepSample
		var suspect int
		if err := rows.Scan(&s.ts, &s.agent, &s.kind, &s.total, &s.ttft, &suspect, &s.dIn, &s.dOut); err != nil {
			return nil, err
		}
		s.suspect = suspect == 1
		out = append(out, s)
	}
	return out, rows.Err()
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
               [--tokens] [--keep-suspect] [--db PATH]
  budget tools [--tool read] [--db PATH]
  budget stats [--db PATH]

ctx-bucket 按 context_chars 分档：s<30k, m=30k~120k, l>120k。
输出一行一组，只给 V2 exact/bounded 样本数与 p50/p90。
token 由 session 累计计数在查询时换算成单步差值；完成时间越过下一步开始的样本默认
剔除，行尾标 suspect_excluded；V1 legacy、streaming、incomplete 不参与。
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
	tokens := fs.Bool("tokens", false, "额外打印单步 token 差值档位")
	keepSuspect := fs.Bool("keep-suspect", false, "保留疑似错位样本（默认剔除）")
	dbPath := fs.String("db", "", "库路径，默认走全局账本")
	_ = fs.Parse(args)

	db, err := openReadOnly(resolveDBPath(*dbPath))
	if err != nil {
		fatal(err)
	}
	defer db.Close()

	samples, err := loadSteps(db, *task, *provider, *model, *kind, *bucket)
	if err != nil {
		fatal(err)
	}

	type agg struct {
		n       int
		dropped int
		total   []float64
		ttft    []float64
		inTok   []float64
		outTok  []float64
	}
	groups := map[string]*agg{}
	order := []string{}
	for _, s := range samples {
		label := "task=" + s.agent + " kind=" + s.kind
		a := groups[label]
		if a == nil {
			a = &agg{}
			groups[label] = a
			order = append(order, label)
		}
		if s.suspect && !*keepSuspect {
			a.dropped++
			continue
		}
		a.n++
		if s.total.Valid {
			a.total = append(a.total, s.total.Float64)
		}
		if s.ttft.Valid {
			a.ttft = append(a.ttft, s.ttft.Float64)
		}
		if s.dIn.Valid {
			a.inTok = append(a.inTok, s.dIn.Float64)
		}
		if s.dOut.Valid {
			a.outTok = append(a.outTok, s.dOut.Float64)
		}
	}
	if len(order) == 0 {
		fmt.Println("steps n=0（无匹配样本）")
		return
	}
	for _, label := range order {
		a := groups[label]
		fmt.Printf("steps %s n=%d total_ms p50=%s p90=%s ttft_ms p50=%s p90=%s",
			label, a.n,
			ms(Percentile(a.total, 0.5)), ms(Percentile(a.total, 0.9)),
			ms(Percentile(a.ttft, 0.5)), ms(Percentile(a.ttft, 0.9)))
		if a.dropped > 0 {
			fmt.Printf(" suspect_excluded=%d", a.dropped)
		}
		if *tokens {
			fmt.Printf(" in_tok p50=%s p90=%s out_tok p50=%s p90=%s",
				ms(Percentile(a.inTok, 0.5)), ms(Percentile(a.inTok, 0.9)),
				ms(Percentile(a.outTok, 0.5)), ms(Percentile(a.outTok, 0.9)))
		}
		fmt.Println()
	}
}

func runTools(args []string) {
	fs := flag.NewFlagSet("tools", flag.ExitOnError)
	tool := fs.String("tool", "", "工具名，空=不限")
	dbPath := fs.String("db", "", "库路径，默认走全局账本")
	_ = fs.Parse(args)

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
	_ = fs.Parse(args)

	db, err := openReadOnly(resolveDBPath(*dbPath))
	if err != nil {
		fatal(err)
	}
	defer db.Close()

	var steps, done, usable, streaming, incomplete, legacy, sessions, tools int
	if err := db.QueryRow(`SELECT COUNT(*) FROM steps`).Scan(&steps); err != nil {
		fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM steps WHERE status = 'completed'`).Scan(&done); err != nil {
		fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM steps WHERE status = 'streaming'`).Scan(&streaming); err != nil {
		fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM steps WHERE status = 'incomplete'`).Scan(&incomplete); err != nil {
		fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM steps WHERE capture_version < 2 OR quality = 'legacy'`).Scan(&legacy); err != nil {
		fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM steps WHERE status = 'completed' AND capture_version >= 2 AND quality IN ('exact', 'bounded')`).Scan(&usable); err != nil {
		fatal(err)
	}
	suspect, err := countSuspect(db)
	if err != nil {
		fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(DISTINCT session_id) FROM steps`).Scan(&sessions); err != nil {
		fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM tool_calls`).Scan(&tools); err != nil {
		fatal(err)
	}
	fmt.Printf("stats steps=%d completed=%d usable=%d streaming=%d incomplete=%d legacy=%d suspect=%d sessions=%d tool_calls=%d db=%s\n",
		steps, done, usable, streaming, incomplete, legacy, suspect, sessions, tools, resolveDBPath(*dbPath))
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "budget:", err)
	os.Exit(1)
}
