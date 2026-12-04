// prune.go 是查询层唯一的写库入口：按保留期删除历史行。
//
// 安全约束：
//   - 默认只做 dry-run（不给 --yes 不写库），dry-run 以 mode=ro 打开；
//   - 只按时间列删行，不修改 quality/token_quality/completion_source 等历史字段；
//   - 缺表/缺列时跳过该表，不把“列不存在”当成 0 行；
//   - 所有删除在一个事务里执行，失败整体回滚。
package main

import (
	"database/sql"
	"flag"
	"fmt"
	"os"
	"time"
)

// pruneTarget 描述一张表的保留期口径。where 由计划阶段拼出，计数和删除共用，
// 保证 dry-run 与实际删除的行数一致。
type pruneTarget struct {
	table string
	// column 是保留期依据的时间列；缺列时整张表跳过。
	column string
	// where/args 是计划阶段生成的删除条件。
	where string
	args  []any
	// skip 非空表示无法处理该表（缺表/缺列）。
	skip string
}

// pruneRow 是一张表的结果行。
type pruneRow struct {
	table string
	rows  int64
	skip  string
}

// prunePlan 根据 cutoff（毫秒，含边界外）生成各表的删除条件。
// 条件统一是 `column < cutoff`：等于 cutoff 的行保留。
func prunePlan(db *sql.DB, cutoff int64) ([]*pruneTarget, error) {
	targets := []*pruneTarget{
		{table: "steps", column: "ts"},
		{table: "tool_calls", column: "ts"},
		{table: "usage_snapshots", column: "created"},
		{table: "event_shapes", column: "last_seen_at"},
	}
	for _, t := range targets {
		ok, err := tableExists(db, t.table)
		if err != nil {
			return nil, err
		}
		if !ok {
			t.skip = "missing_table"
			continue
		}
		cols, err := tableColumns(db, t.table)
		if err != nil {
			return nil, err
		}
		if !cols[t.column] {
			t.skip = "missing_column:" + t.column
			continue
		}
		t.where = t.column + " < ?"
		t.args = []any{cutoff}
	}

	runs, err := planCollectorRuns(db, cutoff)
	if err != nil {
		return nil, err
	}
	targets = append(targets, runs)
	return targets, nil
}

// planCollectorRuns 只删“已停止且早于保留期”的实例，并保留仍被保留期内的
// steps/tool_calls/usage_snapshots 引用的 run_id。引用条件只看保留下来的行
// （时间列 >= cutoff），因此 dry-run 计数与先删子表后的实际删除数一致。
func planCollectorRuns(db *sql.DB, cutoff int64) (*pruneTarget, error) {
	t := &pruneTarget{table: "collector_runs", column: "stopped_at"}
	ok, err := tableExists(db, "collector_runs")
	if err != nil {
		return nil, err
	}
	if !ok {
		t.skip = "missing_table"
		return t, nil
	}
	cols, err := tableColumns(db, "collector_runs")
	if err != nil {
		return nil, err
	}
	if !cols["stopped_at"] {
		t.skip = "missing_column:stopped_at"
		return t, nil
	}

	where := "stopped_at IS NOT NULL AND stopped_at < ?"
	args := []any{cutoff}
	for _, ref := range []struct{ table, column string }{
		{"steps", "ts"},
		{"tool_calls", "ts"},
		{"usage_snapshots", "created"},
	} {
		ok, err := tableExists(db, ref.table)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		refCols, err := tableColumns(db, ref.table)
		if err != nil {
			return nil, err
		}
		if !refCols["collector_run_id"] || !refCols[ref.column] {
			continue
		}
		where += " AND run_id NOT IN (SELECT collector_run_id FROM " + ref.table +
			" WHERE collector_run_id IS NOT NULL AND " + ref.column + " >= ?)"
		args = append(args, cutoff)
	}
	t.where = where
	t.args = args
	return t, nil
}

// pruneRowCounts 只读统计各表将删除的行数（dry-run）。
func pruneRowCounts(db *sql.DB, targets []*pruneTarget) ([]pruneRow, error) {
	out := make([]pruneRow, 0, len(targets))
	for _, t := range targets {
		if t.skip != "" {
			out = append(out, pruneRow{table: t.table, skip: t.skip})
			continue
		}
		var n int64
		if err := db.QueryRow("SELECT COUNT(*) FROM "+t.table+" WHERE "+t.where, t.args...).Scan(&n); err != nil {
			return nil, fmt.Errorf("统计 %s: %w", t.table, err)
		}
		out = append(out, pruneRow{table: t.table, rows: n})
	}
	return out, nil
}

// pruneApply 在一个事务里执行删除，返回每张表的实际删除行数。
func pruneApply(db *sql.DB, targets []*pruneTarget) ([]pruneRow, error) {
	tx, err := db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	out := make([]pruneRow, 0, len(targets))
	for _, t := range targets {
		if t.skip != "" {
			out = append(out, pruneRow{table: t.table, skip: t.skip})
			continue
		}
		res, err := tx.Exec("DELETE FROM "+t.table+" WHERE "+t.where, t.args...)
		if err != nil {
			return nil, fmt.Errorf("删除 %s: %w", t.table, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, fmt.Errorf("读取 %s 删除行数: %w", t.table, err)
		}
		out = append(out, pruneRow{table: t.table, rows: n})
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}

// openReadWrite 是唯一允许写的打开方式，供 prune 使用。
func openReadWrite(dbPath string) (*sql.DB, error) {
	if dbPath == "" {
		return nil, fmt.Errorf("db path 为空")
	}
	if _, err := os.Stat(dbPath); err != nil {
		return nil, fmt.Errorf("账本不存在：%s: %w", dbPath, err)
	}
	db, err := sql.Open("sqlite", "file:"+dbPath)
	if err != nil {
		return nil, err
	}
	// 采集器可能同时在写：等锁而不是立刻失败。
	if _, err := db.Exec("PRAGMA busy_timeout = 5000"); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func runPrune(args []string) {
	fs := flag.NewFlagSet("prune", flag.ExitOnError)
	olderThan := fs.String("older-than", "30d", "保留期：正的 Nd 或 RFC3339 截止点")
	dryRun := fs.Bool("dry-run", false, "只统计将删除的行数，不改账本")
	yes := fs.Bool("yes", false, "确认执行删除（未给 --yes 时按 dry-run 处理）")
	dbPath := fs.String("db", "", "库路径，默认走全局账本")
	_ = fs.Parse(args)

	if *dryRun && *yes {
		fatal(fmt.Errorf("--dry-run 与 --yes 互斥"))
	}
	cutoff, err := parseSince(*olderThan, time.Now())
	if err != nil {
		fatal(err)
	}
	path := resolveDBPath(*dbPath)

	commit := *yes
	mode := "dry-run"
	if commit {
		mode = "delete"
	}
	fmt.Printf("prune mode=%s older-than=%s cutoff=%s db=%s\n",
		mode, *olderThan, formatWindowTime(cutoff), path)

	var db *sql.DB
	if commit {
		db, err = openReadWrite(path)
	} else {
		db, err = openReadOnly(path)
	}
	if err != nil {
		fatal(err)
	}
	defer db.Close()

	targets, err := prunePlan(db, cutoff)
	if err != nil {
		fatal(err)
	}
	var rows []pruneRow
	if commit {
		rows, err = pruneApply(db, targets)
	} else {
		rows, err = pruneRowCounts(db, targets)
	}
	if err != nil {
		fatal(err)
	}

	var total int64
	for _, r := range rows {
		if r.skip != "" {
			fmt.Printf("prune table=%s skipped=%s\n", r.table, r.skip)
			continue
		}
		total += r.rows
		fmt.Printf("prune table=%s rows=%d\n", r.table, r.rows)
	}
	fmt.Printf("prune total rows=%d\n", total)
	if !commit {
		fmt.Println("prune: 未改动账本；加 --yes 才会真正删除（不可恢复）")
	}
}
