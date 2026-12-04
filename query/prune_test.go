package main

import (
	"database/sql"
	"sort"
	"testing"
)

// newPruneDB 建一个覆盖全部保留期目标表的库。collector_run_id 列在新版才
// 出现，这里直接建出来，便于验证引用保护。
func newPruneDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	_, err = db.Exec(`
CREATE TABLE steps (ts INTEGER NOT NULL, collector_run_id TEXT);
CREATE TABLE tool_calls (ts INTEGER NOT NULL, collector_run_id TEXT);
CREATE TABLE usage_snapshots (created INTEGER NOT NULL, collector_run_id TEXT);
CREATE TABLE event_shapes (type TEXT PRIMARY KEY, last_seen_at INTEGER NOT NULL);
CREATE TABLE collector_runs (
  run_id TEXT PRIMARY KEY, machine TEXT NOT NULL, started_at INTEGER NOT NULL,
  heartbeat_at INTEGER NOT NULL, stopped_at INTEGER, stop_reason TEXT,
  duplicate_events INTEGER NOT NULL DEFAULT 0, out_of_order_events INTEGER NOT NULL DEFAULT 0);
`)
	if err != nil {
		t.Fatalf("schema: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func mustExec(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.Exec(query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func pruneRowsMap(rows []pruneRow) map[string]pruneRow {
	out := map[string]pruneRow{}
	for _, r := range rows {
		out[r.table] = r
	}
	return out
}

func rowCount(t *testing.T, db *sql.DB, table string) int {
	t.Helper()
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

// TestPrunePlanBoundary：只能删 ts < cutoff 的行，等于 cutoff 的行保留。
func TestPrunePlanBoundary(t *testing.T) {
	db := newPruneDB(t)
	cutoff := int64(10_000)
	mustExec(t, db, `INSERT INTO steps (ts) VALUES (9999), (10000), (10001)`)
	mustExec(t, db, `INSERT INTO tool_calls (ts) VALUES (9999), (10000)`)
	mustExec(t, db, `INSERT INTO usage_snapshots (created) VALUES (9999), (10000)`)
	mustExec(t, db, `INSERT INTO event_shapes (type, last_seen_at) VALUES ('a', 9999), ('b', 10000)`)
	mustExec(t, db, `INSERT INTO collector_runs (run_id, machine, started_at, heartbeat_at, stopped_at)
		VALUES ('old', 'm', 1, 1, 9999), ('boundary', 'm', 1, 1, 10000), ('open', 'm', 1, 1, NULL)`)

	targets, err := prunePlan(db, cutoff)
	if err != nil {
		t.Fatalf("prunePlan: %v", err)
	}
	rows, err := pruneRowCounts(db, targets)
	if err != nil {
		t.Fatalf("pruneRowCounts: %v", err)
	}
	got := pruneRowsMap(rows)
	for _, table := range []string{"steps", "tool_calls", "usage_snapshots", "event_shapes", "collector_runs"} {
		if got[table].rows != 1 {
			t.Fatalf("%s 预计删除 %d 行, want 1", table, got[table].rows)
		}
	}
	// 边界行和未停止实例必须保留。
	if n := rowCount(t, db, "steps"); n != 3 {
		t.Fatalf("dry-run 不应改库，steps = %d", n)
	}
}

// TestPruneDryRunMatchesApply：dry-run 行数与实际删除行数一致。
func TestPruneDryRunMatchesApply(t *testing.T) {
	db := newPruneDB(t)
	cutoff := int64(10_000)
	mustExec(t, db, `INSERT INTO steps (ts) VALUES (1000), (20000), (30000)`)
	mustExec(t, db, `INSERT INTO tool_calls (ts) VALUES (1000), (20000)`)
	mustExec(t, db, `INSERT INTO usage_snapshots (created) VALUES (1000), (20000)`)
	mustExec(t, db, `INSERT INTO event_shapes (type, last_seen_at) VALUES ('a', 1000), ('b', 20000)`)
	mustExec(t, db, `INSERT INTO collector_runs (run_id, machine, started_at, heartbeat_at, stopped_at)
		VALUES ('old', 'm', 1, 1, 1000), ('new', 'm', 1, 1, 20000), ('open', 'm', 1, 1, NULL)`)

	targets, err := prunePlan(db, cutoff)
	if err != nil {
		t.Fatalf("prunePlan: %v", err)
	}
	dry, err := pruneRowCounts(db, targets)
	if err != nil {
		t.Fatalf("dry-run: %v", err)
	}
	applied, err := pruneApply(db, targets)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if len(dry) != len(applied) {
		t.Fatalf("结果行数不一致：dry=%d applied=%d", len(dry), len(applied))
	}
	for i := range dry {
		if dry[i] != applied[i] {
			t.Fatalf("table %s: dry=%+v applied=%+v", dry[i].table, dry[i], applied[i])
		}
	}
	if n := rowCount(t, db, "steps"); n != 2 {
		t.Fatalf("删除后 steps = %d, want 2", n)
	}
	if n := rowCount(t, db, "collector_runs"); n != 2 {
		t.Fatalf("删除后 collector_runs = %d, want 2（保留 new 与 open）", n)
	}
}

// TestPruneKeepsReferencedRuns：仍被保留期内 steps 引用的旧实例不能删；
// 只被保留期外 rows 引用（这些 rows 即将删除）的实例可以删。
func TestPruneKeepsReferencedRuns(t *testing.T) {
	db := newPruneDB(t)
	cutoff := int64(10_000)
	mustExec(t, db, `INSERT INTO collector_runs (run_id, machine, started_at, heartbeat_at, stopped_at)
		VALUES ('referenced-new', 'm', 1, 1, 1000),
		       ('referenced-old', 'm', 1, 1, 1000),
		       ('unreferenced', 'm', 1, 1, 1000)`)
	mustExec(t, db, `INSERT INTO steps (ts, collector_run_id) VALUES
		(20000, 'referenced-new'), (1000, 'referenced-old')`)

	targets, err := prunePlan(db, cutoff)
	if err != nil {
		t.Fatalf("prunePlan: %v", err)
	}
	rows, err := pruneRowCounts(db, targets)
	if err != nil {
		t.Fatalf("pruneRowCounts: %v", err)
	}
	got := pruneRowsMap(rows)
	// referenced-old 只被保留期外的 step 引用：该 step 会被删掉，所以实例也能删。
	// referenced-new 被保留期内的 step 引用，必须保留。
	if got["collector_runs"].rows != 2 {
		t.Fatalf("collector_runs 预计删除 %d, want 2", got["collector_runs"].rows)
	}

	if _, err := pruneApply(db, targets); err != nil {
		t.Fatalf("apply: %v", err)
	}
	var left []string
	rowsQ, err := db.Query(`SELECT run_id FROM collector_runs ORDER BY run_id`)
	if err != nil {
		t.Fatalf("query runs: %v", err)
	}
	defer rowsQ.Close()
	for rowsQ.Next() {
		var id string
		if err := rowsQ.Scan(&id); err != nil {
			t.Fatalf("scan: %v", err)
		}
		left = append(left, id)
	}
	want := []string{"referenced-new"}
	if len(left) != len(want) || left[0] != want[0] {
		t.Fatalf("剩余实例 = %v, want %v", left, want)
	}
}

// TestPruneMissingTableAndColumn：缺表/缺列时跳过，不把缺失当成 0 行。
func TestPruneMissingTableAndColumn(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec(`CREATE TABLE steps (ts INTEGER);
		CREATE TABLE tool_calls (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatalf("schema: %v", err)
	}
	targets, err := prunePlan(db, 1000)
	if err != nil {
		t.Fatalf("prunePlan: %v", err)
	}
	rows, err := pruneRowCounts(db, targets)
	if err != nil {
		t.Fatalf("pruneRowCounts: %v", err)
	}
	got := pruneRowsMap(rows)
	if got["steps"].skip != "" {
		t.Fatalf("steps 应可处理，got skip=%q", got["steps"].skip)
	}
	if got["tool_calls"].skip != "missing_column:ts" {
		t.Fatalf("tool_calls skip = %q", got["tool_calls"].skip)
	}
	for _, table := range []string{"usage_snapshots", "event_shapes", "collector_runs"} {
		if got[table].skip != "missing_table" {
			t.Fatalf("%s skip = %q, want missing_table", table, got[table].skip)
		}
	}

	// 实际删除也不能因为缺表报错。
	applied, err := pruneApply(db, targets)
	if err != nil {
		t.Fatalf("apply 缺表库: %v", err)
	}
	var skipped []string
	for _, r := range applied {
		if r.skip != "" {
			skipped = append(skipped, r.table)
		}
	}
	sort.Strings(skipped)
	if len(skipped) != 4 {
		t.Fatalf("跳过表 = %v, want 4 张", skipped)
	}
}
