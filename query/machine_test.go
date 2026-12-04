package main

import (
	"database/sql"
	"testing"
)

func openMachineToolDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec(`CREATE TABLE tool_calls (
		ts INTEGER NOT NULL, tool TEXT NOT NULL, duration_ms INTEGER,
		status TEXT, machine TEXT NOT NULL DEFAULT 'x')`); err != nil {
		t.Fatalf("schema: %v", err)
	}
	return db
}

// TestMachineFilter：steps/tools/stats 的 machine 过滤与直接 SQL 一致。
func TestMachineFilter(t *testing.T) {
	db := newTestDB(t)
	insertStep(t, db, testStep{ts: 1000, machine: "m1", total: i64(100),
		quality: "exact", tokenQuality: "message", source: "session_step_ended", kind: "title"})
	insertStep(t, db, testStep{ts: 2000, machine: "m2", total: i64(200),
		quality: "exact", tokenQuality: "message", source: "session_step_ended", kind: "title"})
	insertStep(t, db, testStep{ts: 3000, machine: "m1", total: i64(300),
		quality: "exact", tokenQuality: "message", source: "session_step_ended"})

	f := statFilter{machine: "m1"}

	n, err := countRows(db, "steps", timeWindow{}, "", f)
	if err != nil || n != 2 {
		t.Fatalf("machine 过滤 steps = %d err=%v, want 2", n, err)
	}
	if n, err := countDistinct(db, "steps", "session_id", timeWindow{}, f); err != nil || n != 1 {
		t.Fatalf("machine 过滤 sessions = %d err=%v, want 1", n, err)
	}
	counts, ok, err := countTokenQuality(db, timeWindow{}, f)
	if err != nil || !ok || formatQualityCounts(counts) != "message=2" {
		t.Fatalf("machine token 质量 = %v ok=%v err=%v, want message=2", counts, ok, err)
	}
	if n, err := countSuspect(db, timeWindow{}, f); err != nil || n != 0 {
		t.Fatalf("machine suspect = %d err=%v, want 0", n, err)
	}
	samples, _, err := loadStepsWith(db, "", "", "", "", "", timeWindow{}, true, f)
	if err != nil || len(samples) != 2 {
		t.Fatalf("machine steps 样本 = %d err=%v, want 2", len(samples), err)
	}
	buckets, err := loadBucketStats(db, "day", timeWindow{}, true, f)
	if err != nil {
		t.Fatalf("machine bucket: %v", err)
	}
	sum := 0
	for _, b := range buckets {
		sum += b.Steps
	}
	if sum != 2 {
		t.Fatalf("machine bucket steps 之和 = %d, want 2", sum)
	}
	if h, ok, err := loadTitleHealth(db, timeWindow{}, f); err != nil || !ok || h.total != 1 {
		t.Fatalf("machine title = %+v ok=%v err=%v, want total=1", h, ok, err)
	}

	tools := openMachineToolDB(t)
	if _, err := tools.Exec(`INSERT INTO tool_calls (ts, tool, duration_ms, status, machine) VALUES
		(1000, 'read', 10, 'completed', 'm1'),
		(2000, 'read', 20, 'completed', 'm2'),
		(3000, 'read', 30, 'completed', 'm1')`); err != nil {
		t.Fatalf("insert tools: %v", err)
	}
	h, ok, err := loadToolHealth(tools, timeWindow{}, f)
	if err != nil || !ok || h.total != 2 {
		t.Fatalf("machine tool_health = %+v ok=%v err=%v, want total=2", h, ok, err)
	}
	var direct int
	if err := tools.QueryRow(`SELECT COUNT(*) FROM tool_calls WHERE machine = ?`, "m1").Scan(&direct); err != nil {
		t.Fatalf("direct count: %v", err)
	}
	if direct != h.total {
		t.Fatalf("tool_health total = %d, 直接 SQL = %d", h.total, direct)
	}

	if _, err := db.Exec(`CREATE TABLE collector_runs (
		run_id TEXT PRIMARY KEY, machine TEXT NOT NULL, started_at INTEGER NOT NULL,
		heartbeat_at INTEGER NOT NULL, stopped_at INTEGER, stop_reason TEXT,
		duplicate_events INTEGER NOT NULL DEFAULT 0,
		out_of_order_events INTEGER NOT NULL DEFAULT 0)`); err != nil {
		t.Fatalf("collector schema: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO collector_runs (run_id, machine, started_at, heartbeat_at)
		VALUES ('r1', 'm1', 1, 2), ('r2', 'm2', 1, 2)`); err != nil {
		t.Fatalf("insert collector: %v", err)
	}
	summary, ok, err := collectorStats(db, timeWindow{}, f)
	if err != nil || !ok || summary.runs != 1 || summary.machines != 1 {
		t.Fatalf("machine collector = %+v ok=%v err=%v, want runs=1", summary, ok, err)
	}
}

// TestToolGrouping：默认 exec 排除交互/等待工具，wait 只保留它们，
// 计数与直接 SQL 一致。
func TestToolGrouping(t *testing.T) {
	db := openMachineToolDB(t)
	if _, err := db.Exec(`INSERT INTO tool_calls (ts, tool, duration_ms, status, machine) VALUES
		(1000, 'shell', 100, 'completed', 'm1'),
		(2000, 'read', 10, 'completed', 'm1'),
		(3000, 'question', 90000, 'completed', 'm1'),
		(4000, 'subagent', 120000, 'completed', 'm2')`); err != nil {
		t.Fatalf("insert: %v", err)
	}

	exec, err := loadToolDurations(db, "", "exec", timeWindow{})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	if exec.total != 2 || len(exec.groups) != 2 || exec.groups["question"] != nil {
		t.Fatalf("exec 分组 = %+v, want 只有 shell/read", exec)
	}
	wait, err := loadToolDurations(db, "", "wait", timeWindow{})
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	if wait.total != 2 || !isWaitTool("question") || !isWaitTool("subagent") {
		t.Fatalf("wait 分组 = %+v, want question/subagent", wait)
	}
	all, err := loadToolDurations(db, "", "all", timeWindow{})
	if err != nil {
		t.Fatalf("all: %v", err)
	}
	if all.total != 4 {
		t.Fatalf("all 分组 = %d, want 4", all.total)
	}

	var direct int
	if err := db.QueryRow(`SELECT COUNT(*) FROM tool_calls WHERE status = 'completed'
		AND tool NOT IN ('question', 'subagent')`).Scan(&direct); err != nil {
		t.Fatalf("direct: %v", err)
	}
	if direct != exec.total {
		t.Fatalf("exec total = %d, 直接 SQL = %d", exec.total, direct)
	}

	machineExec, err := loadToolDurations(db, "", "exec", timeWindow{}, statFilter{machine: "m2"})
	if err != nil {
		t.Fatalf("machine exec: %v", err)
	}
	if machineExec.total != 0 {
		t.Fatalf("m2 没有普通工具，got %d", machineExec.total)
	}
	if !isWaitTool("subagent") || isWaitTool("shell") {
		t.Fatal("交互工具名单错误")
	}
}
