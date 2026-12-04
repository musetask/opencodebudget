package main

import (
	"database/sql"
	"strings"
	"testing"
)

// explainPlan 把 EXPLAIN QUERY PLAN 的多行 detail 拼成一行，便于断言。
func explainPlan(t *testing.T, db *sql.DB, query string, args ...any) string {
	t.Helper()
	rows, err := db.Query("EXPLAIN QUERY PLAN "+query, args...)
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	defer rows.Close()
	var parts []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatalf("scan plan: %v", err)
		}
		parts = append(parts, detail)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("plan rows: %v", err)
	}
	return strings.Join(parts, " | ")
}

// TestWindowQueriesUseTimeIndexes：steps/tool_calls 的时间窗必须走 ts 索引，
// 不允许退回全表扫描；删掉索引后负向断言成立。
func TestWindowQueriesUseTimeIndexes(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec(`
CREATE TABLE steps (id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL, payload TEXT);
CREATE INDEX idx_steps_ts ON steps(ts);
CREATE TABLE tool_calls (id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL, payload TEXT);
CREATE INDEX idx_tool_calls_ts ON tool_calls(ts);`); err != nil {
		t.Fatalf("schema: %v", err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	for i := 0; i < 2000; i++ {
		if _, err := tx.Exec(`INSERT INTO steps (ts, payload) VALUES (?, 'x')`, i*10); err != nil {
			t.Fatalf("insert steps: %v", err)
		}
		if _, err := tx.Exec(`INSERT INTO tool_calls (ts, payload) VALUES (?, 'x')`, i*10); err != nil {
			t.Fatalf("insert tools: %v", err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	stepsPlan := explainPlan(t, db, `SELECT COUNT(*) FROM steps WHERE ts >= ? AND ts < ?`, 100, 1000)
	if !strings.Contains(stepsPlan, "idx_steps_ts") {
		t.Fatalf("steps 时间窗未命中 idx_steps_ts：%s", stepsPlan)
	}
	if strings.Contains(stepsPlan, "SCAN steps") {
		t.Fatalf("steps 时间窗退回全表扫描：%s", stepsPlan)
	}
	toolsPlan := explainPlan(t, db, `SELECT COUNT(*) FROM tool_calls WHERE ts >= ? AND ts < ?`, 100, 1000)
	if !strings.Contains(toolsPlan, "idx_tool_calls_ts") {
		t.Fatalf("tool_calls 时间窗未命中 idx_tool_calls_ts：%s", toolsPlan)
	}
	if strings.Contains(toolsPlan, "SCAN tool_calls") {
		t.Fatalf("tool_calls 时间窗退回全表扫描：%s", toolsPlan)
	}

	// 负向用例：索引不存在时必须能检测出来。
	if _, err := db.Exec(`DROP INDEX idx_steps_ts`); err != nil {
		t.Fatalf("drop index: %v", err)
	}
	noIndex := explainPlan(t, db, `SELECT COUNT(*) FROM steps WHERE ts >= ? AND ts < ?`, 100, 1000)
	if strings.Contains(noIndex, "idx_steps_ts") {
		t.Fatalf("删索引后仍报告命中索引：%s", noIndex)
	}
	if !strings.Contains(noIndex, "SCAN steps") {
		t.Fatalf("删索引后应退化为全表扫描：%s", noIndex)
	}
}
