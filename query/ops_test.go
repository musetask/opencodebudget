package main

import (
	"database/sql"
	"path/filepath"
	"testing"
	"time"
)

// openFileDB 建一个真实文件库，供 db_size_bytes 这类文件级指标使用。
func openFileDB(t *testing.T) (*sql.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "budget.db")
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db, path
}

func TestOpsMetrics(t *testing.T) {
	db, path := openFileDB(t)
	if _, err := db.Exec(`
CREATE TABLE steps (ts INTEGER NOT NULL);
CREATE TABLE tool_calls (ts INTEGER NOT NULL);
CREATE TABLE event_shapes (type TEXT PRIMARY KEY, last_seen_at INTEGER NOT NULL);
CREATE TABLE collector_runs (
  run_id TEXT PRIMARY KEY, machine TEXT NOT NULL, started_at INTEGER NOT NULL,
  heartbeat_at INTEGER NOT NULL, stopped_at INTEGER, stop_reason TEXT,
  duplicate_events INTEGER NOT NULL DEFAULT 0, out_of_order_events INTEGER NOT NULL DEFAULT 0);
INSERT INTO steps (ts) VALUES (1000), (2000);
INSERT INTO event_shapes (type, last_seen_at) VALUES ('a', 1000), ('b', 2000);
INSERT INTO collector_runs (run_id, machine, started_at, heartbeat_at, stopped_at) VALUES
  ('r1', 'm', 2000, 3000, 3000),
  ('r2', 'm', 2500, 9000, NULL),
  ('r3', 'm', 5000, 9000, NULL);
`); err != nil {
		t.Fatalf("schema: %v", err)
	}

	w := timeWindow{since: 1000, until: 1000 + int64((24*time.Hour)/time.Millisecond), hasSince: true, hasUntil: true}
	m, err := loadOpsMetrics(db, path, w, 9000)
	if err != nil {
		t.Fatalf("loadOpsMetrics: %v", err)
	}
	if m.dbSizeBytes <= 0 {
		t.Fatalf("db_size_bytes = %d, want > 0", m.dbSizeBytes)
	}
	if m.shapesRows != 2 {
		t.Fatalf("event_shapes_rows = %d, want 2", m.shapesRows)
	}
	if m.runsPerDay != 3 {
		t.Fatalf("runs_per_day = %v, want 3", m.runsPerDay)
	}
	// r1/r2 与 r2/r3 两个区间相交；r1 与 r3 不相交。
	if m.overlaps != 2 {
		t.Fatalf("overlapping_runs = %d, want 2", m.overlaps)
	}
	if got := dashInt(m.dbSizeBytes); got == "-" {
		t.Fatalf("db_size_bytes 不应为 -: %q", got)
	}
	if got := dashRate(m.runsPerDay); got != "3.0" {
		t.Fatalf("runs_per_day 格式化 = %q", got)
	}
}

// TestOpsMetricsAbsent：缺表/缺文件时全部显示 "-"，且不报错。
func TestOpsMetricsAbsent(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec(`CREATE TABLE steps (ts INTEGER)`); err != nil {
		t.Fatalf("schema: %v", err)
	}
	m, err := loadOpsMetrics(db, filepath.Join(t.TempDir(), "missing.db"), timeWindow{}, 9000)
	if err != nil {
		t.Fatalf("loadOpsMetrics: %v", err)
	}
	if m.dbSizeBytes != -1 || m.walSizeBytes != -1 || m.shapesRows != -1 ||
		m.runsPerDay != -1 || m.overlaps != -1 {
		t.Fatalf("缺失指标应全部为 -1：%+v", m)
	}
}

func TestTitleHealth(t *testing.T) {
	db := newTestDB(t)
	insertStep(t, db, testStep{ts: 1000, kind: "title", total: i64(100),
		status: "completed", quality: "bounded", source: "title_response_end"})
	insertStep(t, db, testStep{ts: 1100, kind: "title", total: i64(100),
		status: "completed", quality: "bounded"})
	insertStep(t, db, testStep{ts: 1200, kind: "title", total: i64(100),
		status: "incomplete", quality: "incomplete", source: "title_no_body"})
	insertStep(t, db, testStep{ts: 1300, kind: "title", total: nil,
		status: "streaming", quality: "pending"})
	// primary 行不能进 title 统计。
	insertStep(t, db, testStep{ts: 1400, kind: "primary", total: i64(100),
		status: "completed", quality: "exact", source: "title_response_end"})
	// V1 title 行没有 completion_source 语义，不参与 title 健康率。
	insertStep(t, db, testStep{ts: 1500, kind: "title", total: i64(100),
		status: "completed", quality: "legacy", captureVersion: 1})

	h, ok, err := loadTitleHealth(db, timeWindow{})
	if err != nil || !ok {
		t.Fatalf("loadTitleHealth ok=%v err=%v", ok, err)
	}
	if h.total != 4 || h.completed != 2 || h.incomplete != 1 || h.bodyObservable != 1 {
		t.Fatalf("title 汇总 = %+v, want total=4 completed=2 incomplete=1 body=1", h)
	}
	if got := dashPct(h.completed, h.total); got != "50.0%" {
		t.Fatalf("completion_rate = %q", got)
	}
	if got := dashPct(h.bodyObservable, h.total); got != "25.0%" {
		t.Fatalf("body_rate = %q", got)
	}

	sources, ok, err := countCompletionSourcesFor(db, "title", timeWindow{})
	if err != nil || !ok {
		t.Fatalf("countCompletionSourcesFor ok=%v err=%v", ok, err)
	}
	if len(sources) != 4 {
		t.Fatalf("title 来源 = %+v, want 4 组", sources)
	}
	for _, s := range sources {
		if s.Kind != "title" {
			t.Fatalf("混入非 title 来源：%+v", s)
		}
	}

	// 窗口只保留第一行。
	w := timeWindow{since: 1000, until: 1100, hasSince: true, hasUntil: true}
	windowed, ok, err := loadTitleHealth(db, w)
	if err != nil || !ok {
		t.Fatalf("loadTitleHealth window ok=%v err=%v", ok, err)
	}
	if windowed.total != 1 || windowed.bodyObservable != 1 {
		t.Fatalf("窗口 title = %+v, want total=1 body=1", windowed)
	}
}

// TestTitleHealthAbsent：旧库没有 completion_source 时降级为 absent。
func TestTitleHealthAbsent(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec(`CREATE TABLE steps (ts INTEGER, kind TEXT, status TEXT)`); err != nil {
		t.Fatalf("schema: %v", err)
	}
	if _, ok, err := loadTitleHealth(db, timeWindow{}); err != nil || ok {
		t.Fatalf("旧库 title 健康应 absent：ok=%v err=%v", ok, err)
	}
	if _, ok, err := countCompletionSourcesFor(db, "title", timeWindow{}); err != nil || ok {
		t.Fatalf("旧库 title 来源应 absent：ok=%v err=%v", ok, err)
	}
}
