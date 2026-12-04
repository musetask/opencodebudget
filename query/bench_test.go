package main

import (
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"
)

// benchRows 默认 20 万 step；需要复现 100 万量级时设 BUDGET_BENCH_ROWS=1000000。
func benchRows() int {
	if v := os.Getenv("BUDGET_BENCH_ROWS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return 200_000
}

const benchStepMs = 3000

// buildBenchDB 在内存里造一个接近真实形状的账本：每步间隔 3s，每 500 步一个
// session，工具调用是 step 的一半。索引与记录层一致。
func buildBenchDB(tb testing.TB, rows int) *sql.DB {
	tb.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	if _, err := db.Exec(`
CREATE TABLE steps (
  id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL, session_id TEXT NOT NULL,
  agent TEXT NOT NULL, provider TEXT NOT NULL, model TEXT NOT NULL, kind TEXT NOT NULL,
  ttft_ms INTEGER, total_ms INTEGER, input_tokens INTEGER, output_tokens INTEGER,
  reasoning_tokens INTEGER, cache_read INTEGER, cache_write INTEGER, context_chars INTEGER,
  max_tokens INTEGER, machine TEXT NOT NULL, project TEXT, status TEXT,
  capture_version INTEGER NOT NULL DEFAULT 3, quality TEXT NOT NULL DEFAULT 'bounded',
  completion_source TEXT, collector_run_id TEXT, token_quality TEXT NOT NULL DEFAULT 'legacy',
  message_id TEXT, step_interval_ms INTEGER, model_ms INTEGER, model_start_at INTEGER);
CREATE INDEX idx_steps_ts ON steps(ts);
CREATE INDEX idx_steps_message ON steps(session_id, message_id);
CREATE TABLE tool_calls (
  id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL, session_id TEXT NOT NULL,
  agent TEXT NOT NULL, tool TEXT NOT NULL, call_id TEXT, duration_ms INTEGER,
  status TEXT, input_chars INTEGER, output_chars INTEGER, machine TEXT NOT NULL,
  completion_source TEXT, collector_run_id TEXT);
CREATE INDEX idx_tool_calls_ts ON tool_calls(ts);
CREATE TABLE usage_snapshots (
  id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL, created INTEGER NOT NULL,
  input_tokens INTEGER, output_tokens INTEGER, reasoning_tokens INTEGER,
  cache_read INTEGER, cache_write INTEGER, event_id TEXT, collector_run_id TEXT);
CREATE TABLE event_shapes (
  type TEXT PRIMARY KEY, collector_run_id TEXT NOT NULL,
  first_seen_at INTEGER NOT NULL, last_seen_at INTEGER NOT NULL, sample TEXT NOT NULL);
CREATE TABLE collector_runs (
  run_id TEXT PRIMARY KEY, machine TEXT NOT NULL, started_at INTEGER NOT NULL,
  heartbeat_at INTEGER NOT NULL, stopped_at INTEGER, stop_reason TEXT,
  duplicate_events INTEGER NOT NULL DEFAULT 0, out_of_order_events INTEGER NOT NULL DEFAULT 0);
`); err != nil {
		tb.Fatalf("schema: %v", err)
	}

	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	tx, err := db.Begin()
	if err != nil {
		tb.Fatalf("begin: %v", err)
	}
	stepStmt, err := tx.Prepare(`INSERT INTO steps
		(ts, session_id, agent, provider, model, kind, ttft_ms, total_ms,
		 input_tokens, output_tokens, cache_read, context_chars, max_tokens,
		 machine, status, capture_version, quality, token_quality, message_id,
		 step_interval_ms, model_ms)
		VALUES (?, ?, 'build', 'p', 'm', 'primary', 100, 1200,
		     10000, 500, 0, 20000, 1000, 'm1', 'completed', 3, 'exact',
		     'message', ?, 1200, 1100)`)
	if err != nil {
		tb.Fatalf("prepare step: %v", err)
	}
	defer stepStmt.Close()
	toolStmt, err := tx.Prepare(`INSERT INTO tool_calls
		(ts, session_id, agent, tool, call_id, duration_ms, status, machine)
		VALUES (?, ?, 'build', 'read', ?, 20, 'completed', 'm1')`)
	if err != nil {
		tb.Fatalf("prepare tool: %v", err)
	}
	defer toolStmt.Close()

	for i := 0; i < rows; i++ {
		ts := base + int64(i)*benchStepMs
		session := fmt.Sprintf("s%d", i/500)
		if _, err := stepStmt.Exec(ts, session, fmt.Sprintf("msg-%d", i)); err != nil {
			tb.Fatalf("insert step: %v", err)
		}
		if i%2 == 0 {
			if _, err := toolStmt.Exec(ts, session, fmt.Sprintf("call-%d", i)); err != nil {
				tb.Fatalf("insert tool: %v", err)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		tb.Fatalf("commit: %v", err)
	}
	return db
}

// TestLargeLedgerWindowCounts 验证大库下窗口计数正确（数据形状与基准一致）。
func TestLargeLedgerWindowCounts(t *testing.T) {
	const rows = 10_000
	db := buildBenchDB(t, rows)
	defer db.Close()

	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	mid := base + int64(rows/2)*benchStepMs
	w := timeWindow{since: mid, until: base + int64(rows)*benchStepMs, hasSince: true, hasUntil: true}
	n, err := countRows(db, "steps", w, "")
	if err != nil {
		t.Fatalf("countRows: %v", err)
	}
	if n != rows/2 {
		t.Fatalf("窗口 steps = %d, want %d", n, rows/2)
	}
	samples, _, err := loadStepsWith(db, "", "", "", "", "", w, true)
	if err != nil {
		t.Fatalf("loadStepsWith: %v", err)
	}
	if len(samples) != rows/2 {
		t.Fatalf("窗口 samples = %d, want %d", len(samples), rows/2)
	}
}

// BenchmarkLedgerQueries 测量查询层在 20 万/100 万 step 下的成本。
// 运行：go test -run '^$' -bench BenchmarkLedgerQueries -benchmem
//
//	BUDGET_BENCH_ROWS=1000000 go test -run '^$' -bench BenchmarkLedgerQueries
func BenchmarkLedgerQueries(b *testing.B) {
	rows := benchRows()
	db := buildBenchDB(b, rows)
	defer db.Close()

	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	end := base + int64(rows)*benchStepMs
	mid := base + int64(rows/2)*benchStepMs
	half := timeWindow{since: mid, until: end, hasSince: true, hasUntil: true}

	b.Run("CountRowsWindow", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := countRows(db, "steps", half, ""); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("LoadStepsWindow", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, err := loadStepsWith(db, "", "", "", "", "", half, true); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("TokenQuality", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, err := countTokenQuality(db, half); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("BucketDay", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := loadBucketStats(db, "day", half, true); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("PruneDryRun", func(b *testing.B) {
		b.ReportAllocs()
		targets, err := prunePlan(db, mid)
		if err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := pruneRowCounts(db, targets); err != nil {
				b.Fatal(err)
			}
		}
	})
}
