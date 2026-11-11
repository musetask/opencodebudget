package main

import (
	"database/sql"
	"strings"
	"testing"
)

func TestPercentile(t *testing.T) {
	xs := []float64{10, 20, 30, 40, 50, 60, 70, 80, 90, 100}
	if got := Percentile(xs, 0.5); got != 50 {
		t.Fatalf("p50 = %v, want 50", got)
	}
	if got := Percentile(xs, 0.9); got != 90 {
		t.Fatalf("p90 = %v, want 90", got)
	}
	// 输入乱序也不影响结果（内部拷贝排序）
	rev := []float64{100, 90, 80, 70, 60, 50, 40, 30, 20, 10}
	if got := Percentile(rev, 0.5); got != 50 {
		t.Fatalf("乱序 p50 = %v, want 50", got)
	}
	if got := Percentile(nil, 0.5); got != -1 {
		t.Fatalf("空样本 = %v, want -1", got)
	}
	if got := Percentile([]float64{7}, 0.9); got != 7 {
		t.Fatalf("单样本 = %v, want 7", got)
	}
}

func TestMs(t *testing.T) {
	if ms(-1) != "-" {
		t.Fatal(`无样本应打印 "-"`)
	}
	if ms(5942.4) != "5942" {
		t.Fatalf("ms(5942.4) = %q", ms(5942.4))
	}
}

func TestBuildStepsQuery(t *testing.T) {
	q, args := buildStepsQuery("build", "ladder", "", "primary", "m")
	if !strings.Contains(q, "status = 'completed'") {
		t.Fatalf("必须只看 completed 行：%s", q)
	}
	if !strings.Contains(q, "agent = ?") || !strings.Contains(q, "provider = ?") {
		t.Fatalf("过滤条件缺失：%s", q)
	}
	if strings.Contains(q, "model = ?") {
		t.Fatalf("空 model 不应进条件：%s", q)
	}
	if !strings.Contains(q, "context_chars >=") {
		t.Fatalf("m 档条件缺失：%s", q)
	}
	if len(args) != 3 {
		t.Fatalf("args = %v, want 3", args)
	}

	q2, args2 := buildStepsQuery("", "", "", "", "xx")
	for _, frag := range []string{"AND agent", "AND provider", "AND model", "AND kind", "AND context_chars"} {
		if strings.Contains(q2, frag) {
			t.Fatalf("全空不应有过滤 %q：%s", frag, q2)
		}
	}
	if len(args2) != 0 {
		t.Fatalf("args2 = %v, want 0", args2)
	}
}

func TestCtxBucketCond(t *testing.T) {
	for _, b := range []string{"s", "m", "l"} {
		if _, ok := ctxBucketCond(b); !ok {
			t.Fatalf("bucket %q 应合法", b)
		}
	}
	if _, ok := ctxBucketCond("xx"); ok {
		t.Fatal("非法 bucket 应返回 false")
	}
}

func newTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	_, err = db.Exec(`CREATE TABLE steps (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		ts INTEGER NOT NULL,
		session_id TEXT NOT NULL,
		agent TEXT NOT NULL,
		provider TEXT NOT NULL,
		model TEXT NOT NULL,
		kind TEXT NOT NULL,
		ttft_ms INTEGER,
		total_ms INTEGER,
		input_tokens INTEGER,
		output_tokens INTEGER,
		reasoning_tokens INTEGER,
		cache_read INTEGER,
		cache_write INTEGER,
		context_chars INTEGER,
		max_tokens INTEGER,
		machine TEXT NOT NULL,
		project TEXT,
		status TEXT,
		capture_version INTEGER NOT NULL DEFAULT 2,
		quality TEXT NOT NULL DEFAULT 'bounded',
		completion_source TEXT
	)`)
	if err != nil {
		t.Fatalf("schema: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// insStep 插一行；total/in/out 传 nil 表示 NULL（模拟没等到 usage 的 streaming 行）。
func insStep(t *testing.T, db *sql.DB, session, agent string, ts int64, total, in, out *int64, status string) {
	t.Helper()
	_, err := db.Exec(`INSERT INTO steps
		(ts, session_id, agent, provider, model, kind, ttft_ms, total_ms,
		 input_tokens, output_tokens, context_chars, max_tokens, machine, status)
		VALUES (?, ?, ?, 'p', 'm', 'primary', 100, ?, ?, ?, 1000, 1000, 'x', ?)`,
		ts, session, agent, total, in, out, status)
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
}

func i64(v int64) *int64 { return &v }

// TestStepDeltasAndSuspect 固定三类情况的换算口径：
// 正常相减、计数回退取全量、以及错位行被标记（而不是被静默算进档位）。
func TestStepDeltasAndSuspect(t *testing.T) {
	db := newTestDB(t)
	s := "s1"
	insStep(t, db, s, "build", 1000, i64(500), i64(100), i64(10), "completed")
	insStep(t, db, s, "build", 2000, i64(800), i64(250), i64(25), "completed")
	// 计数回退：compaction / 换渠道后从 240 重新开始
	insStep(t, db, s, "build", 3000, i64(100), i64(240), i64(20), "completed")
	// 丢了 usage 事件：这一行永远 streaming
	insStep(t, db, s, "build", 4000, nil, nil, nil, "streaming")
	// V2 不再把 usage 事件 FIFO 配给下一行；缺失 usage 不应污染当前行。
	insStep(t, db, s, "build", 5000, i64(300), i64(400), i64(40), "completed")
	// 声称的完成时间越过下一步开始时间 → 物理上不可能
	insStep(t, db, s, "build", 6000, i64(1000), i64(450), i64(50), "completed")
	insStep(t, db, s, "verifier", 6500, i64(200), i64(500), i64(55), "completed")
	insStep(t, db, "s2", "verifier", 1500, i64(400), i64(700), i64(70), "completed")

	samples, err := loadSteps(db, "", "", "", "", "")
	if err != nil {
		t.Fatalf("loadSteps: %v", err)
	}
	if len(samples) != 7 { // streaming 行不进样本
		t.Fatalf("样本数 = %d, want 7", len(samples))
	}
	want := map[int64]struct {
		in, out float64
		suspect bool
	}{
		1000: {100, 10, false},
		2000: {150, 15, false},
		3000: {240, 20, false}, // 回退：取全量而不是负数
		5000: {160, 20, false}, // 前一行 streaming 不再导致级联 suspect
		6000: {50, 10, true},   // 完成时间越过 6500 的开始
		6500: {50, 5, false},
	}
	for _, got := range samples {
		if got.ts == 1500 { // 另一个 session 的首行，差值等于全量
			if !got.dIn.Valid || got.dIn.Float64 != 700 || got.dOut.Float64 != 70 {
				t.Fatalf("s2 首行 delta = %+v, want 700/70", got)
			}
			continue
		}
		w, ok := want[got.ts]
		if !ok {
			t.Fatalf("多出样本 ts=%d", got.ts)
		}
		if !got.dIn.Valid || got.dIn.Float64 != w.in {
			t.Fatalf("ts=%d d_in = %+v, want %v", got.ts, got.dIn, w.in)
		}
		if !got.dOut.Valid || got.dOut.Float64 != w.out {
			t.Fatalf("ts=%d d_out = %+v, want %v", got.ts, got.dOut, w.out)
		}
		if got.suspect != w.suspect {
			t.Fatalf("ts=%d suspect = %v, want %v", got.ts, got.suspect, w.suspect)
		}
	}

	// 过滤在窗口之后：被滤掉的行仍然参与差值链，不能让 delta 跨步。
	buildOnly, err := loadSteps(db, "build", "", "", "", "")
	if err != nil {
		t.Fatalf("loadSteps build: %v", err)
	}
	if len(buildOnly) != 5 {
		t.Fatalf("build 样本数 = %d, want 5", len(buildOnly))
	}
	for _, got := range buildOnly {
		if got.ts == 5000 && got.dIn.Float64 != 160 {
			t.Fatalf("过滤后 ts=5000 d_in = %v, want 160（窗口必须先于过滤）", got.dIn.Float64)
		}
	}

	n, err := countSuspect(db)
	if err != nil {
		t.Fatalf("countSuspect: %v", err)
	}
	if n != 1 {
		t.Fatalf("suspect = %d, want 1", n)
	}
}
