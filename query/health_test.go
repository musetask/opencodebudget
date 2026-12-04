package main

import (
	"bytes"
	"database/sql"
	"io"
	"os"
	"strings"
	"testing"
)

type healthDBOptions struct {
	tokenQuality     bool
	collectorRunID   bool
	completionSource bool
	stepInterval     bool
	modelMs          bool
}

func newHealthDB(t *testing.T, opts healthDBOptions) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open health db: %v", err)
	}
	db.SetMaxOpenConns(1)
	schema := `CREATE TABLE steps (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		ts INTEGER NOT NULL,
		session_id TEXT NOT NULL,
		kind TEXT NOT NULL,
		status TEXT,
		capture_version INTEGER,
		quality TEXT,
		total_ms INTEGER,
		input_tokens INTEGER,
		output_tokens INTEGER`
	if opts.tokenQuality {
		schema += `, token_quality TEXT`
	}
	if opts.collectorRunID {
		schema += `, collector_run_id TEXT`
	}
	if opts.completionSource {
		schema += `, completion_source TEXT`
	}
	if opts.stepInterval {
		schema += `, step_interval_ms INTEGER`
	}
	if opts.modelMs {
		schema += `, model_ms INTEGER`
	}
	schema += "\n)"
	if _, err := db.Exec(schema); err != nil {
		t.Fatalf("health schema: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func newFullHealthDB(t *testing.T) *sql.DB {
	t.Helper()
	return newHealthDB(t, healthDBOptions{
		tokenQuality:     true,
		collectorRunID:   true,
		completionSource: true,
		stepInterval:     true,
		modelMs:          true,
	})
}

func hptr(v int64) *int64 { return &v }

type healthFixtureStep struct {
	ts               int64
	kind             string
	status           string
	captureVersion   *int64
	quality          string
	total            *int64
	in, out          *int64
	tokenQuality     string
	collectorRunID   string
	completionSource string
	stepInterval     *int64
	modelMs          *int64
}

func addHealthStep(t *testing.T, db *sql.DB, r healthFixtureStep) {
	t.Helper()
	if r.kind == "" {
		r.kind = "primary"
	}
	if r.captureVersion == nil {
		r.captureVersion = hptr(3)
	}
	_, err := db.Exec(`INSERT INTO steps
		(ts, session_id, kind, status, capture_version, quality, total_ms,
		 input_tokens, output_tokens, token_quality, collector_run_id,
		 completion_source, step_interval_ms, model_ms)
		VALUES (?, 's', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		r.ts, r.kind, r.status, r.captureVersion, r.quality, r.total,
		r.in, r.out, r.tokenQuality, r.collectorRunID, r.completionSource,
		r.stepInterval, r.modelMs)
	if err != nil {
		t.Fatalf("insert health step: %v", err)
	}
}

func TestLoadHealthByKind(t *testing.T) {
	db := newFullHealthDB(t)
	const now = int64(5000)

	addHealthStep(t, db, healthFixtureStep{
		ts: 100, kind: "primary", status: "completed", quality: "exact",
		total: hptr(999), in: hptr(10), out: hptr(2),
		tokenQuality: "message", stepInterval: hptr(200), modelMs: hptr(100),
	})
	addHealthStep(t, db, healthFixtureStep{
		ts: 200, kind: "primary", status: "completed", quality: "bounded",
		total: hptr(500), in: hptr(20), out: hptr(3),
		tokenQuality: "legacy",
	})
	addHealthStep(t, db, healthFixtureStep{
		ts: 1000, kind: "primary", status: "streaming", quality: "pending",
		tokenQuality: "missing",
	})
	addHealthStep(t, db, healthFixtureStep{
		ts: 1100, kind: "primary", status: "incomplete", quality: "timeout",
		completionSource: "timeout", tokenQuality: "missing",
	})
	addHealthStep(t, db, healthFixtureStep{
		ts: 1200, kind: "primary", status: "incomplete", quality: "incomplete",
		completionSource: "collector_stopped", tokenQuality: "missing",
	})
	addHealthStep(t, db, healthFixtureStep{
		ts: 1300, kind: "primary", status: "incomplete", quality: "incomplete",
		completionSource: "collector_untracked", tokenQuality: "missing",
	})
	addHealthStep(t, db, healthFixtureStep{
		ts: 4000, kind: "secondary", status: "completed", quality: "bounded",
		total: hptr(50), tokenQuality: "legacy",
	})

	groups, caps, err := loadHealth(db, "kind", now, timeWindow{})
	if err != nil {
		t.Fatalf("loadHealth: %v", err)
	}
	if !caps.ModelMs || !caps.StepIntervalMs || !caps.TokenQuality {
		t.Fatalf("能力标记 = %+v，want model/interval/token 全可用", caps)
	}
	if len(groups) != 2 {
		t.Fatalf("分组数 = %d, want 2: %+v", len(groups), groups)
	}
	g := groups[0]
	if g.Kind != "primary" {
		t.Fatalf("第一组 kind = %q, want primary（稳定排序）", g.Kind)
	}
	if g.N != 6 || g.Completed != 2 || g.Streaming != 1 || g.Incomplete != 3 {
		t.Fatalf("primary 状态 = n:%d completed:%d streaming:%d incomplete:%d，want 6/2/1/3",
			g.N, g.Completed, g.Streaming, g.Incomplete)
	}
	if g.Timeout != 1 || g.ReclaimedStopped != 1 || g.ReclaimedUntracked != 1 {
		t.Fatalf("primary 回收 = timeout:%d stopped:%d untracked:%d，want 1/1/1",
			g.Timeout, g.ReclaimedStopped, g.ReclaimedUntracked)
	}
	if g.ModelN != 1 {
		t.Fatalf("model_ms 样本 = %d, want 1（不能拿 total_ms 冒充）", g.ModelN)
	}
	if g.StepIntervalN != 2 {
		t.Fatalf("步骤间隔样本 = %d, want 2（新列 + bounded total fallback）", g.StepIntervalN)
	}
	if g.TrustedTokenN != 1 {
		t.Fatalf("可信 token 样本 = %d, want 1", g.TrustedTokenN)
	}
	if g.OldestStreamingAgeMs != 4000 {
		t.Fatalf("最老 streaming 年龄 = %d, want 4000", g.OldestStreamingAgeMs)
	}
	if groups[1].Kind != "secondary" || groups[1].N != 1 || groups[1].StepIntervalN != 1 {
		t.Fatalf("secondary 分组 = %+v，want 1 行且间隔可用", groups[1])
	}
}

func TestLoadHealthByCollectorHeartbeat(t *testing.T) {
	db := newFullHealthDB(t)
	const now = int64(1_000_000)
	if _, err := db.Exec(`CREATE TABLE collector_runs (
		run_id TEXT PRIMARY KEY,
		machine TEXT NOT NULL,
		started_at INTEGER NOT NULL,
		heartbeat_at INTEGER,
		stopped_at INTEGER
	)`); err != nil {
		t.Fatalf("collector schema: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO collector_runs
		(run_id, machine, started_at, heartbeat_at, stopped_at)
		VALUES ('run_active', 'm', 1, ?, NULL),
		       ('run_stale', 'm', 1, ?, NULL),
		       ('run_stopped', 'm', 1, ?, ?)`,
		now-1000, now-collectorStaleMs-1, now-10, now-5); err != nil {
		t.Fatalf("collector rows: %v", err)
	}

	addHealthStep(t, db, healthFixtureStep{ts: 1, kind: "primary", status: "completed",
		quality: "exact", collectorRunID: "run_active", modelMs: hptr(10)})
	addHealthStep(t, db, healthFixtureStep{ts: 2, kind: "secondary", status: "completed",
		quality: "exact", collectorRunID: "run_active", modelMs: hptr(20)})
	addHealthStep(t, db, healthFixtureStep{ts: 3, kind: "primary", status: "streaming",
		quality: "pending", collectorRunID: "run_stale"})
	addHealthStep(t, db, healthFixtureStep{ts: 4, kind: "primary", status: "incomplete",
		quality: "incomplete", collectorRunID: "run_stopped",
		completionSource: "collector_stopped"})
	addHealthStep(t, db, healthFixtureStep{ts: 5, kind: "primary", status: "streaming",
		quality: "pending"})

	groups, caps, err := loadHealth(db, "collector", now, timeWindow{})
	if err != nil {
		t.Fatalf("loadHealth: %v", err)
	}
	if !caps.CollectorRuns {
		t.Fatal("collector_runs 存在时应标记心跳能力可用")
	}
	if len(groups) != 5 {
		t.Fatalf("分组数 = %d, want 5: %+v", len(groups), groups)
	}
	want := []struct {
		collector, kind, heartbeat string
	}{
		{"run_active", "primary", "active"},
		{"run_active", "secondary", "active"},
		{"run_stale", "primary", "stale"},
		{"run_stopped", "primary", "stopped"},
		{"untracked", "primary", "unknown"},
	}
	for i, w := range want {
		g := groups[i]
		if g.Collector != w.collector || g.Kind != w.kind || g.Heartbeat != w.heartbeat {
			t.Fatalf("groups[%d] = collector:%q kind:%q heartbeat:%q，want %+v",
				i, g.Collector, g.Kind, g.Heartbeat, w)
		}
	}
	if groups[3].ReclaimedStopped != 1 {
		t.Fatalf("停止实例回收数 = %d, want 1", groups[3].ReclaimedStopped)
	}
	if groups[2].OldestStreamingAgeMs != now-3 {
		t.Fatalf("stale streaming 年龄 = %d, want %d", groups[2].OldestStreamingAgeMs, now-3)
	}
}

func TestLoadHealthExcludesV1LegacyRows(t *testing.T) {
	db := newFullHealthDB(t)
	// V1 行没有采集实例语义，不参与健康统计；否则 untracked 组的
	// 最老悬挂年龄会被几十天前的旧数据刷爆。
	addHealthStep(t, db, healthFixtureStep{ts: 100, kind: "primary", status: "streaming",
		quality: "pending", captureVersion: hptr(1)})
	addHealthStep(t, db, healthFixtureStep{ts: 200, kind: "primary", status: "completed",
		quality: "bounded", captureVersion: hptr(1), total: hptr(50)})
	addHealthStep(t, db, healthFixtureStep{ts: 300, kind: "primary", status: "streaming",
		quality: "pending", captureVersion: hptr(2)})

	groups, _, err := loadHealth(db, "kind", 1000, timeWindow{})
	if err != nil {
		t.Fatalf("loadHealth: %v", err)
	}
	if len(groups) != 1 {
		t.Fatalf("分组数 = %d, want 1", len(groups))
	}
	g := groups[0]
	if g.N != 1 || g.Streaming != 1 {
		t.Fatalf("健康分组 = n:%d streaming:%d，want 1/1（V1 行不计入）", g.N, g.Streaming)
	}
	if g.OldestStreamingAgeMs != 700 {
		t.Fatalf("最老悬挂 = %d, want 700（只看 V2+ 行）", g.OldestStreamingAgeMs)
	}
}

func TestLoadHealthCollectorWithoutRunsTable(t *testing.T) {
	db := newFullHealthDB(t)
	addHealthStep(t, db, healthFixtureStep{ts: 1, kind: "primary", status: "streaming",
		quality: "pending", collectorRunID: "run_x"})

	groups, caps, err := loadHealth(db, "collector", 100, timeWindow{})
	if err != nil {
		t.Fatalf("loadHealth: %v", err)
	}
	if caps.CollectorRuns {
		t.Fatal("缺 collector_runs 表时心跳能力应不可用")
	}
	if len(groups) != 1 || groups[0].Collector != "run_x" || groups[0].Heartbeat != "unknown" {
		t.Fatalf("分组 = %+v，want run_x/unknown", groups)
	}
}

func TestLoadHealthMissingNewColumns(t *testing.T) {
	db := newHealthDB(t, healthDBOptions{})
	// 旧库只有基础列：新列缺失必须安全降级；bounded total_ms 可作为间隔 fallback。
	insert := func(ts, capture int64, quality string, total *int64, status string) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO steps
			(ts, session_id, kind, status, capture_version, quality, total_ms)
			VALUES (?, 's', 'primary', ?, ?, ?, ?)`,
			ts, status, capture, quality, total); err != nil {
			t.Fatalf("insert legacy step: %v", err)
		}
	}
	insert(1, 2, "bounded", hptr(100), "completed")
	insert(2, 1, "bounded", hptr(50), "completed")
	insert(3, 2, "exact", hptr(70), "completed")
	insert(4, 2, "bounded", nil, "completed")

	groups, caps, err := loadHealth(db, "kind", 1000, timeWindow{})
	if err != nil {
		t.Fatalf("loadHealth old schema: %v", err)
	}
	if caps.ModelMs || caps.StepIntervalMs || caps.TokenQuality {
		t.Fatalf("旧库能力标记 = %+v，want 新列全部不可用", caps)
	}
	if len(groups) != 1 {
		t.Fatalf("分组数 = %d, want 1", len(groups))
	}
	g := groups[0]
	// capture_version=1 的行按 V1 排除：4 行里 1 行是 V1，只剩 3 行 V2+。
	if g.N != 3 || g.Completed != 3 {
		t.Fatalf("旧库计数 = n:%d completed:%d，want 3/3（V1 行排除）", g.N, g.Completed)
	}
	if g.ModelN != 0 {
		t.Fatalf("旧库 model_ms 样本 = %d，want 0（不可 fallback total_ms）", g.ModelN)
	}
	if g.StepIntervalN != 1 {
		t.Fatalf("旧库步骤间隔样本 = %d，want 1（仅 capture>=2 bounded total_ms）",
			g.StepIntervalN)
	}
	if g.TrustedTokenN != 0 {
		t.Fatalf("旧库可信 token 样本 = %d，want 0", g.TrustedTokenN)
	}
}

func TestLoadHealthNoStepsTable(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open empty db: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })

	groups, _, err := loadHealth(db, "kind", 1, timeWindow{})
	if err != nil {
		t.Fatalf("缺 steps 表不应报错: %v", err)
	}
	if len(groups) != 0 {
		t.Fatalf("缺 steps 表分组数 = %d, want 0", len(groups))
	}
}

func TestWriteHealthOutput(t *testing.T) {
	groups := []healthGroup{{
		Collector: "run_active", Kind: "primary",
		N: 6, Completed: 2, Streaming: 1, Incomplete: 3,
		Timeout: 1, ReclaimedStopped: 1, ReclaimedUntracked: 1,
		ModelN: 1, StepIntervalN: 2, TrustedTokenN: 1,
		OldestStreamingAgeMs: 4000, Heartbeat: "active", StopReason: "plugin_unload",
	}}
	caps := healthCaps{
		TotalMs: true, StepIntervalMs: true, ModelMs: true,
		TokenQuality: true, CollectorRunID: true, CollectorRuns: true, StopReason: true,
	}
	var buf bytes.Buffer
	if err := writeHealth(&buf, "collector", groups, caps); err != nil {
		t.Fatalf("writeHealth: %v", err)
	}
	out := buf.String()
	for _, frag := range []string{
		"health group_by=collector groups=1",
		"model_ms=available",
		"step_interval=step_interval_ms",
		"health collector=run_active kind=primary",
		"n=6 completed=2 streaming=1 incomplete=3 timeout=1",
		"reclaimed_stopped=1 reclaimed_untracked=1",
		"completed_rate=33.3%",
		"timeout_rate=16.7%",
		"reclaimed_stopped_rate=16.7%",
		"reclaimed_untracked_rate=16.7%",
		"model_ms_n=1 model_ms_rate=16.7%",
		"step_interval_n=2 step_interval_rate=33.3%",
		"trusted_token_n=1 trusted_token_rate=16.7%",
		"oldest_streaming_age_ms=4000",
		"heartbeat=active",
		"stop_reason=plugin_unload",
		"stop_reason=available",
	} {
		if !strings.Contains(out, frag) {
			t.Fatalf("输出缺少 %q：\n%s", frag, out)
		}
	}
}

func TestPrintHealthNoRows(t *testing.T) {
	db := newHealthDB(t, healthDBOptions{})
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	os.Stdout = w
	defer func() { os.Stdout = old }()

	printErr := printHealth(db, "kind", 1, timeWindow{})
	_ = w.Close()
	os.Stdout = old
	data, readErr := io.ReadAll(r)
	_ = r.Close()
	if printErr != nil {
		t.Fatalf("printHealth: %v", printErr)
	}
	if readErr != nil {
		t.Fatalf("read stdout: %v", readErr)
	}
	out := string(data)
	if !strings.Contains(out, "health group_by=kind n=0（无 steps 样本）") {
		t.Fatalf("无行输出不清晰：%q", out)
	}
	if !strings.Contains(out, "model_ms=unavailable") {
		t.Fatalf("缺 model_ms 列应显示 unavailable：%q", out)
	}
	if !strings.Contains(out, "step_interval=fallback(total_ms)") {
		t.Fatalf("缺 step_interval_ms 列应显示 total_ms fallback：%q", out)
	}
}
