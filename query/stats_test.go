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
	opts := stepQueryOptions{hasTokenQuality: true, hasCacheRead: true, dedupe: true}
	q, args := buildStepsQuery("build", "ladder", "", "primary", "m", opts, timeWindow{})
	for _, frag := range []string{
		"status = 'completed'",
		"quality IN ('exact', 'bounded')",
		"token_quality IN ('message', 'snapshot_delta')",
		"agent = ?",
		"provider = ?",
		"context_chars >= 30000",
		"latency_ok = 1 OR token_ok = 1",
		"ROW_NUMBER() OVER",
		"row_num = 1",
		"CASE WHEN token_quality IN ('message', 'snapshot_delta') THEN cache_read END",
	} {
		if !strings.Contains(q, frag) {
			t.Fatalf("查询缺少 %q：%s", frag, q)
		}
	}
	if strings.Contains(q, "model = ?") {
		t.Fatalf("空 model 不应进条件：%s", q)
	}
	// token 必须是单步原值，不能再出现会话累计差分。
	for _, frag := range []string{"prev_in", "prev_out", "input_tokens -", "output_tokens -"} {
		if strings.Contains(q, frag) {
			t.Fatalf("残留 token 差分 %q：%s", frag, q)
		}
	}
	if len(args) != 3 {
		t.Fatalf("args = %v, want 3", args)
	}

	oldOpts := stepQueryOptions{hasTokenQuality: false, hasCacheRead: false, dedupe: false}
	q2, args2 := buildStepsQuery("", "", "", "", "xx", oldOpts, timeWindow{})
	for _, frag := range []string{"AND agent", "AND provider", "AND model", "AND kind",
		"AND context_chars", "token_quality", "THEN cache_read END", "ROW_NUMBER()"} {
		if strings.Contains(q2, frag) {
			t.Fatalf("全空/旧库不应有 %q：%s", frag, q2)
		}
	}
	if !strings.Contains(q2, "latency_ok = 1)") {
		t.Fatalf("旧库仍应只按耗时口径过滤：%s", q2)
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
	return newTestDBWith(t, true)
}

// newTestDBWith 在 withTokenQuality=false 时模拟尚未迁移的旧库。
func newTestDBWith(t *testing.T, withTokenQuality bool) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	schema := `CREATE TABLE steps (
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
		completion_source TEXT,
		message_id TEXT`
	if withTokenQuality {
		schema += `,
		token_quality TEXT NOT NULL DEFAULT 'legacy'`
	}
	schema += "\n)"
	if _, err := db.Exec(schema); err != nil {
		t.Fatalf("schema: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

type testStep struct {
	session, agent, kind  string
	messageID             string
	machine               string
	ts                    int64
	total, in, out, cache *int64
	status, quality       string
	tokenQuality          string
	source                string
	captureVersion        int
}

func insertStep(t *testing.T, db *sql.DB, r testStep) {
	t.Helper()
	if r.session == "" {
		r.session = "s1"
	}
	if r.agent == "" {
		r.agent = "build"
	}
	if r.kind == "" {
		r.kind = "primary"
	}
	if r.status == "" {
		r.status = "completed"
	}
	if r.quality == "" {
		r.quality = "bounded"
	}
	if r.tokenQuality == "" {
		r.tokenQuality = "legacy"
	}
	if r.captureVersion == 0 {
		r.captureVersion = 3
	}
	if r.machine == "" {
		r.machine = "x"
	}
	_, err := db.Exec(`INSERT INTO steps
		(ts, session_id, agent, provider, model, kind, ttft_ms, total_ms,
		 input_tokens, output_tokens, cache_read, context_chars, max_tokens, machine, status,
		 capture_version, quality, token_quality, message_id, completion_source)
		VALUES (?, ?, ?, 'p', 'm', ?, 100, ?, ?, ?, ?, 1000, 1000, ?, ?, ?, ?, ?, NULLIF(?, ''), NULLIF(?, ''))`,
		r.ts, r.session, r.agent, r.kind, r.total, r.in, r.out, r.cache, r.machine,
		r.status, r.captureVersion, r.quality, r.tokenQuality, r.messageID, r.source)
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
}

func insertStepOld(t *testing.T, db *sql.DB, ts int64, total, in, out *int64) {
	t.Helper()
	_, err := db.Exec(`INSERT INTO steps
		(ts, session_id, agent, provider, model, kind, ttft_ms, total_ms,
		 input_tokens, output_tokens, context_chars, max_tokens, machine, status,
		 capture_version, quality)
		VALUES (?, 's1', 'build', 'p', 'm', 'primary', 100, ?, ?, ?, 1000, 1000, 'x',
		 'completed', 2, 'bounded')`,
		ts, total, in, out)
	if err != nil {
		t.Fatalf("insert old: %v", err)
	}
}

func i64(v int64) *int64 { return &v }

func sampleAt(t *testing.T, samples []stepSample, ts int64) stepSample {
	t.Helper()
	for _, s := range samples {
		if s.ts == ts {
			return s
		}
	}
	t.Fatalf("找不到 ts=%d 的样本", ts)
	return stepSample{}
}

// TestOldTokenNotCounted：v1/v2 的会话累计 token 即使非 NULL 也不能进入
// token 统计；耗时样本保持可用。查询层不再做累计→单步差分。
func TestOldTokenNotCounted(t *testing.T) {
	db := newTestDB(t)
	insertStep(t, db, testStep{ts: 1000, total: i64(500), in: i64(100), out: i64(10),
		captureVersion: 2, quality: "bounded", tokenQuality: "legacy"})
	insertStep(t, db, testStep{ts: 2000, total: i64(800), in: i64(250), out: i64(25),
		captureVersion: 2, quality: "bounded", tokenQuality: "legacy"})
	// v1 行连耗时都不参与。
	insertStep(t, db, testStep{ts: 500, total: i64(900), in: i64(999), out: i64(99),
		captureVersion: 1, quality: "legacy", tokenQuality: "legacy"})

	samples, hasQuality, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatalf("loadSteps: %v", err)
	}
	if !hasQuality {
		t.Fatal("测试库应有 token_quality 列")
	}
	if len(samples) != 2 {
		t.Fatalf("样本数 = %d, want 2（v1 行不参与耗时）", len(samples))
	}
	for _, s := range samples {
		if !s.latencyOK {
			t.Fatalf("ts=%d 应保留耗时样本", s.ts)
		}
		if s.tokenOK || s.inTok.Valid || s.outTok.Valid {
			t.Fatalf("ts=%d legacy token 不应进入 token 统计：%+v", s.ts, s)
		}
	}

	groups, _ := aggregateSamples(samples, false)
	if len(groups) != 1 {
		t.Fatalf("分组数 = %d, want 1", len(groups))
	}
	if got := groups[0]; got.n != 2 || len(got.tokIn) != 0 || len(got.tokOut) != 0 {
		t.Fatalf("聚合 = n:%d tokIn:%d tokOut:%d，want 2/0/0",
			got.n, len(got.tokIn), len(got.tokOut))
	}

	counts, ok, err := countTokenQuality(db, timeWindow{})
	if err != nil || !ok {
		t.Fatalf("countTokenQuality: ok=%v err=%v", ok, err)
	}
	if formatQualityCounts(counts) != "legacy=3" {
		t.Fatalf("token 质量计数 = %q, want legacy=3", formatQualityCounts(counts))
	}
}

// TestTrustedTokenIsRawSingleStep：message/snapshot_delta 已是单步原值，
// 第二行必须报 250，而不是再和第一行差分出 150。
func TestTrustedTokenIsRawSingleStep(t *testing.T) {
	db := newTestDB(t)
	insertStep(t, db, testStep{ts: 1000, total: i64(500), in: i64(100), out: i64(10),
		quality: "exact", tokenQuality: "message"})
	insertStep(t, db, testStep{ts: 2000, total: i64(800), in: i64(250), out: i64(25),
		quality: "bounded", tokenQuality: "snapshot_delta"})

	samples, _, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatalf("loadSteps: %v", err)
	}
	if len(samples) != 2 {
		t.Fatalf("样本数 = %d, want 2", len(samples))
	}
	first := sampleAt(t, samples, 1000)
	second := sampleAt(t, samples, 2000)
	if !first.tokenOK || first.inTok.Float64 != 100 || first.outTok.Float64 != 10 {
		t.Fatalf("首行 token = %+v，want 100/10 原值", first)
	}
	if !second.tokenOK || second.inTok.Float64 != 250 || second.outTok.Float64 != 25 {
		t.Fatalf("次行 token = %+v，want 250/25 原值（不能再差分）", second)
	}

	groups, _ := aggregateSamples(samples, false)
	got := groups[0]
	if len(got.tokIn) != 2 || got.tokIn[0] != 100 || got.tokIn[1] != 250 {
		t.Fatalf("tokIn = %v, want [100 250]", got.tokIn)
	}
	if len(got.tokOut) != 2 || got.tokOut[0] != 10 || got.tokOut[1] != 25 {
		t.Fatalf("tokOut = %v, want [10 25]", got.tokOut)
	}
}

// TestMissingAmbiguousNotMixed：missing/ambiguous 无法按请求归属，即使
// 误留了非 NULL 值也不能混进 token 统计；耗时统计保持独立。
func TestMissingAmbiguousNotMixed(t *testing.T) {
	db := newTestDB(t)
	insertStep(t, db, testStep{ts: 1000, total: i64(100), in: i64(100), out: i64(10),
		quality: "exact", tokenQuality: "message"})
	insertStep(t, db, testStep{ts: 2000, total: i64(200), in: nil, out: nil,
		quality: "exact", tokenQuality: "missing"})
	insertStep(t, db, testStep{ts: 3000, total: i64(300), in: nil, out: nil,
		quality: "exact", tokenQuality: "ambiguous"})
	// 防御性回归：即使记录层意外写了非 NULL 值，白名单也不放行。
	insertStep(t, db, testStep{ts: 4000, total: i64(400), in: i64(999), out: i64(99),
		quality: "exact", tokenQuality: "ambiguous"})

	samples, _, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatalf("loadSteps: %v", err)
	}
	if len(samples) != 4 {
		t.Fatalf("样本数 = %d, want 4（耗时不受 token 质量影响）", len(samples))
	}
	for _, s := range samples {
		if !s.latencyOK {
			t.Fatalf("ts=%d 应保留耗时样本", s.ts)
		}
		if s.ts != 1000 && (s.tokenOK || s.inTok.Valid) {
			t.Fatalf("ts=%d 的 non-trusted token 不应混入：%+v", s.ts, s)
		}
	}

	groups, _ := aggregateSamples(samples, false)
	got := groups[0]
	if got.n != 4 || len(got.tokIn) != 1 || got.tokIn[0] != 100 || len(got.tokOut) != 1 {
		t.Fatalf("聚合 = n:%d tokIn:%v tokOut:%v，want 4/[100]/[10]",
			got.n, got.tokIn, got.tokOut)
	}

	counts, _, err := countTokenQuality(db, timeWindow{})
	if err != nil {
		t.Fatalf("countTokenQuality: %v", err)
	}
	if got := formatQualityCounts(counts); got != "message=1,missing=1,ambiguous=2" {
		t.Fatalf("token 质量计数 = %q, want message=1,missing=1,ambiguous=2", got)
	}
}

// TestSuspectOnlyAffectsLatency：suspect 只剔除耗时样本，token 归属可信时
// 仍要统计；keep-suspect 打开后耗时样本恢复。
func TestSuspectOnlyAffectsLatency(t *testing.T) {
	db := newTestDB(t)
	// 1000 + 1000ms 越过下一步 1500 的开始 → 疑似错位。
	insertStep(t, db, testStep{ts: 1000, total: i64(1000), in: i64(100), out: i64(10),
		quality: "exact", tokenQuality: "message"})
	insertStep(t, db, testStep{ts: 1500, total: i64(200), in: i64(200), out: i64(20),
		quality: "exact", tokenQuality: "message"})

	samples, _, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatalf("loadSteps: %v", err)
	}
	if !sampleAt(t, samples, 1000).suspect {
		t.Fatal("ts=1000 应标记 suspect")
	}

	groups, _ := aggregateSamples(samples, false)
	got := groups[0]
	if got.n != 1 || got.dropped != 1 {
		t.Fatalf("n=%d dropped=%d，want 1/1", got.n, got.dropped)
	}
	if len(got.tokIn) != 2 || got.tokIn[0] != 100 || got.tokIn[1] != 200 {
		t.Fatalf("suspect 不应影响 token：tokIn=%v", got.tokIn)
	}

	groups, _ = aggregateSamples(samples, true)
	if groups[0].n != 2 || groups[0].dropped != 0 {
		t.Fatalf("keep-suspect 后 n=%d dropped=%d，want 2/0",
			groups[0].n, groups[0].dropped)
	}

	n, err := countSuspect(db, timeWindow{})
	if err != nil {
		t.Fatalf("countSuspect: %v", err)
	}
	if n != 1 {
		t.Fatalf("suspect = %d, want 1", n)
	}
}

// TestTokenIndependentOfLatencyQuality：token 质量与耗时质量是两套口径。
// 即使耗时被标成 incomplete（不参与耗时档位），只要 token 归属可信，
// 仍应进入 token 统计，且不会把耗时样本数抬高。
func TestTokenIndependentOfLatencyQuality(t *testing.T) {
	db := newTestDB(t)
	insertStep(t, db, testStep{ts: 1000, total: nil, in: i64(50), out: i64(5),
		status: "incomplete", quality: "incomplete", tokenQuality: "message"})
	insertStep(t, db, testStep{ts: 2000, total: i64(500), in: i64(100), out: i64(10),
		quality: "exact", tokenQuality: "message"})

	samples, _, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatalf("loadSteps: %v", err)
	}
	if len(samples) != 2 {
		t.Fatalf("样本数 = %d, want 2（token-only 行也要返回）", len(samples))
	}
	if sampleAt(t, samples, 1000).latencyOK {
		t.Fatal("incomplete 行不应计入耗时")
	}

	groups, _ := aggregateSamples(samples, false)
	got := groups[0]
	if got.n != 1 || len(got.tokIn) != 2 || got.tokIn[0] != 50 || got.tokIn[1] != 100 {
		t.Fatalf("聚合 = n:%d tokIn:%v，want 1/[50 100]", got.n, got.tokIn)
	}
}

// TestNoTokenQualityColumn：旧库没有 token_quality 列时，查询降级为
// 只报耗时，不能因为引用不存在的列而整体报错。
func TestNoTokenQualityColumn(t *testing.T) {
	db := newTestDBWith(t, false)
	insertStepOld(t, db, 1000, i64(500), i64(100), i64(10))

	samples, hasQuality, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatalf("loadSteps: %v", err)
	}
	if hasQuality {
		t.Fatal("旧库不应报告 token_quality 可用")
	}
	if len(samples) != 1 || !samples[0].latencyOK {
		t.Fatalf("旧库耗时样本 = %+v，want 1 行", samples)
	}
	if samples[0].tokenOK || samples[0].inTok.Valid {
		t.Fatalf("旧库不应有 token 样本：%+v", samples[0])
	}

	counts, ok, err := countTokenQuality(db, timeWindow{})
	if err != nil {
		t.Fatalf("countTokenQuality: %v", err)
	}
	if ok || counts != nil {
		t.Fatalf("旧库 token 质量应为 absent，got ok=%v counts=%v", ok, counts)
	}
}

func TestTokenQualityOrdering(t *testing.T) {
	db := newTestDB(t)
	qualities := []string{"legacy", "ambiguous", "snapshot_delta", "other", "message", "missing"}
	for i, q := range qualities {
		insertStep(t, db, testStep{
			ts: int64(1000 + i*100), total: i64(100),
			quality: "exact", tokenQuality: q,
		})
	}
	counts, ok, err := countTokenQuality(db, timeWindow{})
	if err != nil || !ok {
		t.Fatalf("countTokenQuality: ok=%v err=%v", ok, err)
	}
	want := "message=1,snapshot_delta=1,missing=1,ambiguous=1,legacy=1,other=1"
	if got := formatQualityCounts(counts); got != want {
		t.Fatalf("质量计数 = %q, want %q", got, want)
	}
}

func TestCollectorStats(t *testing.T) {
	db := newTestDB(t)

	if _, ok, err := collectorStats(db, timeWindow{}); err != nil || ok {
		t.Fatalf("缺表时应返回 ok=false，got ok=%v err=%v", ok, err)
	}

	_, err := db.Exec(`CREATE TABLE collector_runs (
		run_id TEXT NOT NULL,
		machine TEXT NOT NULL,
		started_at INTEGER NOT NULL,
		heartbeat_at INTEGER,
		stopped_at INTEGER,
		duplicate_events INTEGER NOT NULL DEFAULT 0,
		out_of_order_events INTEGER NOT NULL DEFAULT 0
	)`)
	if err != nil {
		t.Fatalf("schema collector_runs: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO collector_runs
		(run_id, machine, started_at, heartbeat_at, stopped_at, duplicate_events, out_of_order_events)
		VALUES ('r1', 'm1', 1000, 1800, 2000, 2, 1),
		       ('r2', 'm2', 1500, 2100, NULL, 1, 0)`); err != nil {
		t.Fatalf("insert collector_runs: %v", err)
	}

	s, ok, err := collectorStats(db, timeWindow{})
	if err != nil || !ok {
		t.Fatalf("collectorStats: ok=%v err=%v", ok, err)
	}
	if s.runs != 2 || s.machines != 2 || s.active != 1 {
		t.Fatalf("runs/machines/active = %d/%d/%d, want 2/2/1", s.runs, s.machines, s.active)
	}
	if s.duplicateEvents != 3 || s.outOfOrderEvents != 1 {
		t.Fatalf("dup/ooo = %d/%d, want 3/1", s.duplicateEvents, s.outOfOrderEvents)
	}
	if !s.lastHeartbeat.Valid || s.lastHeartbeat.Int64 != 2100 {
		t.Fatalf("last heartbeat = %+v, want 2100", s.lastHeartbeat)
	}
}

func openToolHealthDB(t *testing.T, withSource bool) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	schema := `CREATE TABLE tool_calls (ts INTEGER NOT NULL, status TEXT`
	if withSource {
		schema += `, completion_source TEXT`
	}
	schema += `)`
	if _, err := db.Exec(schema); err != nil {
		t.Fatalf("schema: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestLoadToolHealth(t *testing.T) {
	db := openToolHealthDB(t, true)
	for _, row := range []struct {
		ts     int64
		status string
		source any
	}{
		{100, "completed", "after"},
		{200, "running", nil},
		{300, "incomplete", "tool_timeout"},
		{400, "completed", "after_only"},
		{500, "error", nil},
	} {
		if _, err := db.Exec(`INSERT INTO tool_calls (ts,status,completion_source) VALUES (?,?,?)`,
			row.ts, row.status, row.source); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	h, ok, err := loadToolHealth(db, timeWindow{})
	if err != nil || !ok {
		t.Fatalf("loadToolHealth ok=%v err=%v", ok, err)
	}
	if h.total != 5 || h.completed != 2 || h.running != 1 || h.incomplete != 1 || h.other != 1 {
		t.Fatalf("tool health = %+v", h)
	}
	if h.timeout != 1 || h.afterOnly != 1 {
		t.Fatalf("tool sources = timeout:%d after_only:%d", h.timeout, h.afterOnly)
	}

	old := openToolHealthDB(t, false)
	if _, err := old.Exec(`INSERT INTO tool_calls (ts,status) VALUES (100,'completed'),(200,'running')`); err != nil {
		t.Fatalf("old insert: %v", err)
	}
	oh, ok, err := loadToolHealth(old, timeWindow{})
	if err != nil || !ok {
		t.Fatalf("old loadToolHealth ok=%v err=%v", ok, err)
	}
	if oh.completed != 1 || oh.running != 1 || oh.timeout != 0 || oh.afterOnly != 0 {
		t.Fatalf("old tool health = %+v", oh)
	}
}

func TestCountCollectorStops(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec(`CREATE TABLE collector_runs (
		run_id TEXT PRIMARY KEY, machine TEXT, started_at INTEGER,
		heartbeat_at INTEGER, stopped_at INTEGER, stop_reason TEXT)`); err != nil {
		t.Fatalf("schema: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO collector_runs
		(run_id,machine,started_at,heartbeat_at,stopped_at,stop_reason) VALUES
		('a','m',1,2,3,'plugin_unload'),
		('b','m',1,2,3,'plugin_unload'),
		('c','m',1,2,3,'lease_expired'),
		('d','m',1,2,3,NULL)`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	stops, ok, err := countCollectorStops(db, timeWindow{})
	if err != nil || !ok {
		t.Fatalf("countCollectorStops ok=%v err=%v", ok, err)
	}
	want := []collectorStopCount{{"plugin_unload", 2}, {"lease_expired", 1}, {"unknown", 1}}
	if len(stops) != len(want) {
		t.Fatalf("stops = %+v", stops)
	}
	for i := range want {
		if stops[i] != want[i] {
			t.Fatalf("stops[%d] = %+v, want %+v", i, stops[i], want[i])
		}
	}

	old, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open old: %v", err)
	}
	t.Cleanup(func() { old.Close() })
	if _, err := old.Exec(`CREATE TABLE collector_runs (
		run_id TEXT PRIMARY KEY, machine TEXT, started_at INTEGER,
		heartbeat_at INTEGER, stopped_at INTEGER)`); err != nil {
		t.Fatalf("old schema: %v", err)
	}
	if _, ok, err := countCollectorStops(old, timeWindow{}); err != nil || ok {
		t.Fatalf("旧库应报告 stop_reason 不可用：ok=%v err=%v", ok, err)
	}
}
