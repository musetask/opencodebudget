package main

import (
	"database/sql"
	"testing"
)

// TestMessageDedupePrefersExact：同一 message 的 bounded+exact 只保留 exact，
// 即使 exact 的 ts 更晚。--keep-duplicates 保留两行原始视图。
func TestMessageDedupePrefersExact(t *testing.T) {
	db := newTestDB(t)
	insertStep(t, db, testStep{ts: 1000, messageID: "m1", total: i64(500), quality: "bounded"})
	insertStep(t, db, testStep{ts: 1200, messageID: "m1", total: i64(900), quality: "exact"})

	samples, _, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatalf("loadSteps: %v", err)
	}
	if len(samples) != 1 || samples[0].ts != 1200 {
		t.Fatalf("默认视图 = %+v, want 只保留 exact 的 ts=1200", samples)
	}

	raw, _, err := loadStepsWith(db, "", "", "", "", "", timeWindow{}, false)
	if err != nil {
		t.Fatalf("loadStepsWith keep-duplicates: %v", err)
	}
	if len(raw) != 2 {
		t.Fatalf("--keep-duplicates 应保留 2 行，got %d", len(raw))
	}
}

// TestMessageDedupeKeepsLatest：没有 exact 时取最新 ts。
func TestMessageDedupeKeepsLatest(t *testing.T) {
	db := newTestDB(t)
	insertStep(t, db, testStep{ts: 1000, messageID: "m1", total: i64(500)})
	insertStep(t, db, testStep{ts: 1500, messageID: "m1", total: i64(700)})

	samples, _, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatalf("loadSteps: %v", err)
	}
	if len(samples) != 1 || samples[0].ts != 1500 || samples[0].total.Float64 != 700 {
		t.Fatalf("默认视图 = %+v, want 最新 ts=1500 total=700", samples)
	}
}

// TestMessageDedupeIgnoresNullMessage：message_id 为空的行彼此独立，不能
// 被当成同一个 message 归并。
func TestMessageDedupeIgnoresNullMessage(t *testing.T) {
	db := newTestDB(t)
	insertStep(t, db, testStep{ts: 1000, total: i64(100)})
	insertStep(t, db, testStep{ts: 1500, total: i64(200)})

	samples, _, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatalf("loadSteps: %v", err)
	}
	if len(samples) != 2 {
		t.Fatalf("NULL message 行不应归并，got %d 行", len(samples))
	}
}

// TestMessageDedupeAvoidsFalseSuspect：重试行的超长耗时不能把相邻 step
// 误判为 suspect。去重必须先于 LEAD。
func TestMessageDedupeAvoidsFalseSuspect(t *testing.T) {
	db := newTestDB(t)
	// 重试的第一行声称跑了 5000ms，若参与 LEAD 会让 1000 行越过 1100 的下一步。
	insertStep(t, db, testStep{ts: 1000, messageID: "m1", total: i64(5000), quality: "bounded"})
	insertStep(t, db, testStep{ts: 1100, messageID: "m1", total: i64(100), quality: "exact"})
	insertStep(t, db, testStep{ts: 1200, messageID: "m2", total: i64(100), quality: "exact"})

	samples, _, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatalf("loadSteps: %v", err)
	}
	if len(samples) != 2 {
		t.Fatalf("默认视图 = %d 行, want 2", len(samples))
	}
	for _, s := range samples {
		if s.suspect {
			t.Fatalf("去重后 ts=%d 不应是 suspect", s.ts)
		}
	}
	if n, err := countSuspect(db, timeWindow{}); err != nil || n != 0 {
		t.Fatalf("去重后 suspect = %d err=%v, want 0", n, err)
	}

	raw, _, err := loadStepsWith(db, "", "", "", "", "", timeWindow{}, false)
	if err != nil {
		t.Fatalf("loadStepsWith: %v", err)
	}
	if !sampleAt(t, raw, 1000).suspect {
		t.Fatal("保留重试原始视图时 ts=1000 应为 suspect")
	}
}

// TestMessageDedupeAbsentColumn：旧库没有 message_id 列时自动退回去重前视图。
func TestMessageDedupeAbsentColumn(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec(`CREATE TABLE steps (
		id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL, session_id TEXT NOT NULL,
		agent TEXT NOT NULL, provider TEXT NOT NULL, model TEXT NOT NULL, kind TEXT NOT NULL,
		ttft_ms INTEGER, total_ms INTEGER, input_tokens INTEGER, output_tokens INTEGER,
		cache_read INTEGER, context_chars INTEGER, max_tokens INTEGER, machine TEXT NOT NULL,
		project TEXT, status TEXT, capture_version INTEGER NOT NULL DEFAULT 3,
		quality TEXT NOT NULL DEFAULT 'bounded', token_quality TEXT NOT NULL DEFAULT 'legacy')`); err != nil {
		t.Fatalf("schema: %v", err)
	}
	for _, ts := range []int64{1000, 1500} {
		if _, err := db.Exec(`INSERT INTO steps
			(ts, session_id, agent, provider, model, kind, total_ms, machine, status,
			 capture_version, quality, token_quality)
			VALUES (?, 's', 'build', 'p', 'm', 'primary', 100, 'x', 'completed', 3, 'exact', 'message')`, ts); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	samples, _, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatalf("loadSteps 旧库: %v", err)
	}
	if len(samples) != 2 {
		t.Fatalf("旧库应保留 2 行，got %d", len(samples))
	}
}

// TestCacheVisibility：cache_read_n 只数可信 usage 样本，ratio 用总和计算；
// 无 cache 样本时降级为 -。
func TestCacheVisibility(t *testing.T) {
	db := newTestDB(t)
	insertStep(t, db, testStep{ts: 1000, in: i64(100), out: i64(10), cache: i64(0),
		quality: "exact", tokenQuality: "message"})
	insertStep(t, db, testStep{ts: 2000, in: i64(100), out: i64(10), cache: i64(300),
		quality: "exact", tokenQuality: "message"})
	// cache_read 为 NULL：计入 token，但不进 cache 样本。
	insertStep(t, db, testStep{ts: 3000, in: i64(100), out: i64(10),
		quality: "exact", tokenQuality: "message"})
	// 不可信 usage：即使写了 cache_read 也不能进 cache 统计。
	insertStep(t, db, testStep{ts: 4000, in: i64(100), out: i64(10), cache: i64(9999),
		quality: "exact", tokenQuality: "legacy"})

	samples, _, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatalf("loadSteps: %v", err)
	}
	groups, _ := aggregateSamples(samples, false)
	g := groups[0]
	if len(g.tokIn) != 3 {
		t.Fatalf("tokIn 样本 = %v, want 3", g.tokIn)
	}
	if len(g.cache) != 2 || g.cache[0] != 0 || g.cache[1] != 300 {
		t.Fatalf("cache 样本 = %v, want [0 300]", g.cache)
	}
	if got := num(Percentile(g.cache, 0.5)); got != "0" {
		t.Fatalf("cache p50 = %s, want 0", got)
	}
	if got := num(Percentile(g.cache, 0.9)); got != "300" {
		t.Fatalf("cache p90 = %s, want 300", got)
	}
	if got := cacheRatio(g.cache, g.cacheDenom); got != "60.0%" {
		t.Fatalf("cache_ratio = %s, want 60.0%%", got)
	}
}

// TestCacheAbsent：cache_read 全 NULL / 旧库无 token_quality 时全部降级。
func TestCacheAbsent(t *testing.T) {
	db := newTestDB(t)
	insertStep(t, db, testStep{ts: 1000, in: i64(100), out: i64(10),
		quality: "exact", tokenQuality: "message"})
	samples, _, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatalf("loadSteps: %v", err)
	}
	groups, _ := aggregateSamples(samples, false)
	g := groups[0]
	if len(g.cache) != 0 {
		t.Fatalf("cache 样本 = %v, want 0", g.cache)
	}
	if got := num(Percentile(g.cache, 0.5)); got != "-" {
		t.Fatalf("cache p50 = %s, want -", got)
	}
	if got := cacheRatio(g.cache, g.cacheDenom); got != "-" {
		t.Fatalf("cache_ratio = %s, want -", got)
	}

	old := newTestDBWith(t, false)
	insertStepOld(t, old, 1000, i64(500), i64(100), i64(10))
	oldSamples, hasQuality, err := loadSteps(old, "", "", "", "", "", timeWindow{})
	if err != nil || hasQuality {
		t.Fatalf("旧库 loadSteps ok=%v err=%v", hasQuality, err)
	}
	if len(oldSamples) != 1 || oldSamples[0].cacheOK || oldSamples[0].cacheRead.Valid {
		t.Fatalf("旧库不应有 cache 样本：%+v", oldSamples)
	}
}
