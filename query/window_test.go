package main

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestParseWindowDefaultsAndBounds(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

	w, err := parseWindow("", "", now)
	if err != nil {
		t.Fatalf("parseWindow all-time: %v", err)
	}
	if w.specified() || w.hasSince || w.hasUntil {
		t.Fatalf("无参数应保持全时段，got %+v", w)
	}
	if got := windowHeader(w); got != "" {
		t.Fatalf("全时段不应输出 window header，got %q", got)
	}

	w, err = parseWindow("3d", "", now)
	if err != nil {
		t.Fatalf("parseWindow 3d: %v", err)
	}
	if !w.hasSince || !w.hasUntil {
		t.Fatalf("--since 3d 应得到 [since, now) 窗口，got %+v", w)
	}
	if w.since != now.Add(-72*time.Hour).UnixMilli() {
		t.Fatalf("since = %d, want %d", w.since, now.Add(-72*time.Hour).UnixMilli())
	}
	if w.until != now.UnixMilli() {
		t.Fatalf("只给 --since 时 until 应为 now，got %d", w.until)
	}
	if h := windowHeader(w); !strings.HasPrefix(h, "window since=") {
		t.Fatalf("显式窗口应输出 header，got %q", h)
	}

	until := now.Add(-time.Hour).Format(time.RFC3339)
	w, err = parseWindow("", until, now)
	if err != nil {
		t.Fatalf("parseWindow until-only: %v", err)
	}
	if w.hasSince || !w.hasUntil || w.until != now.Add(-time.Hour).UnixMilli() {
		t.Fatalf("--until only 窗口错误：%+v", w)
	}

	since := now.Add(-2 * time.Hour).Format(time.RFC3339)
	w, err = parseWindow(since, until, now)
	if err != nil {
		t.Fatalf("parseWindow both RFC3339: %v", err)
	}
	if !w.hasSince || !w.hasUntil || w.since >= w.until {
		t.Fatalf("RFC3339 窗口错误：%+v", w)
	}
}

func TestParseWindowRejectsInvalid(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

	for _, since := range []string{
		"0d", "-1d", "NaNd", "Infd", "1e100d", "106752d",
		"3dd", "3", "yesterday", "3s",
	} {
		t.Run("since="+since, func(t *testing.T) {
			if _, err := parseWindow(since, "", now); err == nil {
				t.Fatalf("--since %q 应被拒绝", since)
			}
		})
	}

	if _, err := parseWindow("", "not-rfc3339", now); err == nil {
		t.Fatal("非法 --until 应被拒绝")
	}

	same := now.Format(time.RFC3339)
	for _, until := range []string{same, now.Add(-time.Minute).Format(time.RFC3339)} {
		if _, err := parseWindow(same, until, now); err == nil {
			t.Fatalf("--until %q 不晚于 --since 应被拒绝", until)
		}
	}
}

func TestWindowHeaderFormat(t *testing.T) {
	w := timeWindow{since: 1000, until: 2000, hasSince: true, hasUntil: true}
	want := "window since=1970-01-01T00:00:01Z until=1970-01-01T00:00:02Z"
	if got := windowHeader(w); got != want {
		t.Fatalf("windowHeader = %q, want %q", got, want)
	}
}

func TestLoadStepsWindowBoundaries(t *testing.T) {
	db := newTestDB(t)
	for _, ts := range []int64{999, 1000, 1999, 2000} {
		insertStep(t, db, testStep{
			ts: ts, total: i64(100), quality: "exact", tokenQuality: "message",
		})
	}

	w := timeWindow{since: 1000, until: 2000, hasSince: true, hasUntil: true}
	samples, _, err := loadSteps(db, "", "", "", "", "", w)
	if err != nil {
		t.Fatalf("loadSteps window: %v", err)
	}
	if len(samples) != 2 {
		t.Fatalf("窗口样本数 = %d, want 2（左闭右开）", len(samples))
	}
	if samples[0].ts != 1000 || samples[1].ts != 1999 {
		t.Fatalf("窗口样本 = %d/%d, want 1000/1999", samples[0].ts, samples[1].ts)
	}

	all, _, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatalf("loadSteps all-time: %v", err)
	}
	if len(all) != 4 {
		t.Fatalf("全时段样本数 = %d, want 4", len(all))
	}
}

// TestSuspectUsesWindowedLead 确保时间窗先过滤、LEAD 再计算：窗口外
// 的下一步不能把边界样本误判为 suspect。
func TestSuspectUsesWindowedLead(t *testing.T) {
	db := newTestDB(t)
	// 1000 + 1200ms 越过 2000 的开始 → 全时段下是 suspect。
	insertStep(t, db, testStep{ts: 1000, total: i64(1200), quality: "exact", tokenQuality: "message"})
	insertStep(t, db, testStep{ts: 2000, total: i64(100), quality: "exact", tokenQuality: "message"})

	all, _, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatalf("loadSteps all: %v", err)
	}
	if !sampleAt(t, all, 1000).suspect {
		t.Fatal("全时段下 ts=1000 应为 suspect")
	}
	if n, err := countSuspect(db, timeWindow{}); err != nil || n != 1 {
		t.Fatalf("全时段 suspect = %d err=%v, want 1", n, err)
	}

	// 只保留第一行：窗口内没有下一步，不能拿窗口外 2000 判定 suspect。
	w := timeWindow{since: 1000, until: 1500, hasSince: true, hasUntil: true}
	windowed, _, err := loadSteps(db, "", "", "", "", "", w)
	if err != nil {
		t.Fatalf("loadSteps windowed: %v", err)
	}
	if len(windowed) != 1 {
		t.Fatalf("窗口样本数 = %d, want 1", len(windowed))
	}
	if windowed[0].suspect {
		t.Fatal("窗口内样本不应被窗口外下一步标为 suspect")
	}
	if n, err := countSuspect(db, w); err != nil || n != 0 {
		t.Fatalf("窗口内 suspect = %d err=%v, want 0", n, err)
	}

	w2 := timeWindow{since: 1000, until: 2500, hasSince: true, hasUntil: true}
	if n, err := countSuspect(db, w2); err != nil || n != 1 {
		t.Fatalf("放宽窗口后 suspect = %d err=%v, want 1", n, err)
	}
}

func TestCountRowsWindow(t *testing.T) {
	db := newTestDB(t)
	for _, r := range []struct {
		ts      int64
		session string
	}{{999, "s1"}, {1000, "s1"}, {1500, "s2"}, {1999, "s1"}, {2000, "s1"}} {
		insertStep(t, db, testStep{ts: r.ts, session: r.session, total: i64(10), quality: "exact"})
	}

	w := timeWindow{since: 1000, until: 2000, hasSince: true, hasUntil: true}
	if n, err := countRows(db, "steps", w, ""); err != nil || n != 3 {
		t.Fatalf("steps = %d err=%v, want 3", n, err)
	}
	if n, err := countRows(db, "steps", w, `status = 'completed'`); err != nil || n != 3 {
		t.Fatalf("completed = %d err=%v, want 3", n, err)
	}
	if n, err := countDistinct(db, "steps", "session_id", w); err != nil || n != 2 {
		t.Fatalf("sessions = %d err=%v, want 2", n, err)
	}
	if n, err := countRows(db, "steps", timeWindow{}, ""); err != nil || n != 5 {
		t.Fatalf("全时段 steps = %d err=%v, want 5", n, err)
	}
}

// TestCountRowsLegacyWindowPrecedence 确保 legacy 的 OR 条件整体与窗口
// 条件做 AND，而不是只让 OR 的右半边受窗口限制。
func TestCountRowsLegacyWindowPrecedence(t *testing.T) {
	db := newTestDB(t)
	insertStep(t, db, testStep{ts: 1500, captureVersion: 1, quality: "legacy"})
	insertStep(t, db, testStep{ts: 2500, captureVersion: 1, quality: "legacy"})

	w := timeWindow{since: 1000, until: 2000, hasSince: true, hasUntil: true}
	n, err := countRows(db, "steps", w, `capture_version < 2 OR quality = 'legacy'`)
	if err != nil {
		t.Fatalf("countRows legacy: %v", err)
	}
	if n != 1 {
		t.Fatalf("窗口内 legacy = %d, want 1", n)
	}
}

func TestCountTokenQualityWindow(t *testing.T) {
	db := newTestDB(t)
	insertStep(t, db, testStep{ts: 1000, total: i64(10), tokenQuality: "legacy"})
	insertStep(t, db, testStep{ts: 2000, total: i64(10), tokenQuality: "message"})
	insertStep(t, db, testStep{ts: 3000, total: i64(10), tokenQuality: "message"})

	w := timeWindow{since: 2000, until: 3000, hasSince: true, hasUntil: true}
	counts, ok, err := countTokenQuality(db, w)
	if err != nil || !ok {
		t.Fatalf("countTokenQuality: ok=%v err=%v", ok, err)
	}
	if got := formatQualityCounts(counts); got != "message=1" {
		t.Fatalf("窗口 token 质量 = %q, want message=1", got)
	}
	all, _, err := countTokenQuality(db, timeWindow{})
	if err != nil {
		t.Fatalf("countTokenQuality all: %v", err)
	}
	if got := formatQualityCounts(all); got != "message=2,legacy=1" {
		t.Fatalf("全时段 token 质量 = %q, want message=2,legacy=1", got)
	}
}

func TestCollectorStatsWindowOverlap(t *testing.T) {
	db := newTestDB(t)
	if _, err := db.Exec(`CREATE TABLE collector_runs (
		run_id TEXT NOT NULL,
		machine TEXT NOT NULL,
		started_at INTEGER NOT NULL,
		heartbeat_at INTEGER,
		stopped_at INTEGER,
		duplicate_events INTEGER NOT NULL DEFAULT 0,
		out_of_order_events INTEGER NOT NULL DEFAULT 0
	)`); err != nil {
		t.Fatalf("schema collector_runs: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO collector_runs
		(run_id, machine, started_at, heartbeat_at, stopped_at, duplicate_events, out_of_order_events)
		VALUES ('r1', 'm1', 1000, 1800, 2000, 2, 1),
		       ('r2', 'm2', 1500, 2100, NULL, 1, 0),
		       ('r3', 'm3', 500, 700, 800, 10, 5),
		       ('r4', 'm4', 5000, 5100, NULL, 20, 7)`); err != nil {
		t.Fatalf("insert collector_runs: %v", err)
	}

	w := timeWindow{since: 1000, until: 4000, hasSince: true, hasUntil: true}
	s, ok, err := collectorStats(db, w)
	if err != nil || !ok {
		t.Fatalf("collectorStats: ok=%v err=%v", ok, err)
	}
	if s.runs != 2 || s.machines != 2 || s.active != 1 {
		t.Fatalf("窗口 runs/machines/active = %d/%d/%d, want 2/2/1",
			s.runs, s.machines, s.active)
	}
	if s.duplicateEvents != 3 || s.outOfOrderEvents != 1 {
		t.Fatalf("窗口 dup/ooo = %d/%d, want 3/1", s.duplicateEvents, s.outOfOrderEvents)
	}
	if !s.lastHeartbeat.Valid || s.lastHeartbeat.Int64 != 2100 {
		t.Fatalf("窗口 last heartbeat = %+v, want 2100", s.lastHeartbeat)
	}

	all, _, err := collectorStats(db, timeWindow{})
	if err != nil {
		t.Fatalf("collectorStats all: %v", err)
	}
	if all.runs != 4 || all.active != 2 || all.duplicateEvents != 33 {
		t.Fatalf("全时段 collector 汇总错误：%+v", all)
	}
}

func TestLoadHealthWindow(t *testing.T) {
	db := newFullHealthDB(t)
	addHealthStep(t, db, healthFixtureStep{ts: 999, kind: "primary", status: "completed",
		quality: "exact", total: hptr(10), modelMs: hptr(10)})
	addHealthStep(t, db, healthFixtureStep{ts: 1000, kind: "primary", status: "completed",
		quality: "exact", total: hptr(10), modelMs: hptr(10)})
	addHealthStep(t, db, healthFixtureStep{ts: 2000, kind: "primary", status: "streaming",
		quality: "pending"})
	addHealthStep(t, db, healthFixtureStep{ts: 3000, kind: "secondary", status: "completed",
		quality: "bounded", total: hptr(10)})

	w := timeWindow{since: 1000, until: 2000, hasSince: true, hasUntil: true}
	groups, _, err := loadHealth(db, "kind", 4000, w)
	if err != nil {
		t.Fatalf("loadHealth window: %v", err)
	}
	if len(groups) != 1 || groups[0].Kind != "primary" {
		t.Fatalf("窗口分组 = %+v, want 只有 primary", groups)
	}
	if groups[0].N != 1 || groups[0].Completed != 1 || groups[0].Streaming != 0 {
		t.Fatalf("窗口 primary = %+v, want n=1 completed=1", groups[0])
	}

	w2 := timeWindow{since: 2000, until: 3000, hasSince: true, hasUntil: true}
	groups, _, err = loadHealth(db, "kind", 4000, w2)
	if err != nil {
		t.Fatalf("loadHealth streaming window: %v", err)
	}
	if len(groups) != 1 || groups[0].Streaming != 1 || groups[0].N != 1 {
		t.Fatalf("窗口 secondary = %+v, want 只有 streaming primary", groups)
	}
	if groups[0].OldestStreamingAgeMs != 2000 {
		t.Fatalf("窗口内最老悬挂 = %d, want 2000", groups[0].OldestStreamingAgeMs)
	}

	all, _, err := loadHealth(db, "kind", 4000, timeWindow{})
	if err != nil {
		t.Fatalf("loadHealth all: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("全时段分组数 = %d, want 2", len(all))
	}
}

func TestCountCompletionSources(t *testing.T) {
	db := newFullHealthDB(t)
	addHealthStep(t, db, healthFixtureStep{ts: 1000, kind: "primary", status: "completed",
		completionSource: "session_step_ended"})
	addHealthStep(t, db, healthFixtureStep{ts: 1100, kind: "primary", status: "completed",
		completionSource: ""}) // NULL/空串 → unknown
	addHealthStep(t, db, healthFixtureStep{ts: 1200, kind: "primary", status: "incomplete",
		completionSource: "collector_stopped"})
	// 窗口内但 capture_version=1，必须排除。
	addHealthStep(t, db, healthFixtureStep{ts: 1150, kind: "primary", status: "completed",
		completionSource: "session_step_ended", captureVersion: hptr(1)})
	// until 为开区间，1300 不应计入。
	addHealthStep(t, db, healthFixtureStep{ts: 1300, kind: "secondary", status: "completed",
		completionSource: "session_step_ended"})

	w := timeWindow{since: 1000, until: 1300, hasSince: true, hasUntil: true}
	counts, ok, err := countCompletionSources(db, w)
	if err != nil || !ok {
		t.Fatalf("countCompletionSources: ok=%v err=%v", ok, err)
	}
	var got []string
	for _, c := range counts {
		got = append(got, fmt.Sprintf("%s/%s/%s=%d", c.Kind, c.Status, c.Source, c.N))
	}
	want := []string{
		"primary/completed/session_step_ended=1",
		"primary/completed/unknown=1",
		"primary/incomplete/collector_stopped=1",
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("来源汇总 = %v, want %v", got, want)
	}
}

func TestCountCompletionSourcesAbsent(t *testing.T) {
	db := newHealthDB(t, healthDBOptions{})
	_, ok, err := countCompletionSources(db, timeWindow{})
	if err != nil {
		t.Fatalf("countCompletionSources: %v", err)
	}
	if ok {
		t.Fatal("缺少 completion_source 列时应返回 ok=false")
	}
}
