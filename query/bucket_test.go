package main

import (
	"testing"
	"time"
)

func dayMS(y int, m time.Month, d, h int) int64 {
	return time.Date(y, m, d, h, 0, 0, 0, time.UTC).UnixMilli()
}

// TestBucketLabelUTC：桶名按 UTC 归并，不受本地时区影响。
func TestBucketLabelUTC(t *testing.T) {
	ts := dayMS(2026, 12, 4, 13)
	if got := bucketLabel(ts, "day"); got != "2026-12-04" {
		t.Fatalf("day 桶 = %q, want 2026-12-04", got)
	}
	if got := bucketLabel(ts, "hour"); got != "2026-12-04T13" {
		t.Fatalf("hour 桶 = %q, want 2026-12-04T13", got)
	}

	// 东八区本地时间的 2026-12-05 02:00 是 UTC 2026-12-04T18:00。
	loc := time.FixedZone("UTC+8", 8*3600)
	local := time.Date(2026, 12, 5, 2, 0, 0, 0, loc).UnixMilli()
	if got := bucketLabel(local, "day"); got != "2026-12-04" {
		t.Fatalf("跨时区 day 桶 = %q, want 2026-12-04", got)
	}
}

func TestValidBucket(t *testing.T) {
	for _, mode := range []string{"", "day", "hour"} {
		if !validBucket(mode) {
			t.Fatalf("%q 应合法", mode)
		}
	}
	for _, mode := range []string{"week", "minute", "DAY"} {
		if validBucket(mode) {
			t.Fatalf("%q 应被拒绝", mode)
		}
	}
}

// TestAggregateBucketSplits：steps --bucket 按 day 拆组并保持时间序，
// 各桶计数之和等于原始样本数。
func TestAggregateBucketSplits(t *testing.T) {
	db := newTestDB(t)
	insertStep(t, db, testStep{ts: dayMS(2026, 12, 1, 10), total: i64(100), quality: "exact"})
	insertStep(t, db, testStep{ts: dayMS(2026, 12, 1, 20), total: i64(200), quality: "exact"})
	insertStep(t, db, testStep{ts: dayMS(2026, 12, 2, 10), total: i64(300), quality: "exact"})
	insertStep(t, db, testStep{ts: dayMS(2026, 12, 3, 10), total: i64(400), quality: "exact"})

	samples, _, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatalf("loadSteps: %v", err)
	}
	groups, _ := aggregateSamplesWithBucket(samples, false, "day")
	if len(groups) != 3 {
		t.Fatalf("日桶数 = %d, want 3", len(groups))
	}
	if groups[0].label != "bucket=2026-12-01 task=build kind=primary" {
		t.Fatalf("首桶标签 = %q", groups[0].label)
	}
	sum := 0
	for _, g := range groups {
		sum += g.n
	}
	if sum != len(samples) {
		t.Fatalf("桶内计数之和 = %d, want %d", sum, len(samples))
	}
	if groups[0].n != 2 || groups[1].n != 1 || groups[2].n != 1 {
		t.Fatalf("各桶计数 = %d/%d/%d, want 2/1/1", groups[0].n, groups[1].n, groups[2].n)
	}
}

// TestLoadBucketStatsEnumeratesWindow：3 天窗口按日分桶输出 4 个桶，
// 首尾截断、中间空桶补 0，桶内计数之和等于窗口总数。
func TestLoadBucketStatsEnumeratesWindow(t *testing.T) {
	db := newTestDB(t)
	if _, err := db.Exec(`CREATE TABLE tool_calls (ts INTEGER NOT NULL)`); err != nil {
		t.Fatalf("schema tool_calls: %v", err)
	}
	start := dayMS(2026, 12, 1, 12)
	insertStep(t, db, testStep{ts: start + int64(time.Hour/time.Millisecond), total: i64(100), quality: "exact"})
	insertStep(t, db, testStep{ts: start + int64(26*time.Hour/time.Millisecond), total: i64(200), quality: "exact"})
	insertStep(t, db, testStep{ts: start + int64(50*time.Hour/time.Millisecond), total: i64(300), quality: "bounded"})
	if _, err := db.Exec(`INSERT INTO tool_calls (ts) VALUES (?), (?)`,
		start+int64(time.Hour/time.Millisecond), start+int64(26*time.Hour/time.Millisecond)); err != nil {
		t.Fatalf("insert tool_calls: %v", err)
	}

	w := timeWindow{since: start, until: start + int64(72*time.Hour/time.Millisecond), hasSince: true, hasUntil: true}
	buckets, err := loadBucketStats(db, "day", w, true)
	if err != nil {
		t.Fatalf("loadBucketStats: %v", err)
	}
	if len(buckets) != 4 {
		t.Fatalf("日桶数 = %d, want 4（3 天窗口含首尾截断）", len(buckets))
	}
	wantLabels := []string{"2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04"}
	sum, toolSum := 0, 0
	for i, b := range buckets {
		if b.Bucket != wantLabels[i] {
			t.Fatalf("buckets[%d] = %s, want %s", i, b.Bucket, wantLabels[i])
		}
		sum += b.Steps
		toolSum += b.ToolCalls
	}
	if sum != 3 {
		t.Fatalf("桶内 steps 之和 = %d, want 3", sum)
	}
	if toolSum != 2 {
		t.Fatalf("桶内 tool_calls 之和 = %d, want 2", toolSum)
	}
	if buckets[3].Steps != 0 {
		t.Fatalf("空桶 steps = %d, want 0", buckets[3].Steps)
	}
	if buckets[0].Completed != 1 || buckets[0].Usable != 1 || buckets[0].Legacy != 0 {
		t.Fatalf("首桶状态计数错误：%+v", buckets[0])
	}

	total, err := countRows(db, "steps", w, "")
	if err != nil {
		t.Fatalf("countRows: %v", err)
	}
	if sum != total {
		t.Fatalf("桶内之和 = %d, 窗口总数 = %d", sum, total)
	}
}

// TestLoadBucketStatsHour：小时桶数量正确，空桶补 0。
func TestLoadBucketStatsHour(t *testing.T) {
	db := newTestDB(t)
	start := dayMS(2026, 12, 1, 12)
	w := timeWindow{since: start, until: start + int64(3*time.Hour/time.Millisecond), hasSince: true, hasUntil: true}
	insertStep(t, db, testStep{ts: start + int64(30*time.Minute/time.Millisecond), total: i64(100), quality: "exact"})
	insertStep(t, db, testStep{ts: start + int64(2*time.Hour/time.Millisecond) + int64(10*time.Minute/time.Millisecond),
		total: i64(200), quality: "exact"})

	buckets, err := loadBucketStats(db, "hour", w, true)
	if err != nil {
		t.Fatalf("loadBucketStats: %v", err)
	}
	if len(buckets) != 3 {
		t.Fatalf("小时桶数 = %d, want 3", len(buckets))
	}
	want := []string{"2026-12-01T12", "2026-12-01T13", "2026-12-01T14"}
	for i, b := range buckets {
		if b.Bucket != want[i] {
			t.Fatalf("buckets[%d] = %s, want %s", i, b.Bucket, want[i])
		}
	}
	if buckets[0].Steps != 1 || buckets[1].Steps != 0 || buckets[2].Steps != 1 {
		t.Fatalf("各小时桶 steps = %d/%d/%d, want 1/0/1",
			buckets[0].Steps, buckets[1].Steps, buckets[2].Steps)
	}
}

// TestLoadBucketStatsNoWindow：全时段只报数据里出现的桶，不补空桶。
func TestLoadBucketStatsNoWindow(t *testing.T) {
	db := newTestDB(t)
	insertStep(t, db, testStep{ts: dayMS(2026, 12, 1, 10), total: i64(100), quality: "exact"})
	insertStep(t, db, testStep{ts: dayMS(2026, 12, 5, 10), total: i64(100), quality: "exact"})

	buckets, err := loadBucketStats(db, "day", timeWindow{}, true)
	if err != nil {
		t.Fatalf("loadBucketStats: %v", err)
	}
	if len(buckets) != 2 || buckets[0].Bucket != "2026-12-01" || buckets[1].Bucket != "2026-12-05" {
		t.Fatalf("全时段桶 = %+v, want 只有 12-01 和 12-05", buckets)
	}
}

// TestLoadBucketStatsSuspectUsesDedupe：bucket 的 suspect 计数沿用 message 去重。
func TestLoadBucketStatsSuspectUsesDedupe(t *testing.T) {
	db := newTestDB(t)
	ts := dayMS(2026, 12, 1, 10)
	insertStep(t, db, testStep{ts: ts, messageID: "m1", total: i64(5000), quality: "bounded"})
	insertStep(t, db, testStep{ts: ts + 100, messageID: "m1", total: i64(100), quality: "exact"})
	insertStep(t, db, testStep{ts: ts + 200, messageID: "m2", total: i64(100), quality: "exact"})

	buckets, err := loadBucketStats(db, "day", timeWindow{}, true)
	if err != nil {
		t.Fatalf("loadBucketStats: %v", err)
	}
	if len(buckets) != 1 || buckets[0].Suspect != 0 {
		t.Fatalf("去重后 suspect = %+v, want 0", buckets)
	}
	buckets, err = loadBucketStats(db, "day", timeWindow{}, false)
	if err != nil {
		t.Fatalf("loadBucketStats no dedupe: %v", err)
	}
	if len(buckets) != 1 || buckets[0].Suspect != 1 {
		t.Fatalf("保留重试时 suspect = %+v, want 1", buckets)
	}
}

// TestLoadBucketStatsTooMany：显式窗口 + hour 桶过多时直接报错，不吐几十万行。
func TestLoadBucketStatsTooMany(t *testing.T) {
	db := newTestDB(t)
	w := timeWindow{since: 0, until: int64(3000 * time.Hour / time.Millisecond), hasSince: true, hasUntil: true}
	if _, err := loadBucketStats(db, "hour", w, true); err == nil {
		t.Fatal("超大小时桶应报错")
	}
}
