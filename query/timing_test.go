package main

import "testing"

func TestTimingMetricsStaySeparate(t *testing.T) {
	db := newTestDB(t)
	for _, stmt := range []string{
		`ALTER TABLE steps ADD COLUMN step_interval_ms INTEGER`,
		`ALTER TABLE steps ADD COLUMN model_ms INTEGER`,
		`INSERT INTO steps(ts,session_id,agent,provider,model,kind,machine,status,capture_version,quality,total_ms,step_interval_ms,model_ms,ttft_ms)
		 VALUES (1000,'timing','build','p','m','primary','x','completed',3,'bounded',800,700,NULL,100),
		 (2000,'timing','build','p','m','primary','x','completed',3,'exact',500,900,400,100),
		 (3000,'timing','build','p','m','primary','x','completed',2,'bounded',600,NULL,NULL,100)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	samples, _, err := loadSteps(db, "", "", "", "", "", timeWindow{})
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) != 3 {
		t.Fatalf("samples=%d", len(samples))
	}
	if samples[0].total.Float64 != 700 || samples[0].model.Valid {
		t.Fatalf("bounded interval must not masquerade as model duration: %+v", samples[0])
	}
	if samples[1].total.Float64 != 900 || samples[1].model.Float64 != 400 {
		t.Fatalf("exact model and step interval must stay separate: %+v", samples[1])
	}
	if samples[2].total.Float64 != 600 || samples[2].model.Valid {
		t.Fatalf("old bounded total only falls back to interval: %+v", samples[2])
	}
	groups, _ := aggregateSamples(samples, false)
	if len(groups) != 1 || len(groups[0].model) != 1 || len(groups[0].total) != 3 {
		t.Fatalf("coverage mismatch: %+v", groups)
	}
}

func TestHealthRejectsModelDurationOnBoundedRow(t *testing.T) {
	db := newTestDB(t)
	if _, err := db.Exec(`ALTER TABLE steps ADD COLUMN model_ms INTEGER`); err != nil {
		t.Fatal(err)
	}
	insertStep(t, db, testStep{ts: 1000, total: i64(500), quality: "bounded"})
	if _, err := db.Exec(`UPDATE steps SET model_ms=500`); err != nil {
		t.Fatal(err)
	}
	groups, _, err := loadHealth(db, "kind", 2000, timeWindow{})
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != 1 || groups[0].ModelN != 0 || groups[0].StepIntervalN != 1 {
		t.Fatalf("bounded row cannot count as exact model coverage: %+v", groups)
	}
}
