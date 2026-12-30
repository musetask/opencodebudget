package main

import (
	"database/sql"
	"testing"
)

func TestAggregatePredictions(t *testing.T) {
	s := []predictionSample{
		{agent: "build", taskClass: "simple", kind: "primary", source: "machine_model", confidence: "normal", modelP50: n(10), modelP90: n(20), model: n(12), intervalP50: n(15), intervalP90: n(30), interval: n(20), tokenQuality: "message", inputP50: n(100), input: n(120), outputP50: n(10), output: n(8)},
		{agent: "build", taskClass: "simple", kind: "primary", source: "machine_model", confidence: "low_confidence", modelP50: n(10), modelP90: n(20), model: n(25), intervalP50: n(15), intervalP90: n(30), interval: n(40), tokenQuality: "missing"},
		{agent: "explore", taskClass: "complex", kind: "primary", source: "unavailable", confidence: "unavailable"},
	}
	g := aggregatePredictions(s)
	if len(g) != 2 {
		t.Fatalf("groups=%d", len(g))
	}
	var a *predictionAgg
	for _, x := range g {
		if x.key == "build:simple:primary:machine_model" {
			a = x
		}
	}
	if a == nil {
		t.Fatal("missing group")
	}
	if len(a.model) != 2 || a.modelWithinP90 != 1 || a.unavailable != 0 {
		t.Fatalf("bad aggregate: %+v", a)
	}
}

func n(v float64) sql.NullFloat64 { return sql.NullFloat64{Float64: v, Valid: true} }
