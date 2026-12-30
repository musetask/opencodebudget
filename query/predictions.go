package main

import (
	"database/sql"
	"fmt"
	"sort"
)

type predictionSample struct {
	agent, kind, source, confidence, taskClass   string
	modelP50, modelP90, intervalP50, intervalP90 sql.NullFloat64
	inputP50, outputP50, cacheP50                sql.NullFloat64
	model, interval, input, output, cache        sql.NullFloat64
	quality, tokenQuality                        string
}

type predictionAgg struct {
	key                                        string
	total, unavailable, lowConfidence          int
	model, interval, input, output             []float64
	modelWithinP90, intervalWithinP90          int
	modelAbs, intervalAbs, inputAbs, outputAbs []float64
}

func loadPredictionSamples(db *sql.DB, w timeWindow, filter statFilter, kind, source string) ([]predictionSample, bool, error) {
	if !predictionTableExists(db) {
		return nil, false, nil
	}
	q := `SELECT p.agent,p.kind,p.prediction_source,p.confidence,COALESCE(p.task_class,''),
 p.model_ms_p50,p.model_ms_p90,p.step_interval_ms_p50,p.step_interval_ms_p90,
 p.input_tokens_p50,p.output_tokens_p50,p.cache_read_p50,
 s.model_ms,s.step_interval_ms,s.input_tokens,s.output_tokens,s.cache_read,
 COALESCE(s.quality,''),COALESCE(s.token_quality,'')
 FROM step_predictions p LEFT JOIN steps s ON s.id=p.step_id WHERE 1=1`
	var args []any
	if c, a := w.where("p.predicted_at"); c != "" {
		q += " AND " + c
		args = append(args, a...)
	}
	if filter.machine != "" {
		q += " AND p.machine=?"
		args = append(args, filter.machine)
	}
	if kind != "" {
		q += " AND p.kind=?"
		args = append(args, kind)
	}
	if source != "" {
		q += " AND p.prediction_source=?"
		args = append(args, source)
	}
	q += " ORDER BY p.predicted_at,p.id"
	rows, err := db.Query(q, args...)
	if err != nil {
		return nil, true, err
	}
	defer rows.Close()
	var out []predictionSample
	for rows.Next() {
		var s predictionSample
		if err := rows.Scan(&s.agent, &s.kind, &s.source, &s.confidence, &s.taskClass,
			&s.modelP50, &s.modelP90, &s.intervalP50, &s.intervalP90,
			&s.inputP50, &s.outputP50, &s.cacheP50,
			&s.model, &s.interval, &s.input, &s.output, &s.cache,
			&s.quality, &s.tokenQuality); err != nil {
			return nil, true, err
		}
		out = append(out, s)
	}
	return out, true, rows.Err()
}

func predictionTableExists(db *sql.DB) bool {
	var n string
	err := db.QueryRow("SELECT name FROM sqlite_master WHERE type='table' AND name='step_predictions'").Scan(&n)
	return err == nil
}

func appendError(dst *[]float64, actual, predicted sql.NullFloat64) {
	if actual.Valid && predicted.Valid && predicted.Float64 > 0 {
		v := actual.Float64 - predicted.Float64
		if v < 0 {
			v = -v
		}
		*dst = append(*dst, v)
	}
}

func aggregatePredictions(samples []predictionSample) []*predictionAgg {
	groups := map[string]*predictionAgg{}
	for _, s := range samples {
		key := s.agent + ":" + s.taskClass + ":" + s.kind + ":" + s.source
		a := groups[key]
		if a == nil {
			a = &predictionAgg{key: key}
			groups[key] = a
		}
		a.total++
		if s.confidence == "unavailable" {
			a.unavailable++
		}
		if s.confidence == "low_confidence" {
			a.lowConfidence++
		}
		if s.model.Valid && s.modelP50.Valid && s.modelP50.Float64 > 0 {
			a.model = append(a.model, s.model.Float64)
			appendError(&a.modelAbs, s.model, s.modelP50)
			if s.modelP90.Valid && s.model.Float64 <= s.modelP90.Float64 {
				a.modelWithinP90++
			}
		}
		if s.interval.Valid && s.intervalP50.Valid && s.intervalP50.Float64 > 0 {
			a.interval = append(a.interval, s.interval.Float64)
			appendError(&a.intervalAbs, s.interval, s.intervalP50)
			if s.intervalP90.Valid && s.interval.Float64 <= s.intervalP90.Float64 {
				a.intervalWithinP90++
			}
		}
		trusted := s.tokenQuality == "message" || s.tokenQuality == "snapshot_delta"
		if trusted && s.input.Valid && s.inputP50.Valid {
			a.input = append(a.input, s.input.Float64)
			appendError(&a.inputAbs, s.input, s.inputP50)
		}
		if trusted && s.output.Valid && s.outputP50.Valid {
			a.output = append(a.output, s.output.Float64)
			appendError(&a.outputAbs, s.output, s.outputP50)
		}
	}
	result := make([]*predictionAgg, 0, len(groups))
	for _, a := range groups {
		result = append(result, a)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].key < result[j].key })
	return result
}

func mean(values []float64) float64 {
	if len(values) == 0 {
		return -1
	}
	var n float64
	for _, v := range values {
		n += v
	}
	return n / float64(len(values))
}
func pct(n, d int) string {
	if d == 0 {
		return "-"
	}
	return fmt.Sprintf("%.1f%%", 100*float64(n)/float64(d))
}
