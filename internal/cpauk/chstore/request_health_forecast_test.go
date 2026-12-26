package chstore

import (
	"encoding/csv"
	"math"
	"os"
	"strconv"
	"testing"
	"time"
)

func TestForecastRequestHealth(t *testing.T) {
	history := make([]healthHour, healthTrainingHours+1)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	overloaded := providerHealthClassIndex[overloadClass]
	for i := range history {
		at := start.Add(time.Duration(i) * time.Hour)
		failures := int64(10)
		if at.Hour() >= 8 && at.Hour() < 16 {
			failures = 40
		}
		history[i] = healthHour{start: at, succeeded: 100 - failures}
		history[i].addFailure(overloaded, failures)
	}
	cycle := forecastRequestHealth(history, 24)
	if len(cycle) != 24 || cycle[11].FailureRate <= 2*cycle[0].FailureRate {
		t.Fatalf("forecast does not recover the daily cycle: %+v", cycle)
	}
	for _, point := range cycle {
		if point.Low < 0 || point.High > 1 || point.Low > point.FailureRate || point.High < point.FailureRate {
			t.Fatalf("invalid interval: %+v", point)
		}
	}
	for i := len(history) - 6; i < len(history); i++ {
		history[i].addFailure(overloaded, 30)
		history[i].succeeded -= 30
	}
	if shifted := forecastRequestHealth(history, 24); shifted[11].FailureRate <= cycle[11].FailureRate {
		t.Fatalf("level shift: old %.3f, shifted %.3f", cycle[11].FailureRate, shifted[11].FailureRate)
	}
	if sparse := forecastRequestHealth(history[:1], 24); sparse != nil {
		t.Fatalf("sparse data produced a forecast: %+v", sparse)
	}
	for i := range history {
		history[i].succeeded, history[i].failures = 0, nil
	}
	if empty := forecastRequestHealth(history, 24); empty != nil {
		t.Fatalf("no traffic produced a forecast: %+v", empty)
	}
	for i := range history {
		history[i].succeeded = 100
	}
	for _, point := range forecastRequestHealth(history, 24) {
		if point.FailureRate != 0 {
			t.Fatalf("no failures produced a nonzero forecast: %+v", point)
		}
	}
}

// Replays the overload-only target and sample weighting from bt2.py against
// the production estimator. The fixture is supplied outside the repository.
func TestRequestHealthBacktest(t *testing.T) {
	path := os.Getenv("CPA_HEALTH_BACKTEST_TSV")
	if path == "" {
		t.Skip("set CPA_HEALTH_BACKTEST_TSV to the supplied hourly export")
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	reader := csv.NewReader(file)
	reader.Comma = '\t'
	records, err := reader.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	parse := func(value string) int64 {
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	first := parse(records[1][0])
	last := parse(records[len(records)-1][0])
	history := make([]healthHour, last-first+1)
	for i := range history {
		history[i].start = time.Unix((first+int64(i))*3600, 0).UTC()
	}
	index := providerHealthClassIndex[overloadClass]
	for _, record := range records[1:] {
		bucket := &history[parse(record[0])-first]
		bucket.succeeded += parse(record[2])
		bucket.addFailure(index, parse(record[3]))
	}
	var weightedError, totalWeight float64
	for origin := healthTrainingHours; origin < len(history)-25; origin += 3 {
		fit := fitRequestHealth(history[:origin+1])
		for _, target := range history[origin+1 : origin+25] {
			failures, attempts := target.eligible()
			if attempts < 10 {
				continue
			}
			predicted, _, _ := fit.rates(target.start)
			weight := float64(min(500, attempts))
			weightedError += weight * math.Abs(predicted-float64(failures)/float64(attempts))
			totalWeight += weight
		}
	}
	mae := weightedError / totalWeight
	t.Logf("overload-only weighted MAE %.4f (weighted observations %.0f)", mae, totalWeight)
	if math.IsNaN(mae) || math.Abs(mae-0.123) > 0.003 {
		t.Fatalf("weight-adjusted MAE %.4f, expected about 0.123", mae)
	}
}
