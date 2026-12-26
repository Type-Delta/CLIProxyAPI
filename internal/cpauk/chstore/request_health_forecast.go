package chstore

import (
	"math"
	"slices"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/failureclass"
)

const (
	healthTrainingHours = 14 * 24
	minHealthAttempts   = 200
	overloadClass       = "provider.overloaded"
)

var providerHealthClasses = slices.DeleteFunc(failureclass.All(), func(class string) bool {
	return failureclass.Category(class) != "provider"
})

var providerHealthClassIndex = func() map[string]int {
	result := make(map[string]int, len(providerHealthClasses))
	for index, class := range providerHealthClasses {
		result[class] = index
	}
	return result
}()

type healthHour struct {
	start     time.Time
	succeeded int64
	failures  []int64
}

func (h *healthHour) addFailure(index int, count int64) {
	if h.failures == nil {
		h.failures = make([]int64, len(providerHealthClasses))
	}
	h.failures[index] += count
}

func (h healthHour) eligible() (failed, attempts int64) {
	for _, count := range h.failures {
		failed += count
	}
	return failed, h.succeeded + failed
}

type healthForecastModel struct {
	shape   [24]float64
	level   float64
	flat    []float64
	samples int64
}

func fitRequestHealth(history []healthHour) healthForecastModel {
	fit := healthForecastModel{flat: make([]float64, len(providerHealthClasses))}
	if len(history) == 0 {
		return fit
	}
	// Match the backtest's inclusive lag of 336 hours. The eligibility floor
	// counts only the most recent 336 observations.
	history = history[max(0, len(history)-healthTrainingHours-1):]
	overloaded := providerHealthClassIndex[overloadClass]
	var byHourFailures, byHourAttempts [24]float64
	var baseFailures, baseAttempts, recentAttempts float64
	for i, hour := range history {
		_, attempts := hour.eligible()
		age := float64(len(history) - 1 - i)
		seasonWeight := math.Exp2(-age / (4 * 24))
		recentWeight := math.Exp2(-age / 24)
		var overloadedCount int64
		if hour.failures != nil {
			overloadedCount = hour.failures[overloaded]
			for index, count := range hour.failures {
				fit.flat[index] += recentWeight * float64(count)
			}
		}
		baseFailures += seasonWeight * float64(overloadedCount)
		baseAttempts += seasonWeight * float64(attempts)
		recentAttempts += recentWeight * float64(attempts)
		utcHour := hour.start.UTC().Hour()
		byHourFailures[utcHour] += seasonWeight * float64(overloadedCount)
		byHourAttempts[utcHour] += seasonWeight * float64(attempts)
		if age < healthTrainingHours {
			fit.samples += attempts
		}
	}
	if baseAttempts == 0 {
		return fit
	}
	base := baseFailures / baseAttempts
	for hour := range fit.shape {
		failures, attempts := 20*base, 20.0
		for offset, weight := range []float64{0.0625, 0.5, 1, 0.5, 0.0625} {
			index := (hour + offset + 22) % 24
			failures += weight * byHourFailures[index]
			attempts += weight * byHourAttempts[index]
		}
		fit.shape[hour] = failures / attempts
	}
	actual, expected := 1.0, 1.0
	for _, hour := range history[max(0, len(history)-6):] {
		_, attempts := hour.eligible()
		if hour.failures != nil {
			actual += float64(hour.failures[overloaded])
		}
		expected += fit.shape[hour.start.UTC().Hour()] * float64(attempts)
	}
	fit.level = min(6, actual/expected)
	fit.flat[overloaded] = 0
	for index := range fit.flat {
		fit.flat[index] /= recentAttempts
	}
	return fit
}

func (fit healthForecastModel) rates(at time.Time) (overloaded, flatScale, total float64) {
	overloaded = min(1, fit.shape[at.UTC().Hour()]*fit.level)
	var flatTotal float64
	for _, rate := range fit.flat {
		flatTotal += rate
	}
	flatScale = 1
	if flatTotal > 1-overloaded {
		flatScale = (1 - overloaded) / flatTotal
	}
	return overloaded, flatScale, min(1, overloaded+flatTotal*flatScale)
}

// forecastRequestHealth consumes continuous UTC hour buckets ending at the
// last observed hour. Residuals only use forecasts trained before their target.
func forecastRequestHealth(history []healthHour, hours int) []model.RequestHealthForecast {
	fit := fitRequestHealth(history)
	if hours <= 0 || fit.samples < minHealthAttempts {
		return nil
	}
	residuals := make([]float64, 0)
	for origin := max(1, len(history)-7*24); origin < len(history); origin++ {
		past := fitRequestHealth(history[:origin])
		if past.samples < minHealthAttempts {
			continue
		}
		for _, target := range history[origin:min(origin+24, len(history))] {
			failures, attempts := target.eligible()
			if attempts == 0 {
				continue
			}
			_, _, predicted := past.rates(target.start)
			residuals = append(residuals, float64(failures)/float64(attempts)-predicted)
		}
	}
	slices.Sort(residuals)
	forecast := make([]model.RequestHealthForecast, 0, hours)
	start := history[len(history)-1].start.Add(time.Hour)
	for hour := 0; hour < hours; hour++ {
		at := start.Add(time.Duration(hour) * time.Hour)
		overloaded, flatScale, rate := fit.rates(at)
		byClass := make(map[string]float64, len(providerHealthClasses))
		for index, class := range providerHealthClasses {
			byClass[class] = fit.flat[index] * flatScale
		}
		byClass[overloadClass] = overloaded

		var low, high float64
		if len(residuals) >= 48 {
			last := float64(len(residuals) - 1)
			low = rate + residuals[int(math.Round(0.10*last))]
			high = rate + residuals[int(math.Round(0.90*last))]
		} else {
			// Approximate an 80% Wilson interval at the mean hourly volume.
			n := max(1, float64(fit.samples)/float64(min(len(history), healthTrainingHours)))
			const z = 1.281551565545
			center := (rate + z*z/(2*n)) / (1 + z*z/n)
			radius := z * math.Sqrt(rate*(1-rate)/n+z*z/(4*n*n)) / (1 + z*z/n)
			low, high = center-radius, center+radius
		}
		forecast = append(forecast, model.RequestHealthForecast{
			Start: at, FailureRate: rate, Low: max(0, min(rate, low)), High: min(1, max(rate, high)), ByClass: byClass,
		})
	}
	return forecast
}
