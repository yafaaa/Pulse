package stats

import "math"

type Sample struct {
	StatusCode int
	LatencyMs  float64
}

type Report struct {
	TotalCount   int
	SuccessCount int
	PacketLoss   float64
	AvgLatency   float64
	MinLatency   float64
	MaxLatency   float64
	JitterMs     float64
	Trend        string
}


func Calculate(samples []Sample) Report {
	report := Report{TotalCount: len(samples)}
	if len(samples) == 0 {
		return report
	}

	var latencies []float64
	var sum float64

	for _, s := range samples {
		if s.StatusCode > 0 {
			report.SuccessCount++
			latencies = append(latencies, s.LatencyMs)
			sum += s.LatencyMs

			if len(latencies) == 1 || s.LatencyMs < report.MinLatency {
				report.MinLatency = s.LatencyMs
			}
			if s.LatencyMs > report.MaxLatency {
				report.MaxLatency = s.LatencyMs
			}
		}
	}

	report.PacketLoss = float64((report.TotalCount-report.SuccessCount)*100) / float64(report.TotalCount)
	if report.SuccessCount == 0 {
		report.Trend = "DOWN"
		return report
	}

	report.AvgLatency = sum / float64(report.SuccessCount)

	if report.SuccessCount >= 2 {
		var varianceSum float64
		for _, lat := range latencies {
			diff := lat - report.AvgLatency
			varianceSum += diff * diff
		}
		report.JitterMs = math.Sqrt(varianceSum / float64(len(latencies)))
	}

	if report.SuccessCount >= 6 {
		splitIdx := report.SuccessCount - 5
		baseline := mean(latencies[:splitIdx])
		recentAvg := mean(latencies[splitIdx:])

		if recentAvg > baseline*1.25 {
			report.Trend = "DEGRADING"
		} else if recentAvg < baseline*0.85 {
			report.Trend = "IMPROVING"
		} else {
			report.Trend = "STABLE"
		}
	} else {
		report.Trend = "INSUFFICIENT DATA"
	}

	return report
}

func HealthScore(r Report) int {
	if r.TotalCount == 0 || r.SuccessCount == 0 {
		return 0
	}

	score := 100.0
	score -= r.PacketLoss * 2.0

	if r.AvgLatency > 100.0 {
		pt := (r.AvgLatency - 100.0) * 0.05
		if pt > 35.0 {
			pt = 35.0
		}
		score -= pt
	}

	if r.JitterMs > 15.0 {
		pt := (r.JitterMs - 15.0) * 0.25
		if pt > 15.0 {
			pt = 15.0
		}
		score -= pt
	}

	if score < 0 {
		return 0
	}
	return int(math.Round(score))
}

func mean(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	var sum float64
	for _, val := range vals {
		sum += val
	}
	return sum / float64(len(vals))
}