package monitor

import (
	"math"
	"sync/atomic"
)

// TimeGap tracks delay distribution statistics (count, sum, max) using atomic operations.
type TimeGap struct {
	count atomic.Int64
	sum   atomic.Int64
	max   atomic.Int64
}

// TimeGapSnapshot is a point-in-time snapshot of a TimeGap.
type TimeGapSnapshot struct {
	Count int64   `json:"count"`
	Avg   float64 `json:"avg"`
	Max   int64   `json:"max"`
}

// Record adds a new observed time gap value.
func (t *TimeGap) Record(gap int64) {
	t.count.Add(1)
	t.sum.Add(gap)

	for {
		cur := t.max.Load()
		if gap <= cur {
			break
		}
		if t.max.CompareAndSwap(cur, gap) {
			break
		}
	}
}

// Snapshot returns the current statistics and resets all counters.
func (t *TimeGap) Snapshot() TimeGapSnapshot {
	count := t.count.Swap(0)
	sum := t.sum.Swap(0)
	maxVal := t.max.Swap(0)

	var avg float64
	if count > 0 {
		avg = math.Round(float64(sum)/float64(count)*100) / 100
	}

	return TimeGapSnapshot{
		Count: count,
		Avg:   avg,
		Max:   maxVal,
	}
}
