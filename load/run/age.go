package run

import "time"

// caughtUp is the oldest record age under which shards count as caught up
// again: a queue under steady load is rarely empty, so its age is rarely 0.
const caughtUp = 1.0

// Sample is what the runner saw at one moment of a repeat, counted from
// the start of k6's run.
type Sample struct {
	At            time.Duration
	Ages          []ShardAge
	ResidentBytes float64
	QueueBytes    float64
}

// OldestAge is what a repeat's samples say about waiting records: the
// oldest record age (GLOSSARY.md) at its highest. Affected shards are the
// down receiver's, or in a ring change the ones that moved.
type OldestAge struct {
	MaxSeconds         float64 `json:"max_seconds"`
	MaxAffectedSeconds float64 `json:"max_affected_seconds"`
	MaxOthersSeconds   float64 `json:"max_others_seconds"`
	// CatchUpSeconds is from the fault's end until every affected shard
	// was under a second again; -1 if that never happened.
	CatchUpSeconds float64 `json:"catch_up_seconds"`
	PeakResidentMB float64 `json:"peak_resident_mb"`
	PeakQueueMB    float64 `json:"peak_queue_mb"`
}

// OldestAgeOf folds a repeat's samples. down is the down receiver's host:port,
// or "" when none is down.
func OldestAgeOf(samples []Sample, down string, faultEnd time.Duration) OldestAge {
	moved := movedShards(samples)
	affected := func(a ShardAge) bool { return (down != "" && a.Owner == down) || moved[a.Shard] }
	age := OldestAge{CatchUpSeconds: -1}
	for _, sample := range samples {
		worstAffected := 0.0
		for _, a := range sample.Ages {
			age.MaxSeconds = max(age.MaxSeconds, a.Seconds)
			if affected(a) {
				age.MaxAffectedSeconds = max(age.MaxAffectedSeconds, a.Seconds)
				worstAffected = max(worstAffected, a.Seconds)
			} else {
				age.MaxOthersSeconds = max(age.MaxOthersSeconds, a.Seconds)
			}
		}
		if age.CatchUpSeconds < 0 && sample.At >= faultEnd && sample.At > 0 && worstAffected < caughtUp && len(sample.Ages) > 0 {
			age.CatchUpSeconds = (sample.At - faultEnd).Seconds()
		}
		age.PeakResidentMB = max(age.PeakResidentMB, sample.ResidentBytes/(1<<20))
		age.PeakQueueMB = max(age.PeakQueueMB, sample.QueueBytes/(1<<20))
	}
	return age
}

// movedShards are the shards whose owner changed during the repeat.
func movedShards(samples []Sample) map[int64]bool {
	first := map[int64]string{}
	moved := map[int64]bool{}
	for _, sample := range samples {
		for _, a := range sample.Ages {
			owner, seen := first[a.Shard]
			if !seen {
				first[a.Shard] = a.Owner
			} else if owner != a.Owner {
				moved[a.Shard] = true
			}
		}
	}
	return moved
}
