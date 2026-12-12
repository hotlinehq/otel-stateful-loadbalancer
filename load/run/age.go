package run

import "time"

// caughtUp is the oldest record age under which shards count as caught up
// again: a queue under steady load is rarely empty, so its age is rarely 0.
const caughtUp = 1.0

// Sample is what the runner saw at one moment of a repeat, counted from
// the start of k6's run: the Collector's latest numbers, and the size of
// the queue's storage on disk.
type Sample struct {
	At time.Duration
	Snapshot
	QueueBytes float64
}

// OldestAge is what a repeat's samples say about waiting records: the
// oldest record age (GLOSSARY.md) at its highest. Affected shards are the
// down receiver's, or in a ring change the ones that moved.
type OldestAge struct {
	MaxSeconds         float64 `json:"max_seconds"`
	MaxAffectedSeconds float64 `json:"max_affected_seconds"`
	MaxOthersSeconds   float64 `json:"max_others_seconds"`
	// CatchUpSeconds is from the fault's end, or in a ring change from
	// when a moved shard was first seen with its new owner, until every
	// affected shard was under a second again for good; -1 if that never
	// happened.
	CatchUpSeconds float64 `json:"catch_up_seconds"`
}

// OldestAgeOf folds a repeat's samples. down is the down receiver's
// host:port, or "" when none is down.
func OldestAgeOf(samples []Sample, down string, faultEnd time.Duration) OldestAge {
	moved, movedAt := movedShards(samples)
	from := faultEnd
	if down == "" && len(moved) > 0 {
		from = movedAt
	}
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
		switch {
		case sample.At < from || len(sample.Ages) == 0:
		case worstAffected >= caughtUp:
			// Behind again: only a later sample under a second counts.
			age.CatchUpSeconds = -1
		case age.CatchUpSeconds < 0:
			age.CatchUpSeconds = (sample.At - from).Seconds()
		}
	}
	return age
}

// PeaksOf gives the most memory the Collector held and the largest queue
// storage, in MiB.
func PeaksOf(samples []Sample) (residentMB, queueMB float64) {
	for _, sample := range samples {
		residentMB = max(residentMB, sample.ResidentBytes/(1<<20))
		queueMB = max(queueMB, sample.QueueBytes/(1<<20))
	}
	return residentMB, queueMB
}

// movedShards are the shards whose owner changed during the repeat, and
// when the first of them was seen with its new owner.
func movedShards(samples []Sample) (map[int64]bool, time.Duration) {
	first := map[int64]string{}
	moved := map[int64]bool{}
	var movedAt time.Duration
	for _, sample := range samples {
		for _, a := range sample.Ages {
			owner, seen := first[a.Shard]
			switch {
			case !seen:
				first[a.Shard] = a.Owner
			case owner != a.Owner && !moved[a.Shard]:
				if len(moved) == 0 {
					movedAt = sample.At
				}
				moved[a.Shard] = true
			}
		}
	}
	return moved, movedAt
}
