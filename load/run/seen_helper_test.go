package run_test

import "github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"

func seenOf(n int) *batch.Seen {
	seen := batch.NewSeen()
	seen.SeeBatch(0, n)
	return seen
}
