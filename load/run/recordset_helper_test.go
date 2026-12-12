package run_test

import "github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"

func recordSetOf(n int) *batch.RecordSet {
	seen := batch.NewRecordSet()
	seen.SeeBatch(0, n)
	return seen
}
