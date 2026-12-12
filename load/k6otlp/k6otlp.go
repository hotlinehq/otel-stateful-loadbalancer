// Package k6otlp adds k6/x/otlp-load to k6: OTLP batches built as protobuf
// in Go, by load/batch, for the k6 script to send over HTTP (Peter,
// 2026-12-12, Q2: our own k6 build, so encoding costs k6 little and the
// load balancer reads protobuf, as real clients send it). Built into k6 with xk6;
// see load/README.md.
//
// It only passes calls on: what it does is in load/batch, tested there.
package k6otlp

import (
	"fmt"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"
	"go.k6.io/k6/js/modules"
)

func init() {
	modules.Register("k6/x/otlp-load", &root{})
}

// root is made once per k6 process and shared by every virtual user, so
// they number records from one counter and mark accepted batches in one
// set.
type root struct {
	lock     sync.Mutex
	maker    *batch.Maker
	accepted *batch.RecordSet
}

// NewModuleInstance is called once for each virtual user.
func (r *root) NewModuleInstance(vu modules.VU) modules.Instance {
	return &instance{root: r, vu: vu}
}

type instance struct {
	root *root
	vu   modules.VU
}

// Exports gives the script batches(signal, size, keys, keysPerCall).
func (i *instance) Exports() modules.Exports {
	return modules.Exports{Named: map[string]any{"batches": i.batches}}
}

// batches gives every virtual user the run's one maker: the first call
// makes it, later calls must ask for the same.
func (i *instance) batches(signal string, size, keys, keysPerCall int) (*batches, error) {
	i.root.lock.Lock()
	defer i.root.lock.Unlock()
	if i.root.maker == nil {
		parsed, err := batch.ParseSignal(signal)
		if err != nil {
			return nil, err
		}
		maker, err := batch.NewMaker(parsed, size, keys, keysPerCall)
		if err != nil {
			return nil, err
		}
		i.root.maker, i.root.accepted = maker, batch.NewRecordSet()
	}
	return &batches{root: i.root, vu: i.vu}, nil
}

// batches is one virtual user's handle on the run's maker.
type batches struct {
	root *root
	vu   modules.VU
}

// Next builds the next batch: its body, for http.post, and the number of
// its first record.
func (b *batches) Next() map[string]any {
	body, first := b.root.maker.Make(time.Now())
	return map[string]any{"body": b.vu.Runtime().NewArrayBuffer(body), "first": first}
}

// Accept marks the batch starting at first as accepted by the load
// balancer (it answered 200).
func (b *batches) Accept(first int64) {
	b.root.accepted.SeeBatch(first, b.root.maker.Size())
}

// Save writes the accepted records to file, for the runner to compare with
// what the receivers got.
func (b *batches) Save(file string) error {
	if err := b.root.accepted.Save(file); err != nil {
		return fmt.Errorf("save accepted records: %w", err)
	}
	return nil
}
