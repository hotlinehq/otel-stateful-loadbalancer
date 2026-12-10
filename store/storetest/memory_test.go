package storetest_test

import (
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/storetest"

	. "github.com/onsi/ginkgo/v2"
)

// The in-memory store is the store for tests of every other part, and for
// one sender alone: it keeps every store's promises. Its two processes are
// one value, as only one process can hold it.
var _ = Describe("The in-memory store", func() {
	storetest.ItKeepsTheStorePromises(func() storetest.Subject {
		memory := store.NewMemory(store.State{Current: 8, Receivers: []string{"r-0", "r-1", "r-2"}})
		return storetest.Subject{
			Store: memory, SecondProcess: memory,
			DeleteReceiver: memory.Delete, CreateReceiver: memory.Create,
		}
	})
})
