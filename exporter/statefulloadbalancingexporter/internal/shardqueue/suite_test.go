package shardqueue_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestShardQueue(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Shard Queue Suite")
}
