package tracecheck_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestTracecheck(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Chain trace check Suite")
}
