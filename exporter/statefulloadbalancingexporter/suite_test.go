package statefulloadbalancingexporter_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestStatefulLoadBalancingExporter(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Stateful Load Balancing Exporter Suite")
}
