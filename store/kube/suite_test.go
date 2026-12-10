package kube_test

import (
	"testing"

	"k8s.io/klog/v2"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestKube(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Kube Suite")
}

var _ = BeforeSuite(func() {
	// client-go logs each Lease step; keep it with the test's own output.
	klog.SetOutput(GinkgoWriter)
	klog.LogToStderr(false)
})
