package sigv4_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestSigv4(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Signature Version 4 Suite")
}
