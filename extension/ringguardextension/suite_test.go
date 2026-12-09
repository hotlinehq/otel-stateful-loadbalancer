package ringguardextension_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestRingGuardExtension(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Ring Guard Extension Suite")
}
