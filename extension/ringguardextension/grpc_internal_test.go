package ringguardextension

import (
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The guard's answer to a fence call goes through the Collector's gRPC
// encoding, which writes and reads it as an export reply with nothing in
// it: zero bytes.
var _ = Describe("The guard's empty reply", func() {
	It("is written and read by the Collector's gRPC encoding as zero bytes", func() {
		sut := forEncoding()
		Expect(sut.Write(emptyReply{})).To(BeZero())
		Expect(sut.Read(emptyReply{})).To(Succeed())
	})
})

type encodingSUT struct {
	codec encoding.CodecV2
}

func forEncoding() encodingSUT {
	return encodingSUT{codec: encoding.GetCodecV2("proto")}
}

// Write gives the number of bytes the encoding writes for reply.
func (s encodingSUT) Write(reply any) int {
	written, err := s.codec.Marshal(reply)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return written.Len()
}

// Read reads zero bytes into reply.
func (s encodingSUT) Read(reply any) error {
	return s.codec.Unmarshal(mem.BufferSlice{}, reply)
}
