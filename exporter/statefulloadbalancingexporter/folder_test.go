package statefulloadbalancingexporter_test

import (
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/folder"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The exporter with its ring in a folder of a file system
// (docs/decisions/store.md, decision 30): a local disk here, NFS 4.1 when
// senders run on many machines.
var _ = Describe("The exporter with its ring in a folder", func() {
	Context("over http, with two static receivers", func() {
		var sut *exporterSUT
		BeforeEach(func() { sut = forExporterInFolder() })

		It("writes the first ring to the folder, and sends each key to its one owner", func() {
			sut.Send(letters()...)
			Eventually(sut.Delivered).Should(ConsistOf(letters()))
			Expect(sut.WrongOwners()).To(BeEmpty())
			Expect(sut.Versions()).To(ConsistOf(ring.Version(1)))
			Expect(sut.RingInUse()).To(Equal(ring.Version(1)))
		})

		It("changes the ring when the list of receivers changes, and the old receivers refuse the old version", func() {
			sut.RestartWith(1, 2)
			sut.Send(letters()...)
			Eventually(sut.Delivered).Should(ConsistOf(letters()))
			Expect(sut.WrongOwners()).To(BeEmpty())
			Expect(sut.Versions()).To(ConsistOf(ring.Version(2)))
			Expect(sut.Admits(0, 1)).To(BeFalse())
		})

		It("finds its ring in the folder after a restart", func() {
			sut.RestartWith(0, 1)
			sut.Send(letters()...)
			Eventually(sut.Delivered).Should(ConsistOf(letters()))
			Expect(sut.Versions()).To(ConsistOf(ring.Version(1)))
		})
	})

	Context("starting", func() {
		It("fails when the folder is gone by then, rather than run without a ring", func() {
			path := filepath.Join(GinkgoT().TempDir(), "rings")
			Expect(os.Mkdir(path, 0o700)).To(Succeed())
			tune := inFolder(path)
			Expect(os.Remove(path)).To(Succeed())
			Expect(startWith(tune)).To(MatchError(ContainSubstring("store.folder")))
		})
	})
})

// forExporterInFolder runs a traces exporter over http with receivers 0
// and 1, its ring in a folder of its own.
func forExporterInFolder() *exporterSUT {
	path := GinkgoT().TempDir()
	sut := newExporterSUT(newMemoryStorage(), 0, "http", []string{"traces"}, inFolder(path), []string{"route"})
	sut.inFolder = path
	sut.run()
	return sut
}

// inFolder keeps the ring in the folder at path.
func inFolder(path string) func(*statefulloadbalancingexporter.Config) {
	return func(c *statefulloadbalancingexporter.Config) {
		c.Store.InMemory = nil
		c.Store.Folder = &statefulloadbalancingexporter.FolderStoreConfig{Path: path}
	}
}

// folderRing is the current version of the ring in the folder at path,
// read by a folder store of the test's own.
func folderRing(path string) ring.Version {
	kept, err := folder.New(path, folder.LeaseTimes{Duration: 15 * time.Second, RetryPeriod: 2 * time.Second}, time.Second)
	Expect(err).NotTo(HaveOccurred())
	state, err := kept.Read(context.Background())
	Expect(err).NotTo(HaveOccurred())
	return state.Current
}
