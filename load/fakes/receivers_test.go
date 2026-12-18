package fakes_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"
	"github.com/hotlinehq/otel-stateful-loadbalancer/load/fakes"
	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Fake receivers behind the real ring guard", func() {
	var sut receiversSUT
	BeforeEach(func() {
		sut = forReceivers(2)
		DeferCleanup(sut.Close)
	})

	It("refuse data from the load balancer until a fence call with the start token opens them", func() {
		Expect(sut.SendLogs(0, 1, 0)).To(Equal(http.StatusServiceUnavailable))
		Expect(sut.Opened()).To(Equal(0))
		sut.Open(0, 1)
		Expect(sut.Opened()).To(Equal(1))
		Expect(sut.SendLogs(0, 1, 0)).To(Equal(http.StatusOK))
	})

	It("count every record they accept, and each record's receiver", func() {
		sut.OpenAll(1)
		sut.SendLogs(0, 1, 0)
		sut.SendLogs(1, 1, 1)
		report := sut.Report()
		Expect(report.Delivered).To(Equal(int64(8)))
		Expect(report.PerReceiver).To(Equal([]int64{4, 4}))
		Expect(report.Twice).To(BeZero())
	})

	It("read a batch the load balancer sent compressed", func() {
		sut.OpenAll(1)
		Expect(sut.SendCompressedLogs(0, 1)).To(Equal(http.StatusOK))
		Expect(sut.Report().Delivered).To(Equal(int64(4)))
	})

	It("take calls straight from k6, with no ring version, for the direct baseline", func() {
		Expect(sut.SendDirect(0)).To(Equal(http.StatusOK))
		Expect(sut.Report().Delivered).To(Equal(int64(4)))
	})

	It("report a record delivered twice", func() {
		sut.OpenAll(1)
		sut.SendLogs(0, 1, 0)
		sut.SendLogs(0, 1, 0)
		Expect(sut.Report().Twice).To(Equal(int64(4)))
	})

	It("report a key accepted by an older owner after a newer owner got it", func() {
		sut.OpenAll(1)
		sut.SendLogs(1, 2, 0)
		sut.SendLogs(0, 1, 0)
		Expect(sut.Report().OlderOwner).To(Equal(int64(4)))
	})

	It("find no older owner when a key moves forward to a newer ring", func() {
		sut.OpenAll(1)
		sut.SendLogs(0, 1, 0)
		sut.SendLogs(1, 2, 0)
		Expect(sut.Report().OlderOwner).To(BeZero())
	})

	It("answer 503 while told to refuse, and accept again after", func() {
		sut.OpenAll(1)
		sut.Refuse(1)
		Expect(sut.SendLogs(1, 1, 0)).To(Equal(http.StatusServiceUnavailable))
		sut.Accept(1)
		Expect(sut.SendLogs(1, 1, 0)).To(Equal(http.StatusOK))
	})

	It("refuse connections while stopped, and start closed again on the same address", func() {
		sut.OpenAll(1)
		sut.Stop(1)
		Expect(sut.ConnectionRefused(1)).To(BeTrue())
		sut.Restart(1)
		Expect(sut.SendLogs(1, 1, 0)).To(Equal(http.StatusServiceUnavailable))
		Expect(sut.Opened()).To(Equal(1))
	})

	It("restart once the address is free again, when something still held it", func() {
		sut.OpenAll(1)
		sut.Stop(1)
		release := sut.HoldAddress(1)
		restarted := sut.RestartInBackground(1)
		Consistently(restarted, 300*time.Millisecond).ShouldNot(Receive())
		release()
		Eventually(restarted, 5*time.Second).Should(Receive(BeNil()))
		Expect(sut.SendLogs(1, 1, 0)).To(Equal(http.StatusServiceUnavailable))
	})

	It("refuse a body that is not OTLP, and an unknown path", func() {
		sut.OpenAll(1)
		Expect(sut.SendRaw(0, "/v1/logs", []byte("not protobuf"))).To(Equal(http.StatusBadRequest))
		Expect(sut.SendRaw(0, "/v1/profiles", []byte("x"))).To(Equal(http.StatusNotFound))
		Expect(sut.Report().Delivered).To(BeZero())
	})

	It("count the records that came in calls marked as a replay", func() {
		sut.OpenAll(1)
		sut.SendLogs(0, 1, 0)
		sut.ReplayLogs(0, 1, 0)
		Expect(sut.Report().Replayed).To(Equal(int64(4)))
		Expect(sut.Report().Twice).To(Equal(int64(4)))
	})

	It("forget what they got when restarted, and count what a key's owner lacks until a replay rebuilds it", func() {
		sut.OpenAll(1)
		sut.SendLogs(0, 1, 0)
		Expect(sut.OwnersLack()).To(BeZero())
		sut.Stop(0)
		sut.Restart(0)
		sut.Open(0, 1)
		Expect(sut.OwnersLack()).To(Equal(int64(4)))
		sut.ReplayLogs(0, 1, 0)
		Expect(sut.OwnersLack()).To(BeZero())
	})

	It("count what the new owner of a key lacks, until a replay brings it the key's older records", func() {
		sut.OpenAll(1)
		sut.SendLogs(0, 1, 0)
		sut.SendLogs(1, 2, 1)
		Expect(sut.OwnersLack()).To(Equal(int64(4)))
		sut.ReplayLogs(1, 2, 0)
		Expect(sut.OwnersLack()).To(BeZero())
	})

	It("forget what they counted when reset, between repeats", func() {
		sut.OpenAll(1)
		sut.SendLogs(0, 1, 0)
		sut.ReplayLogs(0, 1, 0)
		sut.Reset()
		Expect(sut.Report().Delivered).To(BeZero())
		Expect(sut.Report().Replayed).To(BeZero())
		Expect(sut.OwnersLack()).To(BeZero())
		Expect(sut.Report().PerReceiver).To(Equal([]int64{0, 0}))
	})
})

type receiversSUT struct {
	receivers *fakes.Receivers
	client    *http.Client
}

func forReceivers(n int) receiversSUT {
	receivers, err := fakes.StartReceivers(n, receiver.DefaultVersionHeader, receiver.DefaultStartTokenHeader)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return receiversSUT{receivers: receivers, client: &http.Client{Timeout: 5 * time.Second}}
}

func (s receiversSUT) Close() { s.receivers.Close() }

// Open is the proposer's opening call: a fence call learns the start
// token, a second one with it opens the receiver.
func (s receiversSUT) Open(i, version int) {
	answer := s.post(i, "/v1/traces", nil, map[string]string{receiver.DefaultVersionHeader: strconv.Itoa(version)})
	token := answer.header.Get(receiver.DefaultStartTokenHeader)
	Expect(token).WithOffset(1).NotTo(BeEmpty())
	answer = s.post(i, "/v1/traces", nil, map[string]string{receiver.DefaultVersionHeader: strconv.Itoa(version), receiver.DefaultStartTokenHeader: token})
	Expect(answer.status).WithOffset(1).To(Equal(http.StatusOK))
}

func (s receiversSUT) OpenAll(version int) {
	for i := range len(s.receivers.Addresses()) {
		s.Open(i, version)
	}
}

func (s receiversSUT) Opened() int { return s.receivers.Opened() }

// SendLogs sends receiver i a batch of 4 records numbered from first*4,
// with ring version v.
func (s receiversSUT) SendLogs(i, version int, first int64) int {
	return s.post(i, "/v1/logs", logBatch(first), map[string]string{receiver.DefaultVersionHeader: strconv.Itoa(version)}).status
}

// ReplayLogs sends what SendLogs sends, marked as a replay.
func (s receiversSUT) ReplayLogs(i, version int, first int64) int {
	return s.post(i, "/v1/logs", logBatch(first), map[string]string{
		receiver.DefaultVersionHeader: strconv.Itoa(version), "x-ring-call": "replay",
	}).status
}

func (s receiversSUT) OwnersLack() int64 { return s.receivers.OwnersLack() }

func (s receiversSUT) SendCompressedLogs(i, version int) int {
	var packed bytes.Buffer
	zip := gzip.NewWriter(&packed)
	_, err := zip.Write(logBatch(0))
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	Expect(zip.Close()).WithOffset(1).To(Succeed())
	return s.post(i, "/v1/logs", packed.Bytes(), map[string]string{receiver.DefaultVersionHeader: strconv.Itoa(version), "Content-Encoding": "gzip"}).status
}

func (s receiversSUT) SendDirect(i int) int {
	return s.post(i, "/v1/logs", logBatch(0), nil).status
}

func (s receiversSUT) SendRaw(i int, path string, body []byte) int {
	return s.post(i, path, body, map[string]string{receiver.DefaultVersionHeader: "1"}).status
}

func (s receiversSUT) Refuse(i int) { s.receivers.Refuse(i, true) }
func (s receiversSUT) Accept(i int) { s.receivers.Refuse(i, false) }

func (s receiversSUT) Stop(i int) {
	s.receivers.Stop(i)
}

func (s receiversSUT) Restart(i int) {
	Expect(s.receivers.Restart(i)).WithOffset(1).To(Succeed())
}

// HoldAddress takes receiver i's address with another listener, as a slow
// old process would, and gives back the call that lets it go.
func (s receiversSUT) HoldAddress(i int) func() {
	var config net.ListenConfig
	address := strings.TrimPrefix(s.receivers.Addresses()[i], "http://")
	holder, err := config.Listen(context.Background(), "tcp", address)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return func() { Expect(holder.Close()).To(Succeed()) }
}

// RestartInBackground restarts receiver i without waiting; the channel
// gives what Restart answered.
func (s receiversSUT) RestartInBackground(i int) <-chan error {
	done := make(chan error, 1)
	go func() {
		defer GinkgoRecover()
		done <- s.receivers.Restart(i)
	}()
	return done
}

func (s receiversSUT) ConnectionRefused(i int) bool {
	request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, s.receivers.Addresses()[i]+"/v1/logs", nil)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	response, err := s.client.Do(request)
	if err == nil {
		Expect(response.Body.Close()).To(Succeed())
	}
	return err != nil
}

func (s receiversSUT) Report() fakes.Report { return s.receivers.Report() }
func (s receiversSUT) Reset()               { s.receivers.Reset() }

// answer is what a receiver answered: its status and headers.
type answer struct {
	status int
	header http.Header
}

func (s receiversSUT) post(i int, path string, body []byte, headers map[string]string) answer {
	request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, s.receivers.Addresses()[i]+path, bytes.NewReader(body))
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	request.Header.Set("Content-Type", "application/x-protobuf")
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	response, err := s.client.Do(request)
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	defer func() { Expect(response.Body.Close()).WithOffset(2).To(Succeed()) }()
	return answer{status: response.StatusCode, header: response.Header}
}

// logBatch is 4 log records numbered from first*4, with keys 0 to 3.
func logBatch(first int64) []byte {
	maker, err := batch.NewMaker(batch.Logs, 4, 4, 4)
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	for range first {
		maker.Make(time.Now())
	}
	body, _ := maker.Make(time.Now())
	return body
}
