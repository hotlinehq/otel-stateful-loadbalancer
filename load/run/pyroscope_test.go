package run_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/run"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Sending a saved profile to Pyroscope", func() {
	var sut pyroscopeSUT
	BeforeEach(func() {
		sut = forPyroscope()
		DeferCleanup(sut.Close)
	})

	It("sends nothing when its address is not set", func() {
		Expect(run.PyroscopeFromEnv(map[string]string{"GRAFANA_PYROSCOPE_USERNAME": "123"})).To(BeNil())
	})

	It("names a profile by the service and the same labels as the Collector's numbers", func() {
		Expect(run.PyroscopeName(pick("steady-logs-100"), "abc123")).To(Equal(
			"stateful-loadbalancer-load{load_line=steady-logs-100,load_signal=logs,load_rate=100,service_version=abc123}"))
	})

	It("leaves out the commit when it is not known, as on a run by hand", func() {
		Expect(run.PyroscopeName(pick("steady-logs-100"), "")).To(Equal(
			"stateful-loadbalancer-load{load_line=steady-logs-100,load_signal=logs,load_rate=100}"))
	})

	It("posts the file to /ingest with its name, its time span and the sign in", func() {
		Expect(sut.Upload("cpu profile bytes")).To(Succeed())
		got := sut.Received()[0]
		Expect(got.path).To(Equal("/ingest"))
		Expect(got.name).To(Equal("stateful-loadbalancer-load{load_line=tiny}"))
		Expect(got.from).To(Equal("1000"))
		Expect(got.until).To(Equal("1060"))
		Expect(got.user).To(Equal("123"))
		Expect(got.password).To(Equal("secret"))
		Expect(got.profile).To(Equal("cpu profile bytes"))
	})

	It("says what Pyroscope answered when it refuses the profile", func() {
		sut.Refusing()
		Expect(sut.Upload("cpu profile bytes")).To(MatchError(ContainSubstring("401")))
	})
})

type pyroscopeSUT struct {
	server  *httptest.Server
	lock    *sync.Mutex
	got     *[]ingested
	refuse  *bool
	profile string
}

type ingested struct {
	path, name, from, until, user, password, profile string
}

func forPyroscope() pyroscopeSUT {
	s := pyroscopeSUT{lock: &sync.Mutex{}, got: &[]ingested{}, refuse: new(bool)}
	s.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.lock.Lock()
		defer s.lock.Unlock()
		if *s.refuse {
			http.Error(w, "no profiles:write", http.StatusUnauthorized)
			return
		}
		file, _, err := r.FormFile("profile")
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		raw, _ := io.ReadAll(file)
		user, password, _ := r.BasicAuth()
		query := r.URL.Query()
		*s.got = append(*s.got, ingested{
			path: r.URL.Path, name: query.Get("name"), from: query.Get("from"), until: query.Get("until"),
			user: user, password: password, profile: string(raw),
		})
	}))
	s.profile = filepath.Join(GinkgoT().TempDir(), "cpu.pprof")
	return s
}

func (s pyroscopeSUT) Close() { s.server.Close() }

func (s pyroscopeSUT) Refusing() {
	s.lock.Lock()
	defer s.lock.Unlock()
	*s.refuse = true
}

func (s pyroscopeSUT) Upload(content string) error {
	Expect(os.WriteFile(s.profile, []byte(content), 0o600)).WithOffset(1).To(Succeed())
	pyroscope := run.PyroscopeFromEnv(map[string]string{
		"GRAFANA_PYROSCOPE_URL": s.server.URL + "/", "GRAFANA_PYROSCOPE_USERNAME": "123", "GRAFANA_PYROSCOPE_PASSWORD": "secret",
	})
	Expect(pyroscope).WithOffset(1).NotTo(BeNil())
	return pyroscope.Upload(s.profile, "stateful-loadbalancer-load{load_line=tiny}", time.Unix(1000, 0), time.Unix(1060, 0))
}

// URL is the fake Pyroscope's address, for a whole run to send to.
func (s pyroscopeSUT) URL() string { return s.server.URL }

// Received is every profile sent so far, in order.
func (s pyroscopeSUT) Received() []ingested {
	s.lock.Lock()
	defer s.lock.Unlock()
	return append([]ingested(nil), *s.got...)
}
