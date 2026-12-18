package e2e_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/cucumber/godog"
	"github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"
)

func senderSteps(sc *godog.ScenarioContext, sut func() *sendersSUT) {
	sc.Step(`^sender "(\w+)" is started and has opened the (\d+) listed receivers$`, func(name string, n int) error {
		return sut().StartProposer(name, n)
	})
	sc.Step(`^sender "(\w+)" is started$`, func(name string) error { return sut().Start(name) })
	sc.Step(`^sender "(\w+)" is started again$`, func(name string) error { return sut().Start(name) })
	sc.Step(`^sender "(\w+)" is frozen$`, func(name string) error { return sut().Signal(name, syscall.SIGSTOP) })
	sc.Step(`^sender "(\w+)" is resumed$`, func(name string) error { return sut().Signal(name, syscall.SIGCONT) })
	sc.Step(`^sender "(\w+)" is killed$`, func(name string) error { return sut().Kill(name) })
	sc.Step(`^senders keep delivered records for (\d+) minutes$`, func(minutes int) { sut().KeepFor(minutes) })
}

// sendersSUT is the senders: each a real process of the Collector the load
// test builds (the OTLP receiver, a disk queue, and this repository's
// exporter), with its own port and folder, kept across restarts so its
// queue survives a kill.
type sendersSUT struct {
	collector string
	work      string
	ring      *ringSUT
	receivers *receiversSUT
	running   map[string]*sender
	// retention is how long senders started from now on keep delivered
	// records; 0 keeps none.
	retention time.Duration
}

type sender struct {
	port    int
	folder  string
	process *exec.Cmd
	exited  chan struct{}
}

func forSenders(collector, work string, ring *ringSUT, receivers *receiversSUT) *sendersSUT {
	return &sendersSUT{collector: collector, work: work, ring: ring, receivers: receivers, running: map[string]*sender{}}
}

// StartProposer starts the first sender, which takes the proposer role as
// it is alone, and waits until it opened the n listed receivers.
func (s *sendersSUT) StartProposer(name string, n int) error {
	if err := s.Start(name); err != nil {
		return err
	}
	return s.receivers.WaitOpened(n)
}

// Start starts the sender name, or starts it again on its port and folder,
// and waits until it takes calls.
func (s *sendersSUT) Start(name string) error {
	one, known := s.running[name]
	if !known {
		port, err := freePort()
		if err != nil {
			return err
		}
		one = &sender{port: port, folder: filepath.Join(s.work, "sender-"+name)}
		if err := os.MkdirAll(filepath.Join(one.folder, "queue"), 0o700); err != nil {
			return err
		}
		config, err := json.MarshalIndent(s.config(one), "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(one.folder, "config.yaml"), config, 0o600); err != nil {
			return err
		}
		s.running[name] = one
	}
	log, err := os.OpenFile(filepath.Join(one.folder, "collector.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	process := exec.Command(s.collector, "--config", filepath.Join(one.folder, "config.yaml"))
	process.Env = append(os.Environ(), s.ring.Env()...)
	process.Stdout, process.Stderr = log, log
	if err := process.Start(); err != nil {
		_ = log.Close()
		return err
	}
	one.process, one.exited = process, make(chan struct{})
	// uncaught: it only waits for the process to end.
	go func() {
		_ = process.Wait()
		_ = log.Close()
		close(one.exited)
	}()
	return waitFor(30*time.Second, "sender "+name+" to take calls", func() bool { return s.takesCalls(one) })
}

// config is a sender's Collector config: OTLP over HTTP in, the exporter
// out, with the shared store, the receivers file, and a disk queue of
// 1 MiB a shard, so a queue fills in seconds.
func (s *sendersSUT) config(one *sender) map[string]any {
	logs := map[string]any{"receivers": []string{"otlp"}, "exporters": []string{"stateful_loadbalancing"}}
	return map[string]any{
		"extensions": map[string]any{"file_storage": map[string]any{"directory": filepath.Join(one.folder, "queue")}},
		"receivers": map[string]any{"otlp": map[string]any{"protocols": map[string]any{
			"http": map[string]any{"endpoint": "127.0.0.1:" + strconv.Itoa(one.port)},
		}}},
		"exporters": map[string]any{"stateful_loadbalancing": map[string]any{
			"http":        map[string]any{},
			"receivers":   map[string]any{"file": map[string]any{"path": s.receivers.File(), "interval": "1s"}},
			"store":       s.ring.Config(),
			"routing_key": map[string]any{"default": []string{batch.KeyAttribute}},
			"queue":       s.queue(),
		}},
		"service": map[string]any{
			"extensions": []string{"file_storage"},
			// No metrics of its own: two Collectors would both take port 8888.
			"telemetry": map[string]any{"metrics": map[string]any{"level": "none"}},
			"pipelines": map[string]any{"logs": logs},
		},
	}
}

// KeepFor makes senders started from now on keep each delivered record
// for minutes, and replay them (exporter decision 36).
func (s *sendersSUT) KeepFor(minutes int) { s.retention = time.Duration(minutes) * time.Minute }

// queue is the senders' queue settings: 1 MiB a shard, so a queue fills in
// seconds while no receiver answers; with a retention, 64 MiB a shard, so
// kept records are not dropped for room while a scenario runs.
func (s *sendersSUT) queue() map[string]any {
	if s.retention == 0 {
		return map[string]any{"storage": "file_storage", "shard_size_mib": 1}
	}
	return map[string]any{"storage": "file_storage", "shard_size_mib": 64, "retention": s.retention.String()}
}

// takesCalls says whether the sender's OTLP receiver answers.
func (s *sendersSUT) takesCalls(one *sender) bool {
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, s.URL(one), http.NoBody)
	if err != nil {
		return false
	}
	answer, err := http.DefaultClient.Do(request)
	if err != nil {
		return false
	}
	_ = answer.Body.Close()
	return true
}

// URL is where a sender takes logs.
func (s *sendersSUT) URL(one *sender) string {
	return "http://127.0.0.1:" + strconv.Itoa(one.port) + batch.Logs.Path()
}

// LogsURL is where the sender name takes logs.
func (s *sendersSUT) LogsURL(name string) string { return s.URL(s.running[name]) }

// Names are the senders started so far.
func (s *sendersSUT) Names() []string {
	var names []string
	for name := range s.running {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Signal sends signal to the sender name: SIGSTOP freezes it as a process
// the machine stopped scheduling, SIGCONT lets it go on.
func (s *sendersSUT) Signal(name string, signal syscall.Signal) error {
	one, ok := s.running[name]
	if !ok {
		return fmt.Errorf("%w: %q", errNoSender, name)
	}
	return one.process.Process.Signal(signal)
}

// Kill kills the sender name at once, with no chance to finish anything,
// and waits until it is gone.
func (s *sendersSUT) Kill(name string) error {
	if err := s.Signal(name, syscall.SIGKILL); err != nil {
		return err
	}
	select {
	case <-s.running[name].exited:
		return nil
	case <-time.After(10 * time.Second):
		return fmt.Errorf("%w: %s", errStillRunning, name)
	}
}

// Logs are every sender's Collector log, for a failed scenario.
func (s *sendersSUT) Logs() string {
	var text strings.Builder
	for _, name := range s.Names() {
		log, _ := os.ReadFile(filepath.Join(s.running[name].folder, "collector.log"))
		fmt.Fprintf(&text, "----- sender %s -----\n%s\n", name, log)
	}
	return text.String()
}

// Close kills every sender still running.
func (s *sendersSUT) Close() {
	for _, one := range s.running {
		_ = one.process.Process.Signal(syscall.SIGKILL)
		<-one.exited
	}
}

// freePort is a port nothing listens on now.
func freePort() (int, error) {
	var config net.ListenConfig
	listener, err := config.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = listener.Close() }()
	return listener.Addr().(*net.TCPAddr).Port, nil
}
