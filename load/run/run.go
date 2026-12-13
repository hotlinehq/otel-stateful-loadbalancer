package run

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"
	"github.com/hotlinehq/otel-stateful-loadbalancer/load/fakes"
	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
)

// How long the runner waits for things that should happen soon.
const (
	startLimit     = 60 * time.Second
	telemetryLimit = 10 * time.Second
	deliveryLimit  = 3 * time.Minute
	stopLimit      = 15 * time.Second
)

var (
	// ErrNotReady says the Collector did not open every receiver in time.
	ErrNotReady = errors.New("the Collector did not start and open every receiver in time")
	// ErrNotDelivered says records the load balancer accepted had still not
	// arrived when the runner stopped waiting.
	ErrNotDelivered = errors.New("accepted records had still not arrived")
)

// The labels of a build: the checkout being measured, and the other build
// it is compared with in a side-by-side run.
const (
	Checkout = "checkout"
	Base     = "base"
)

// Build is one Collector to measure: Checkout, or Base in a side-by-side
// run.
type Build struct {
	Label     string
	Collector string // the built otelcol-load
	Commit    string
}

// Options are one run's settings.
type Options struct {
	// Builds are measured in turn, a repeat of each, Repeats times over.
	Builds []Build
	K6     string // the k6 built with load/k6otlp
	Script string // load/k6/load.js
	Out    string // where run-001, run-002 and so on go
	Lines  []Line
	// Env is the runner's environment, for the Grafana settings.
	Env map[string]string
	Log io.Writer
}

// say writes a line of progress to the log.
func (o Options) say(format string, values ...any) {
	log.New(o.Log, "", 0).Printf(format, values...)
}

// Run measures every line and writes the results. It gives the run's
// folder, and the promises any repeat broke.
func Run(ctx context.Context, o Options) (string, []string, error) {
	folder, err := NextRunFolder(o.Out)
	if err != nil {
		return "", nil, err
	}
	if err := writeInfo(folder, o); err != nil {
		return folder, nil, err
	}
	var results []Result
	var problems []string
	for _, line := range o.Lines {
		builds := o.Builds
		if line.Direct {
			// Straight to a receiver, no Collector: one build is enough.
			builds = o.Builds[len(o.Builds)-1:]
		}
		for repeat := 1; repeat <= line.repeats(); repeat++ {
			for _, build := range builds {
				o.say("%s, %s, repeat %d of %d\n", line.Name, build.Label, repeat, line.repeats())
				result, err := measure(ctx, o, line, build, repeat, filepath.Join(folder, line.Name, fmt.Sprintf("%s-%d", build.Label, repeat)), 0)
				if err != nil {
					return folder, problems, fmt.Errorf("%s, %s, repeat %d: %w", line.Name, build.Label, repeat, err)
				}
				results = append(results, result)
				problems = append(problems, result.Problems()...)
			}
		}
		if line.Direct {
			continue // no Collector, nothing to profile
		}
		// One more run of each build takes profiles (Peter, 2026-12-13, Q1).
		// Taking a profile slows the Collector, so its numbers stay out of
		// every table; a promise it breaks still counts.
		for _, build := range builds {
			o.say("%s, %s, profile run\n", line.Name, build.Label)
			result, err := profileRun(ctx, o, line, build, filepath.Join(folder, line.Name, build.Label+"-profile"))
			if err != nil {
				// The measured repeats are done; a profile run that fails,
				// such as with an older build that has no profile pages,
				// must not cost their tables.
				o.say("warning: %s, %s, profile run: %v\n", line.Name, build.Label, err)
				continue
			}
			problems = append(problems, result.Problems()...)
		}
	}
	return folder, problems, writeTables(folder, o, results, problems)
}

func writeInfo(folder string, o Options) error {
	var info strings.Builder
	for _, b := range o.Builds {
		fmt.Fprintf(&info, "%s: commit %s\n", b.Label, b.Commit)
	}
	fmt.Fprintf(&info, "started: %s\n", time.Now().UTC().Format(time.RFC3339))
	fmt.Fprintf(&info, "setup: %d receivers, %d records a call, %d keys, %d repeats\n", ReceiverCount, BatchSize, KeyCount, Repeats)
	return os.WriteFile(filepath.Join(folder, "info.txt"), []byte(info.String()), 0o600)
}

func writeTables(folder string, o Options, results []Result, problems []string) error {
	files := []struct {
		name  string
		write func(io.Writer, []Result) error
	}{{"table.txt", WriteTable}, {"overhead.txt", WriteOverhead}}
	if len(o.Builds) > 1 {
		files = append(files, struct {
			name  string
			write func(io.Writer, []Result) error
		}{"compare.txt", WriteCompare})
	}
	for _, file := range files {
		var text strings.Builder
		if err := file.write(&text, results); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(folder, file.name), []byte(text.String()), 0o600); err != nil {
			return err
		}
		o.say("\n%s\n%s", file.name, text.String())
	}
	if len(problems) > 0 {
		o.say("\nbroken promises:\n  %s\n", strings.Join(problems, "\n  "))
	}
	return nil
}

// profileRun runs line once more against build with the Collector's
// profile pages on, saves its profiles in folder, and sends them to
// Pyroscope when it is set. A failed upload is only a warning: the files
// are in the results anyway.
func profileRun(ctx context.Context, o Options, line Line, build Build, folder string) (Result, error) {
	port, err := freePort()
	if err != nil {
		return Result{}, err
	}
	began := time.Now()
	result, err := measure(ctx, o, line, build, 0, folder, port)
	if err != nil {
		return Result{}, err
	}
	if pyroscope := PyroscopeFromEnv(o.Env); pyroscope != nil {
		for _, name := range []string{"cpu.pprof", "allocs.pprof"} {
			if err := pyroscope.Upload(filepath.Join(folder, name), PyroscopeName(line, build.Commit), began, time.Now()); err != nil {
				o.say("warning: sending %s to Pyroscope failed: %v\n", name, err)
			}
		}
	}
	return result, nil
}

// measure runs one repeat of line against build, and saves it in folder.
// profilePort, when not 0, is where the Collector serves its profile
// pages: the run then saves its profiles in folder, and is the profile run.
func measure(ctx context.Context, o Options, line Line, build Build, repeat int, folder string, profilePort int) (Result, error) {
	if err := os.MkdirAll(folder, 0o750); err != nil {
		return Result{}, err
	}
	work, err := os.MkdirTemp("", "load-work-")
	if err != nil {
		return Result{}, err
	}
	defer func() { _ = os.RemoveAll(work) }()

	count := ReceiverCount
	if line.Fault.Kind == AddReceiver {
		count++
	}
	receivers, err := fakes.StartReceivers(count, receiver.DefaultVersionHeader, receiver.DefaultStartTokenHeader)
	if err != nil {
		return Result{}, err
	}
	defer receivers.Close()

	target := receivers.Addresses()[0]
	var collector *process
	var sink *Sink
	if !line.Direct {
		sink, err = StartSink()
		if err != nil {
			return Result{}, err
		}
		defer sink.Close()
		collector, target, err = startCollector(ctx, o, line, build, receivers, sink, work, folder, profilePort)
		if err != nil {
			return Result{}, err
		}
		defer collector.stop()
	}

	var before Snapshot
	if sink != nil {
		if before, err = sink.WaitNewerThan(sink.Pushes(), telemetryLimit); err != nil {
			return Result{}, err
		}
	}
	start := time.Now()
	sampler := startSampling(sink, filepath.Join(work, "queue"), start)
	faults := startFault(line, receivers, work, start)
	finishProfiles := func() error { return nil }
	if profilePort > 0 {
		// Cancelled on any early return, so a failed k6 never waits out
		// the processor profile.
		profileCtx, cancelProfiles := context.WithCancel(ctx)
		defer cancelProfiles()
		finishProfiles = startProfiles(profileCtx, line.Duration, fmt.Sprintf("127.0.0.1:%d", profilePort), folder)
	}
	acceptedFile := filepath.Join(work, "accepted")
	k6Err := runK6(ctx, o, line, build, target, acceptedFile, folder)
	faultErr := <-faults
	if k6Err != nil {
		sampler.stop()
		return Result{}, k6Err
	}
	if faultErr != nil {
		sampler.stop()
		return Result{}, faultErr
	}
	if err := finishProfiles(); err != nil {
		sampler.stop()
		return Result{}, err
	}
	accepted, err := batch.ReadRecordSet(acceptedFile)
	if err != nil {
		sampler.stop()
		return Result{}, err
	}
	deliveryErr := waitDelivered(ctx, accepted, receivers)
	var after Snapshot
	if sink != nil {
		// Two pushes later, so the counters include the delivery.
		after, err = sink.WaitNewerThan(sink.Pushes()+1, telemetryLimit)
	}
	samples := sampler.stop()
	if err != nil {
		return Result{}, err
	}

	summary, err := readSummaryFile(filepath.Join(folder, "k6-summary.json"))
	if err != nil {
		return Result{}, err
	}
	result := Result{Line: line.Name, Build: build.Label, Repeat: repeat, ProfileRun: profilePort > 0, Records: accepted.Count(), Summary: summary}
	if sink != nil {
		result.SetCost(before, after)
	}
	down := ""
	if line.Fault.Kind == Refuse || line.Fault.Kind == Stop {
		down = strings.TrimPrefix(receivers.Addresses()[line.Fault.Receiver], "http://")
	}
	result.OldestAge = OldestAgeOf(samples, down, line.Fault.To)
	result.PeakResidentMB, result.PeakQueueMB = PeaksOf(samples)
	result.Delivery = receivers.Report()
	result.Lost = Lost(accepted, receivers.Delivered())
	if errors.Is(deliveryErr, ErrNotDelivered) {
		o.say("  %d accepted records had not arrived after %s\n", result.Lost, deliveryLimit)
	}
	return result, result.Save(folder)
}

func readSummaryFile(file string) (Summary, error) {
	raw, err := os.ReadFile(filepath.Clean(file))
	if err != nil {
		return Summary{}, err
	}
	return ReadSummary(raw)
}

// startCollector writes the Collector's config, starts it, and waits until
// its proposer has opened every receiver of the first ring. It gives the
// address k6 sends to. profilePort, when not 0, is where the Collector
// serves Go's profile pages.
func startCollector(ctx context.Context, o Options, line Line, build Build, receivers *fakes.Receivers, sink *Sink, work, folder string, profilePort int) (*process, string, error) {
	port, err := freePort()
	if err != nil {
		return nil, "", err
	}
	setup := Setup{
		Receivers:    receivers.Addresses()[:ReceiverCount],
		Work:         work,
		IngestPort:   port,
		TelemetryURL: sink.URL(),
		ProfilePort:  profilePort,
		Commit:       build.Commit,
		Grafana:      Grafana{Endpoint: o.Env["GRAFANA_OTLP_ENDPOINT"], Username: o.Env["GRAFANA_OTLP_USERNAME"], Password: o.Env["GRAFANA_OTLP_PASSWORD"]},
	}
	if err := os.MkdirAll(filepath.Join(work, "queue"), 0o750); err != nil {
		return nil, "", err
	}
	if line.Fault.Kind == AddReceiver {
		if err := writeReceiversFile(setup.ReceiversFile(), setup.Receivers); err != nil {
			return nil, "", err
		}
	}
	// The config stays in the work folder, not the results: it may hold
	// the Grafana token.
	config := filepath.Join(work, "config.yaml")
	if err := os.WriteFile(config, CollectorConfig(line, setup), 0o600); err != nil {
		return nil, "", err
	}
	collector, err := start(ctx, filepath.Join(folder, "collector.log"), build.Collector, "--config", config)
	if err != nil {
		return nil, "", err
	}
	if err := collector.background(); err != nil {
		return nil, "", err
	}
	deadline := time.Now().Add(startLimit)
	for receivers.Opened() < ReceiverCount || sink.Pushes() == 0 || !listening(port) {
		if time.Now().After(deadline) || collector.exited() {
			collector.stop()
			return nil, "", fmt.Errorf("%w; see %s", ErrNotReady, filepath.Join(folder, "collector.log"))
		}
		time.Sleep(100 * time.Millisecond)
	}
	return collector, fmt.Sprintf("http://127.0.0.1:%d", port), nil
}

// writeReceiversFile lists the receivers as the exporter's file receivers
// read them, written whole at once, so it is never read half written.
func writeReceiversFile(file string, addresses []string) error {
	var text strings.Builder
	text.WriteString("receivers:\n")
	for _, address := range addresses {
		text.WriteString("  - " + address + "\n")
	}
	text.WriteString("...\n")
	partial := file + ".new"
	if err := os.WriteFile(partial, []byte(text.String()), 0o600); err != nil {
		return err
	}
	return os.Rename(partial, file)
}

func runK6(ctx context.Context, o Options, line Line, build Build, target, acceptedFile, folder string) error {
	args := append([]string{"run", "--quiet", "--summary-export", filepath.Join(folder, "k6-summary.json")}, K6Outputs(o.Env)...)
	args = append(args, o.Script)
	k6, err := start(ctx, filepath.Join(folder, "k6.log"), o.K6, args...)
	if err != nil {
		return err
	}
	return k6.waitWith(append(os.Environ(), K6Env(line, target, acceptedFile, build.Commit)...))
}

// waitDelivered waits until every record the load balancer accepted has
// arrived at a receiver.
func waitDelivered(ctx context.Context, accepted *batch.RecordSet, receivers deliveries) error {
	deadline := time.Now().Add(deliveryLimit)
	for Lost(accepted, receivers.Delivered()) > 0 {
		if time.Now().After(deadline) {
			return ErrNotDelivered
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	return nil
}

// deliveries is what waitDelivered reads from the fake receivers.
type deliveries interface {
	Delivered() *batch.RecordSet
}

// faultTarget is what startFault changes on the fake receivers.
type faultTarget interface {
	Addresses() []string
	Refuse(i int, on bool)
	Stop(i int)
	Restart(i int) error
}

// startFault makes a line's fault happen on time, from k6's start. The
// channel gives one answer once the fault is over: nil, or what went wrong.
func startFault(line Line, receivers faultTarget, work string, start time.Time) <-chan error {
	done := make(chan error, 1)
	if line.Fault.Kind == NoFault {
		done <- nil
		return done
	}
	// uncaught: a test tool; a panic here should stop the run loudly.
	go func() {
		i := line.Fault.Receiver
		time.Sleep(time.Until(start.Add(line.Fault.From)))
		switch line.Fault.Kind {
		case Refuse:
			receivers.Refuse(i, true)
		case Stop:
			receivers.Stop(i)
		case AddReceiver:
			done <- writeReceiversFile(filepath.Join(work, "receivers.yaml"), receivers.Addresses())
			return
		}
		time.Sleep(time.Until(start.Add(line.Fault.To)))
		switch line.Fault.Kind {
		case Refuse:
			receivers.Refuse(i, false)
			done <- nil
		default:
			done <- receivers.Restart(i)
		}
	}()
	return done
}

// sampler reads the Collector's latest numbers and the queue's size on
// disk once a second.
type sampler struct {
	stopped chan struct{}
	lock    sync.Mutex
	samples []Sample
	done    sync.WaitGroup
}

func startSampling(sink *Sink, queue string, start time.Time) *sampler {
	s := &sampler{stopped: make(chan struct{})}
	if sink == nil {
		return s
	}
	s.done.Add(1)
	// uncaught: a test tool; a panic here should stop the run loudly.
	go func() {
		defer s.done.Done()
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-s.stopped:
				return
			case <-tick.C:
				latest := sink.Latest()
				s.lock.Lock()
				s.samples = append(s.samples, Sample{At: time.Since(start), Snapshot: latest, QueueBytes: folderSize(queue)})
				s.lock.Unlock()
			}
		}
	}()
	return s
}

func (s *sampler) stop() []Sample {
	close(s.stopped)
	s.done.Wait()
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.samples
}

// folderSize is the bytes of every file under folder: the queue's storage
// file. A storage file does not shrink when its queue empties, so this is
// the most the queue ever took.
func folderSize(folder string) float64 {
	var size int64
	_ = filepath.WalkDir(folder, func(_ string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() {
			if info, err := entry.Info(); err == nil {
				size += info.Size()
			}
		}
		return nil
	})
	return float64(size)
}

func freePort() (int, error) {
	var config net.ListenConfig
	listener, err := config.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = listener.Close() }()
	return listener.Addr().(*net.TCPAddr).Port, nil
}

func listening(port int) bool {
	dialer := net.Dialer{Timeout: time.Second}
	conn, err := dialer.DialContext(context.Background(), "tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// process is a program the runner started, its output in a log file.
type process struct {
	cmd    *exec.Cmd
	log    *os.File
	exit   chan struct{}
	result error
}

func start(ctx context.Context, logFile, program string, args ...string) (*process, error) {
	log, err := os.Create(filepath.Clean(logFile))
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, program, args...)
	cmd.Stdout, cmd.Stderr = log, log
	return &process{cmd: cmd, log: log, exit: make(chan struct{})}, nil
}

// waitWith starts the program with env and waits for it to end.
func (p *process) waitWith(env []string) error {
	p.cmd.Env = env
	defer func() { _ = p.log.Close() }()
	if err := p.cmd.Run(); err != nil {
		return fmt.Errorf("%s: %w; see %s", filepath.Base(p.cmd.Path), err, p.log.Name())
	}
	return nil
}

// background starts the program and returns at once.
func (p *process) background() error {
	if err := p.cmd.Start(); err != nil {
		_ = p.log.Close()
		return err
	}
	// uncaught: it only waits for the program to end.
	go func() {
		p.result = p.cmd.Wait()
		_ = p.log.Close()
		close(p.exit)
	}()
	return nil
}

func (p *process) exited() bool {
	select {
	case <-p.exit:
		return true
	default:
		return false
	}
}

// stop asks the program to end, and kills it if it has not in time.
func (p *process) stop() {
	if p.exited() {
		return
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.exit:
	case <-time.After(stopLimit):
		_ = p.cmd.Process.Kill()
		<-p.exit
	}
}
