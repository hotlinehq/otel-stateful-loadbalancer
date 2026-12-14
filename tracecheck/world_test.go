package tracecheck_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/proposer"
	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
)

// The small world of docs/tla/RingSwitch.tla: senders ta and tb, each with
// one call (a and b) on the one route that moves; receivers c1 and c3; one
// proposer. The wanted receivers go from c1 to c1 and c3 and back, so the
// ring goes through versions 1, 2 and 3, and the route moves from c1 to c3
// and back.
func senderNames() []string   { return []string{"ta", "tb"} }
func receiverNames() []string { return []string{"c1", "c3"} }
func firstRing() []string     { return []string{"c1"} }
func scaledUp() []string      { return []string{"c1", "c3"} }

// callOf names the one call each sender has: a on ta, b on tb.
func callOf(sender string) string {
	if sender == "ta" {
		return "a"
	}
	return "b"
}

// lastVersion is the model's MaxVer: the world stops changing the ring there.
const lastVersion = 3

// maxSteps bounds one run. A run that has not finished by then is a failure:
// after the calm, every change must finish and every call be saved.
const maxSteps = 5000

var (
	errNoAnswer = errors.New("no answer")
	errNoKey    = errors.New("no key moves to c3")
	errNotOpen  = errors.New("the first fence call did not open the receiver")
)

// faults is one run's mix of faults, picked by its seed (swarm testing):
// some runs crash often, some lose many fence calls, some neither. One even
// mix for every run would rarely reach the odd corners.
type faults struct {
	maxCrashes  int
	crashWeight int
	// loseFence is the chance that a fence call is lost on the way.
	loseFence float64
	// goneWhenDown makes the adapter report a down receiver as gone, as the
	// model's commit allows; otherwise none is ever gone.
	goneWhenDown bool
	// calmAfter is the step after which no fault happens any more, so the
	// run can finish.
	calmAfter int
}

func mixFor(rng *rand.Rand) faults {
	return faults{
		maxCrashes:   rng.IntN(3),
		crashWeight:  []int{1, 3, 8}[rng.IntN(3)],
		loseFence:    []float64{0, 0.2, 0.5}[rng.IntN(3)],
		goneWhenDown: rng.IntN(2) == 0,
		calmAfter:    100 + rng.IntN(300),
	}
}

// world runs the real proposer, guards and in-memory store, one step at a
// time, each step picked by a random number from the seed, and logs each
// step as the model names it. The same seed takes the same steps.
type world struct {
	seed      uint64
	rng       *rand.Rand
	mix       faults
	memory    *store.Memory
	proposer  *proposer.Proposer
	receivers *fakeReceivers
	senders   map[string]*fakeSender
	// requests and replies are on the wire; a step takes one off.
	requests []request
	replies  []reply
	// key is a routing key whose owner moves from c1 to c3 and back: the
	// model's route r1.
	key    []byte
	now    time.Time
	round  int
	scaled int
	steps  int
	log    *traceLog
}

type request struct {
	Sender, Call, Receiver string
	Version                ring.Version
}

type reply struct{ Sender, Call string }

type fakeSender struct {
	view   ring.Version
	ring   ring.Ring
	queued bool
}

func newWorld(seed uint64, breakFences bool) (*world, error) {
	rng := rand.New(rand.NewPCG(seed, 0x7472616365))
	first, err := ring.New(firstRing())
	if err != nil {
		return nil, err
	}
	key, err := movingKey()
	if err != nil {
		return nil, err
	}
	w := &world{
		seed:    seed,
		rng:     rng,
		mix:     mixFor(rng),
		memory:  store.NewMemory(store.State{Current: 1, Receivers: firstRing(), Shards: 64}),
		senders: map[string]*fakeSender{},
		key:     key,
		now:     time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC),
		log:     &traceLog{},
	}
	for _, name := range senderNames() {
		w.senders[name] = &fakeSender{view: 1, ring: first, queued: true}
	}
	w.receivers = &fakeReceivers{
		log:          w.log,
		lost:         w.lost,
		goneWhenDown: w.mix.goneWhenDown,
		guards:       map[string]*receiver.Guard{},
		up:           map[string]bool{},
		starts:       map[string]int{},
		tokens:       map[string]int{},
		wanted:       firstRing(),
		breakFences:  breakFences,
	}
	for _, name := range receiverNames() {
		if err := w.receivers.startOpen(name); err != nil {
			return nil, err
		}
	}
	w.proposer = proposer.New(&loggingStore{world: w}, w.receivers, 64)
	w.log.write("start", line{}, w.state())
	return w, nil
}

// movingKey finds a key that c3 owns in the ring of c1 and c3. In the ring
// of c1 alone, c1 owns every key.
func movingKey() ([]byte, error) {
	both, err := ring.New(scaledUp())
	if err != nil {
		return nil, err
	}
	for i := range 1000 {
		key := []byte("key-" + strconv.Itoa(i))
		if both.Owner(key) == "c3" {
			return key, nil
		}
	}
	return nil, errNoKey
}

// run takes steps until every change has finished and every call is saved,
// and says whether it got there.
func (w *world) run() (bool, error) {
	for w.steps = 0; w.steps < maxSteps; w.steps++ {
		if w.finished() {
			return true, nil
		}
		if err := w.step(); err != nil {
			return false, err
		}
	}
	return w.finished(), nil
}

func (w *world) finished() bool {
	state := w.stored()
	if state.Current != lastVersion || state.Next != 0 {
		return false
	}
	for _, s := range w.senders {
		if s.queued {
			return false
		}
	}
	return true
}

func (w *world) calm() bool { return w.steps >= w.mix.calmAfter }

// choice is one step the world can take now, with its weight.
type choice struct {
	weight int
	take   func() error
}

// step picks one of the steps the world can take now and takes it.
func (w *world) step() error {
	choices := w.choices()
	total := 0
	for _, c := range choices {
		total += c.weight
	}
	pick := w.rng.IntN(total)
	for _, c := range choices {
		if pick < c.weight {
			return c.take()
		}
		pick -= c.weight
	}
	return nil
}

// choices lists, always in the same order, the steps the world can take.
func (w *world) choices() []choice {
	choices := []choice{{weight: 3, take: w.proposerRound}}
	state := w.stored()
	for _, name := range senderNames() {
		s := w.senders[name]
		if s.queued && !slices.Contains(w.requests, w.requestOf(name)) {
			choices = append(choices, choice{weight: 1, take: func() error { return w.send(name) }})
		}
		if s.view < state.Current {
			choices = append(choices, choice{weight: 1, take: func() error { return w.switchRing(name, state) }})
		}
	}
	for i, r := range w.requests {
		if w.receivers.isUp(r.Receiver) {
			choices = append(choices, choice{weight: 1, take: func() error { return w.handle(i) }})
		}
	}
	for i := range w.replies {
		choices = append(choices, choice{weight: 1, take: func() error { return w.takeReply(i) }})
	}
	for _, name := range receiverNames() {
		if !w.receivers.isUp(name) {
			choices = append(choices, choice{weight: 1, take: func() error { return w.restart(name) }})
		} else if !w.calm() && w.receivers.crashes < w.mix.maxCrashes {
			choices = append(choices, choice{weight: w.mix.crashWeight, take: func() error { return w.crash(name) }})
		}
	}
	if w.scaled == 0 && state.Current == 1 && state.Next == 0 {
		choices = append(choices, choice{weight: 1, take: func() error { return w.want(scaledUp()) }})
	}
	if w.scaled == 1 && state.Current == 2 && state.Next == 0 {
		choices = append(choices, choice{weight: 1, take: func() error { return w.want(firstRing()) }})
	}
	return choices
}

// proposerRound runs one round of the real proposer, 2 seconds after the
// last one.
func (w *world) proposerRound() error {
	w.round++
	w.now = w.now.Add(proposer.Interval)
	_, err := w.proposer.Round(context.Background(), w.now)
	w.receivers.flush()
	return err
}

// want changes the wanted receivers. The model has no step for it: it only
// lets the proposer propose the next ring.
func (w *world) want(names []string) error {
	w.scaled++
	w.receivers.want(names)
	return nil
}

func (w *world) requestOf(name string) request {
	s := w.senders[name]
	return request{Sender: name, Call: callOf(name), Version: s.view, Receiver: s.ring.Owner(w.key)}
}

// send puts the sender's call on the wire, with its ring version, to the
// owner its ring gives.
func (w *world) send(name string) error {
	r := w.requestOf(name)
	w.requests = append(w.requests, r)
	w.log.write("send", line{Sender: r.Sender, Call: r.Call, Version: r.Version, Receiver: r.Receiver}, w.state())
	return nil
}

// switchRing makes a sender route with the ring in use.
func (w *world) switchRing(name string, state store.State) error {
	in, err := ring.New(state.Receivers)
	if err != nil {
		return err
	}
	s := w.senders[name]
	s.view, s.ring = state.Current, in
	w.log.write("switch", line{Sender: name}, w.state())
	return nil
}

// handle lets the real guard decide on a request: it lets it through,
// and the receiver saves it and replies, or refuses it.
func (w *world) handle(i int) error {
	r := w.requests[i]
	w.requests = slices.Delete(w.requests, i, i+1)
	done, ok := w.receivers.guard(r.Receiver).Admit(r.Version)
	if ok {
		done()
		rep := reply{Sender: r.Sender, Call: r.Call}
		if !slices.Contains(w.replies, rep) {
			w.replies = append(w.replies, rep)
		}
	}
	w.log.write("handle", line{Sender: r.Sender, Call: r.Call, Version: r.Version, Receiver: r.Receiver, Accepted: ok}, w.state())
	return nil
}

// takeReply gives a sender the reply to its call: the call leaves its disk.
func (w *world) takeReply(i int) error {
	rep := w.replies[i]
	w.replies = slices.Delete(w.replies, i, i+1)
	w.senders[rep.Sender].queued = false
	w.log.write("reply", line{Sender: rep.Sender, Call: rep.Call}, w.state())
	return nil
}

func (w *world) crash(name string) error {
	w.receivers.crash(name)
	w.log.write("crash", line{Receiver: name}, w.state())
	return nil
}

// restart starts a receiver again as the real one starts: a new guard,
// closed, floor 0, with a new start token.
func (w *world) restart(name string) error {
	if err := w.receivers.start(name); err != nil {
		return err
	}
	w.log.write("restart", line{Receiver: name}, w.state())
	return nil
}

func (w *world) stored() store.State {
	state, err := w.memory.Read(context.Background())
	if err != nil {
		panic(err) // the in-memory store never fails a read
	}
	return state
}

// state is what the code shows now, in the model's words.
func (w *world) state() shown {
	stored := w.stored()
	s := shown{
		Current: stored.Current,
		Next:    stored.Next,
		Up:      map[string]bool{},
		Floor:   map[string]ring.Version{},
		Closed:  map[string]bool{},
		View:    map[string]ring.Version{},
		Queue:   map[string][]string{},
	}
	for _, name := range receiverNames() {
		g := w.receivers.guard(name)
		s.Up[name] = w.receivers.isUp(name)
		s.Floor[name] = g.Floor()
		s.Closed[name] = g.ClosedToken() != ""
	}
	for _, name := range senderNames() {
		sender := w.senders[name]
		s.View[name] = sender.view
		s.Queue[name] = []string{}
		if sender.queued {
			s.Queue[name] = []string{callOf(name)}
		}
	}
	return s
}

// lost says whether a probe or fence call is lost on the way, before the
// calm; a probe is version 0. The
// chance depends only on the seed, the round and the call, never on the
// order in which the proposer's goroutines make their calls.
func (w *world) lost(name string, v ring.Version, start int) bool {
	if w.calm() {
		return false
	}
	h := fnv.New64a()
	_, _ = fmt.Fprintf(h, "%d/%d/%s/%d/%d", w.seed, w.round, name, v, start)
	return float64(h.Sum64())/float64(^uint64(0)) < w.mix.loseFence
}

// loggingStore is the in-memory store, with each read and write logged as
// the model's step.
type loggingStore struct{ world *world }

// Read logs the read as the model's ReadStore, or as GetToken for each
// closed receiver that named its start token since the last read: the
// proposer reads the store after it got a token, and the model takes both
// in one step.
func (s *loggingStore) Read(ctx context.Context) (store.State, error) {
	w := s.world
	w.receivers.flush()
	state, err := w.memory.Read(ctx)
	if err != nil {
		return state, err
	}
	named := w.receivers.takeNamed()
	if len(named) == 0 {
		w.log.write("read", line{}, w.state())
	}
	for _, name := range named {
		w.log.write("token", line{Receiver: name}, w.state())
	}
	return state, nil
}

// Swap logs a proposal or a commit once it went through.
func (s *loggingStore) Swap(ctx context.Context, from, to store.State) error {
	w := s.world
	w.receivers.flush()
	if err := w.memory.Swap(ctx, from, to); err != nil {
		return err
	}
	step := "commit"
	if to.Next != 0 {
		step = "propose"
	}
	w.log.write(step, line{}, w.state())
	return nil
}

// fakeReceivers answers fence calls through the real guards, as receivers
// do over the wire, and loses some on the way. The proposer makes its fence
// calls from several goroutines at once, so each call's lines wait in
// pending until the next store call or the end of the round, and are then
// logged in receiver order: calls to different receivers can come in any
// order, and a fixed one keeps the trace the same for the same seed.
type fakeReceivers struct {
	log *traceLog
	// lost says whether a fence call is lost on the way.
	lost func(name string, v ring.Version, start int) bool
	// goneWhenDown reports a down receiver as gone, as the model's commit
	// allows; otherwise none is ever gone.
	goneWhenDown bool

	lock   sync.Mutex
	guards map[string]*receiver.Guard
	up     map[string]bool
	// starts counts each receiver's starts: the model's start token.
	starts map[string]int
	// tokens gives the start count of each start token handed out.
	tokens  map[string]int
	wanted  []string
	crashes int
	// named are the closed receivers that named their start token since
	// the proposer last read the store.
	named   []string
	pending []pendingLine
	// breakFences breaks the guard on purpose: a fence call is answered
	// without raising the floor (the model's Break "ackFirst").
	breakFences bool
	// unraised counts the fence calls answered without raising the floor.
	unraised int
}

type pendingLine struct {
	step   string
	line   line
	floor  ring.Version
	closed bool
}

func (f *fakeReceivers) Wanted() []string {
	f.lock.Lock()
	defer f.lock.Unlock()
	return slices.Clone(f.wanted)
}

// Probe asks the real guard for its floor and, while closed, its start
// token, and changes nothing, so it is no step of the model and writes no
// line. A token it names is logged with the proposer's next read, as the
// model's GetToken. Probes are lost on the way as fence calls are.
func (f *fakeReceivers) Probe(_ context.Context, name string) (ring.Version, string, error) {
	f.lock.Lock()
	defer f.lock.Unlock()
	if !f.up[name] || f.lost(name, 0, f.starts[name]) {
		return 0, "", errNoAnswer
	}
	guard := f.guards[name]
	closedToken := guard.ClosedToken()
	if closedToken != "" && !slices.Contains(f.named, name) {
		f.named = append(f.named, name)
	}
	return guard.Floor(), closedToken, nil
}

func (f *fakeReceivers) Fence(_ context.Context, name string, v ring.Version, token string) (bool, string, error) {
	f.lock.Lock()
	defer f.lock.Unlock()
	start := f.tokens[token]
	sent := line{Receiver: name, Version: v, Token: start}
	// A call that never reaches its receiver is no step of the model: the
	// model's network only holds calls that will be handled or may be.
	if !f.up[name] || f.lost(name, v, start) {
		f.pending = append(f.pending, pendingLine{step: "fence-lost", line: sent})
		return false, "", errNoAnswer
	}
	f.pending = append(f.pending, pendingLine{step: "fence-sent", line: sent})
	guard := f.guards[name]
	var fenced bool
	if f.breakFences && token == "" && guard.Floor() < v {
		fenced = true
		f.unraised++
	} else {
		fenced = guard.Fence(v, token)
	}
	closedToken := guard.ClosedToken()
	f.pending = append(f.pending, pendingLine{step: "fence-handled", line: sent, floor: guard.Floor(), closed: closedToken != ""})
	if closedToken != "" && !slices.Contains(f.named, name) {
		f.named = append(f.named, name)
	}
	return fenced, closedToken, nil
}

// Gone reports down receivers as gone when the run's mix says so, as the
// model's commit allows; otherwise none.
func (f *fakeReceivers) Gone(_ context.Context, names []string) ([]string, error) {
	f.lock.Lock()
	defer f.lock.Unlock()
	if !f.goneWhenDown {
		return nil, nil
	}
	var gone []string
	for _, name := range names {
		if !f.up[name] {
			gone = append(gone, name)
		}
	}
	return gone, nil
}

// flush logs the pending fence lines in receiver order. Each line changes
// only its own receiver, so the state after each is the last logged state
// with that receiver's floor and closed as they were after its call.
func (f *fakeReceivers) flush() {
	f.lock.Lock()
	pending := f.pending
	f.pending = nil
	f.lock.Unlock()
	slices.SortStableFunc(pending, func(a, b pendingLine) int { return cmp.Compare(a.line.Receiver, b.line.Receiver) })
	for _, p := range pending {
		s := f.log.last.clone()
		if p.step == "fence-handled" {
			s.Floor[p.line.Receiver] = p.floor
			s.Closed[p.line.Receiver] = p.closed
		}
		f.log.write(p.step, p.line, s)
	}
}

func (f *fakeReceivers) takeNamed() []string {
	f.lock.Lock()
	defer f.lock.Unlock()
	named := f.named
	f.named = nil
	slices.Sort(named)
	return named
}

// startOpen starts a receiver and opens it at version 1, as the model's
// first state has it.
func (f *fakeReceivers) startOpen(name string) error {
	if err := f.start(name); err != nil {
		return err
	}
	guard := f.guard(name)
	if !guard.Fence(1, guard.ClosedToken()) {
		return fmt.Errorf("%w: %s", errNotOpen, name)
	}
	return nil
}

// start makes a new guard, closed, with a new start token. The first start
// is number 0, as in the model, which counts the restarts.
func (f *fakeReceivers) start(name string) error {
	guard, err := receiver.NewGuard(receiver.DefaultVersionHeader, receiver.DefaultStartTokenHeader)
	if err != nil {
		return err
	}
	f.lock.Lock()
	defer f.lock.Unlock()
	if _, started := f.guards[name]; started {
		f.starts[name]++
	}
	f.guards[name] = guard
	f.up[name] = true
	f.tokens[guard.ClosedToken()] = f.starts[name]
	return nil
}

func (f *fakeReceivers) crash(name string) {
	f.lock.Lock()
	defer f.lock.Unlock()
	f.up[name] = false
	f.crashes++
}

func (f *fakeReceivers) want(names []string) {
	f.lock.Lock()
	defer f.lock.Unlock()
	f.wanted = slices.Clone(names)
}

func (f *fakeReceivers) guard(name string) *receiver.Guard {
	f.lock.Lock()
	defer f.lock.Unlock()
	return f.guards[name]
}

func (f *fakeReceivers) isUp(name string) bool {
	f.lock.Lock()
	defer f.lock.Unlock()
	return f.up[name]
}

func (f *fakeReceivers) fencesUnraised() int {
	f.lock.Lock()
	defer f.lock.Unlock()
	return f.unraised
}

// line is one step of a trace, with the inputs the model's step takes.
// Every field is always written, so the model can read any of them.
type line struct {
	Step     string       `json:"step"`
	Sender   string       `json:"sender"`
	Call     string       `json:"call"`
	Receiver string       `json:"receiver"`
	Version  ring.Version `json:"version"`
	// Token is the start number of the start token a fence call carries,
	// 0 for none.
	Token    int   `json:"token"`
	Accepted bool  `json:"accepted"`
	State    shown `json:"state"`
}

// shown is the state the code shows after a step, in the model's names.
type shown struct {
	Current ring.Version            `json:"current"`
	Next    ring.Version            `json:"next"`
	Up      map[string]bool         `json:"up"`
	Floor   map[string]ring.Version `json:"floor"`
	Closed  map[string]bool         `json:"closed"`
	View    map[string]ring.Version `json:"view"`
	Queue   map[string][]string     `json:"queue"`
}

func (s shown) clone() shown {
	s.Up, s.Floor, s.Closed, s.View = maps.Clone(s.Up), maps.Clone(s.Floor), maps.Clone(s.Closed), maps.Clone(s.View)
	s.Queue = maps.Clone(s.Queue)
	return s
}

// traceLog keeps the lines of one run.
type traceLog struct {
	lines []line
	last  shown
}

func (t *traceLog) write(step string, l line, s shown) {
	l.Step, l.State = step, s
	t.lines = append(t.lines, l)
	t.last = s
}

// save writes the trace as one JSON object per line.
func (t *traceLog) save(path string) error {
	file, err := os.Create(filepath.Clean(path))
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(file)
	for _, l := range t.lines {
		if err := encoder.Encode(l); err != nil {
			_ = file.Close()
			return err
		}
	}
	return file.Close()
}
