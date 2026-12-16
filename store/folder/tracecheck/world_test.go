package tracecheck_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store/folder/chain"
)

// The small world of docs/tla/filestore/BoundaryChain.tla: writers w1 and
// w2, cleaners c1 and c2, one reader, all on one chain called ring with a
// Keep of 1. Each runs its own goroutine; every call it makes to the folder
// waits until the scheduler lets it through, one at a time, so a seed picks
// the whole order and a run repeats exactly.
func writerNames() []string  { return []string{"w1", "w2"} }
func cleanerNames() []string { return []string{"c1", "c2"} }

const (
	readerName = "reader"
	chainName  = "ring"
	keep       = 1
	// writes, cleanups and reads are how many times each process acts.
	writes   = 3
	cleanups = 3
	reads    = 4
	// maxSteps bounds one run: a run that has not finished by then fails.
	maxSteps = 2000
)

var errStopped = errors.New("the run was stopped")

// line is one step of a trace, in the model's words: who did it, the call
// to the folder (list, read, create, remove) or an answer to the caller,
// and the state of the folder after it.
type line struct {
	Who  string `json:"who"`
	Call string `json:"call"`
	// Name is the file a read, create or remove names; N is its number,
	// and Bound says it is a boundary file.
	Name  string `json:"name,omitempty"`
	N     uint64 `json:"n"`
	Bound bool   `json:"bound"`
	// Number is what an answer says: the number read or written.
	Number uint64 `json:"number"`
	// Answer is "read", "written", "conflict" or "cleaned".
	Answer string `json:"answer,omitempty"`
	// Files are the chain's files as [number, creation]: creation 1 is the
	// first file ever made with that name, more is a stray.
	Files [][2]uint64 `json:"files"`
	// Bounds are the values of the boundary files present.
	Bounds []uint64 `json:"bounds"`
}

// ask is one process waiting for its next call, or telling it finished.
type ask struct {
	who      string
	finished bool
	// do makes the call on the folder and returns the line to log.
	do    func() line
	reply chan bool // true: done; false: the run was stopped
}

// world is the folder and the scheduler of one run.
type world struct {
	rng     *rand.Rand
	weights map[string]int
	// hideBounds is the broken world: writers list no boundary files.
	hideBounds bool

	files   map[string][]byte
	created map[string]uint64
	trace   []line
	// strayConfirmed is set when a writer was told a stray was written.
	strayConfirmed bool

	asks chan ask
}

func newWorld(seed uint64, broken bool) *world {
	rng := rand.New(rand.NewPCG(seed, 0x5eed))
	w := &world{
		rng: rng, weights: map[string]int{}, hideBounds: broken,
		files: map[string][]byte{}, created: map[string]uint64{},
		asks: make(chan ask),
	}
	// Swarm testing: each run gives each process its own speed, so some
	// runs have a writer or a cleaner that is nearly always paused.
	speeds := []int{1, 3, 10, 30, 100}
	for _, who := range processNames() {
		w.weights[who] = speeds[rng.IntN(len(speeds))]
	}
	w.trace = append(w.trace, w.lineOf(line{Who: "", Call: "start"}))
	return w
}

func processNames() []string {
	return append(append([]string{readerName}, writerNames()...), cleanerNames()...)
}

// run starts every process and lets their calls through one at a time,
// picked by the seed. It says whether every process finished in time.
func (w *world) run() bool {
	for _, who := range writerNames() {
		go w.writer(who)
	}
	for _, who := range cleanerNames() {
		go w.cleaner(who)
	}
	go w.reader()
	waiting := map[string]ask{}
	live := len(processNames())
	steps := 0
	for live > 0 {
		// Wait until every live process waits for a call or has finished,
		// so the pick depends on the seed alone.
		for len(waiting) < live {
			a := <-w.asks
			if a.finished {
				live--
				continue
			}
			waiting[a.who] = a
		}
		if live == 0 {
			break
		}
		if steps++; steps > maxSteps {
			for _, a := range waiting {
				a.reply <- false
			}
			waiting = map[string]ask{}
			continue
		}
		who := w.pick(waiting)
		a := waiting[who]
		delete(waiting, who)
		w.trace = append(w.trace, w.lineOf(a.do()))
		a.reply <- true
	}
	return steps <= maxSteps
}

// pick chooses a waiting process, each as likely as its weight.
func (w *world) pick(waiting map[string]ask) string {
	names := slices.Sorted(maps.Keys(waiting))
	total := 0
	for _, who := range names {
		total += w.weights[who]
	}
	n := w.rng.IntN(total)
	for _, who := range names {
		if n -= w.weights[who]; n < 0 {
			return who
		}
	}
	return names[len(names)-1]
}

// lineOf fills in the state of the folder after a step.
func (w *world) lineOf(l line) line {
	l.Files, l.Bounds = [][2]uint64{}, []uint64{}
	for _, name := range slices.Sorted(maps.Keys(w.files)) {
		if n, ok := number(name, chainName+".boundary."); ok {
			l.Bounds = append(l.Bounds, n)
		} else if n, ok := number(name, chainName+"."); ok {
			l.Files = append(l.Files, [2]uint64{n, w.created[name]})
		}
	}
	slices.Sort(l.Bounds)
	slices.SortFunc(l.Files, func(a, b [2]uint64) int { return cmp.Compare(a[0], b[0]) })
	return l
}

// callLine is the line of a call that names a file.
func callLine(who, call, name string) line {
	l := line{Who: who, Call: call, Name: name}
	if n, ok := number(name, chainName+".boundary."); ok {
		l.N, l.Bound = n, true
	} else if n, ok := number(name, chainName+"."); ok {
		l.N = n
	}
	return l
}

func number(name, prefix string) (uint64, bool) {
	text, ok := strings.CutPrefix(name, prefix)
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseUint(text, 10, 64)
	return n, err == nil
}

// step waits for the scheduler, then runs do as one step.
func (w *world) step(who string, do func() line) bool {
	reply := make(chan bool)
	w.asks <- ask{who: who, do: do, reply: reply}
	return <-reply
}

func (w *world) finish(who string) { w.asks <- ask{who: who, finished: true} }

func (w *world) answer(who, answer string, n uint64) {
	w.step(who, func() line {
		if answer == "written" && w.created[chainName+"."+strconv.FormatUint(n, 10)] > 1 {
			w.strayConfirmed = true
		}
		return line{Who: who, Call: "answer", Answer: answer, Number: n}
	})
}

func (w *world) chainOf(who string) *chain.Chain {
	return chain.New(&handle{world: w, who: who}, chainName, keep)
}

func (w *world) writer(who string) {
	defer w.finish(who)
	c := w.chainOf(who)
	ctx := context.Background()
	for i := range writes {
		n, _, err := c.Read(ctx)
		if err != nil {
			return
		}
		written, err := c.Append(ctx, n, []byte(who+" write "+strconv.Itoa(i)))
		switch {
		case errors.Is(err, chain.ErrConflict):
			w.answer(who, "conflict", 0)
		case err != nil:
			return
		default:
			w.answer(who, "written", written)
		}
	}
}

func (w *world) cleaner(who string) {
	defer w.finish(who)
	c := w.chainOf(who)
	for range cleanups {
		if err := c.Clean(context.Background()); err != nil {
			return
		}
		w.answer(who, "cleaned", 0)
	}
}

func (w *world) reader() {
	defer w.finish(readerName)
	c := w.chainOf(readerName)
	for range reads {
		n, _, err := c.Read(context.Background())
		if err != nil {
			return
		}
		w.answer(readerName, "read", n)
	}
}

func (w *world) ndjson() []byte {
	var out []byte
	for _, l := range w.trace {
		b, err := json.Marshal(l)
		if err != nil {
			panic(err) // a line is plain numbers and text: it always encodes
		}
		out = append(append(out, b...), '\n')
	}
	return out
}

// handle is one process's view of the folder: each call is one step.
type handle struct {
	world *world
	who   string
}

func (h *handle) List(context.Context) ([]string, error) {
	var names []string
	ok := h.world.step(h.who, func() line {
		for name := range h.world.files {
			if h.world.hideBounds && strings.HasPrefix(h.who, "w") && strings.Contains(name, ".boundary.") {
				continue
			}
			names = append(names, name)
		}
		return line{Who: h.who, Call: "list"}
	})
	if !ok {
		return nil, errStopped
	}
	return names, nil
}

func (h *handle) Read(_ context.Context, name string) ([]byte, error) {
	var body []byte
	found := false
	ok := h.world.step(h.who, func() line {
		body, found = h.world.files[name]
		return callLine(h.who, "read", name)
	})
	switch {
	case !ok:
		return nil, errStopped
	case !found:
		return nil, fs.ErrNotExist
	}
	return body, nil
}

func (h *handle) Create(_ context.Context, name string, body []byte) (bool, error) {
	made := false
	ok := h.world.step(h.who, func() line {
		if _, taken := h.world.files[name]; !taken {
			h.world.files[name] = body
			h.world.created[name]++
			made = true
		}
		return callLine(h.who, "create", name)
	})
	if !ok {
		return false, errStopped
	}
	return made, nil
}

func (h *handle) Remove(_ context.Context, name string) error {
	ok := h.world.step(h.who, func() line {
		delete(h.world.files, name)
		return callLine(h.who, "remove", name)
	})
	if !ok {
		return errStopped
	}
	return nil
}
