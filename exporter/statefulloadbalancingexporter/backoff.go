package statefulloadbalancingexporter

import "time"

// The waits between tries of one part: the first soon, as a 503 during a
// ring change lasts about as long as the change; each half again as long
// as the last; at most 5 seconds.
const (
	firstWait  = 100 * time.Millisecond
	longestTry = 5 * time.Second
)

// backoff gives the wait before each next try of a part.
type backoff struct{ wait time.Duration }

func newBackoff() *backoff { return &backoff{wait: firstWait} }

// next gives the wait before the next try, and makes the one after longer.
func (b *backoff) next() time.Duration {
	wait := b.wait
	b.wait = min(b.wait*3/2, longestTry)
	return wait
}

// reset starts again from the first wait, after a part went through.
func (b *backoff) reset() { b.wait = firstWait }
