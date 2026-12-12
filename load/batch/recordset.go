package batch

import (
	"encoding/binary"
	"math/bits"
	"os"
	"path/filepath"
	"sync"
)

// RecordSet is a set of record numbers, safe for many goroutines: the records a
// receiver got, or the records the sender accepted. One bit per number, so
// a run of millions of records takes a few megabytes.
type RecordSet struct {
	lock  sync.Mutex
	words []uint64
	count int64
}

// NewRecordSet is an empty set.
func NewRecordSet() *RecordSet { return &RecordSet{} }

// See adds n and says whether it was new.
func (s *RecordSet) See(n int64) bool {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.see(n)
}

// SeeBatch adds the size numbers from first on.
func (s *RecordSet) SeeBatch(first int64, size int) {
	s.lock.Lock()
	defer s.lock.Unlock()
	for n := first; n < first+int64(size); n++ {
		s.see(n)
	}
}

func (s *RecordSet) see(n int64) bool {
	word, bit := n/64, uint64(1)<<(n%64)
	for int64(len(s.words)) <= word {
		s.words = append(s.words, 0)
	}
	if s.words[word]&bit != 0 {
		return false
	}
	s.words[word] |= bit
	s.count++
	return true
}

// Has says whether n is in the set.
func (s *RecordSet) Has(n int64) bool {
	s.lock.Lock()
	defer s.lock.Unlock()
	word := n / 64
	return word < int64(len(s.words)) && s.words[word]&(uint64(1)<<(n%64)) != 0
}

// Count is how many numbers the set holds.
func (s *RecordSet) Count() int64 {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.count
}

// Missing counts the numbers in s that other lacks.
func (s *RecordSet) Missing(other *RecordSet) int64 {
	mine, theirs := s.copyWords(), other.copyWords()
	var missing int
	for i, word := range mine {
		if i < len(theirs) {
			word &^= theirs[i]
		}
		missing += bits.OnesCount64(word)
	}
	return int64(missing)
}

func (s *RecordSet) copyWords() []uint64 {
	s.lock.Lock()
	defer s.lock.Unlock()
	return append([]uint64(nil), s.words...)
}

// Save writes the set to file, so another program (the runner, after k6)
// can read it.
func (s *RecordSet) Save(file string) error {
	words := s.copyWords()
	out := make([]byte, 0, 8*len(words))
	for _, word := range words {
		out = binary.LittleEndian.AppendUint64(out, word)
	}
	return os.WriteFile(file, out, 0o600)
}

// ReadRecordSet reads a set Save wrote.
func ReadRecordSet(file string) (*RecordSet, error) {
	raw, err := os.ReadFile(filepath.Clean(file))
	if err != nil {
		return nil, err
	}
	s := NewRecordSet()
	for i := 0; i+8 <= len(raw); i += 8 {
		word := binary.LittleEndian.Uint64(raw[i:])
		s.words = append(s.words, word)
		s.count += int64(bits.OnesCount64(word))
	}
	return s, nil
}
