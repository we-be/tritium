package memstore

import (
	"strconv"
	"testing"
	"time"
)

// TestMassExpiryIsSweptInBatches: however many keys expire at once, the
// sweeper takes at most sweepBatch of them per hold of the lock (#21), and
// its one pass still ends with every due key gone, the others kept, and the
// old tombstones dropped.
func TestMassExpiryIsSweptInBatches(t *testing.T) {
	s := New(Options{})
	defer s.Close()
	now := time.Now()
	const due = 5*sweepBatch + 7
	s.mu.Lock()
	s.now = func() time.Time { return now }
	for i := range due {
		s.run(nil, []string{"SET", "due:" + strconv.Itoa(i), "v", "EX", "10"})
	}
	s.run(nil, []string{"SET", "later", "v", "EX", "1000000"})
	s.run(nil, []string{"SET", "forever", "v"})
	s.tomb["old"] = tombstone{at: now}
	now = now.Add(tombstoneTTL + time.Second)
	// Each hold reads the clock before it removes anything, so the fall in
	// keys between two readings is what one hold removed.
	last, most := len(s.kv), 0
	s.now = func() time.Time {
		most, last = max(most, last-len(s.kv)), len(s.kv)
		return now
	}
	s.mu.Unlock()

	s.sweepAll()

	s.mu.Lock()
	defer s.mu.Unlock()
	if most > sweepBatch {
		t.Errorf("one hold of the lock removed %d keys, want at most %d", most, sweepBatch)
	}
	if len(s.kv) != 2 || s.kv["later"] == nil || s.kv["forever"] == nil {
		t.Errorf("%d keys left, want later and forever", len(s.kv))
	}
	if len(s.tomb) != 0 {
		t.Errorf("%d tombstones left past their time", len(s.tomb))
	}
}
