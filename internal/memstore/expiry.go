package memstore

import (
	"container/heap"
	"math"
	"runtime"
	"time"

	"github.com/we-be/tritium/internal/resp"
)

// Expiry: a heap of what expires when, swept on time and under memory pressure.

// sweeper expires keys nobody reads, so their memory comes back.
func (s *Store) sweeper() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
			s.sweepAll()
		}
	}
}

// sweepBatch is how many heap items the sweeper takes in one hold of the
// lock: enough to be cheap per key, few enough that a client waiting out a
// mass expiry waits for a batch and not for all of it.
const sweepBatch = 1024

// sweepAll is the sweeper's pass: every expired key, a batch at a time with
// the lock let go in between, so 100,000 keys expiring in the same second do
// not hold every client up until the last is gone (#21). Then the tombstones.
func (s *Store) sweepAll() {
	for more := true; more; {
		s.mu.Lock()
		if more = s.sweep(sweepBatch); !more {
			s.sweepTombs()
		}
		s.mu.Unlock()
		runtime.Gosched()
	}
}

func (s *Store) setExpiry(k string, e *entry, exp time.Time) {
	s.gen++
	e.gen, e.exp = s.gen, exp
	if !exp.IsZero() {
		at := int64(math.MaxInt64) // past 2262 UnixNano wraps, and the sweep took the key as long expired (#8)
		if exp.Before(nanoEnd) {
			at = exp.UnixNano()
		}
		heap.Push(&s.exp, item{at: at, key: k, gen: e.gen})
		if len(s.exp) > 2*s.expLive+64 {
			s.compactExpiry()
		}
	}
}

// compactExpiry drops the stale items from the heap. A key rewritten with a
// TTL leaves its earlier item behind until that item's own time comes, so a
// key rewritten often held one item per rewrite for as long as its TTL (#19).
// Run when the heap has doubled since the last compaction, its cost is
// amortized to a constant per write, and stale items are at most about as
// many as live ones.
func (s *Store) compactExpiry() {
	live := s.exp[:0]
	for _, it := range s.exp {
		if e := s.kv[it.key]; e != nil && e.gen == it.gen {
			live = append(live, it)
		}
	}
	clear(s.exp[len(live):]) // the dropped items' keys can be collected
	s.exp = live
	s.expLive = len(live)
	heap.Init(&s.exp)
}

// nanoEnd is the last moment UnixNano can name.
var nanoEnd = time.Unix(0, math.MaxInt64)

// sweep takes up to limit due items off the heap, soonest first, and removes
// the keys they still speak for; it reports whether it stopped at the limit.
func (s *Store) sweep(limit int) bool {
	now := s.now().UnixNano()
	for ; len(s.exp) > 0 && s.exp[0].at <= now; limit-- {
		if limit == 0 {
			return true
		}
		it := heap.Pop(&s.exp).(item)
		if e := s.kv[it.key]; e != nil && e.gen == it.gen {
			s.remove(it.key, e)
		}
	}
	return false
}

// sweepTombs drops the tombstones past their time: few and unindexed.
func (s *Store) sweepTombs() {
	cutoff := s.now().Add(-tombstoneTTL)
	for k, t := range s.tomb {
		if t.at.Before(cutoff) {
			s.untomb(k)
		}
	}
}

// room makes need more bytes fit under the limit by evicting the keys that
// would expire soonest; false when only keys without an expiry are left.
// need is what writing k costs as the store stands, fresh what it costs once
// k is gone: the key being written may be the soonest to expire, and evicting
// it frees its old size but leaves the whole new entry to charge (#18).
func (s *Store) room(k string, need, fresh int64) bool {
	for s.max > 0 && s.used+need > s.max {
		if len(s.exp) == 0 {
			return false
		}
		it := heap.Pop(&s.exp).(item)
		if e := s.kv[it.key]; e != nil && e.gen == it.gen {
			s.remove(it.key, e)
			if it.key == k {
				need = fresh
			}
		}
	}
	return true
}

func errOOM(b []byte) []byte {
	return resp.AppendError(b, "OOM command not allowed when used memory > 'maxmemory'")
}

// ── expiries ──────────────────────────────────────────────────────────────

type item struct {
	at  int64
	key string
	gen uint64
}

type expiries []item

func (h expiries) Len() int { return len(h) }

func (h expiries) Less(i, j int) bool { return h[i].at < h[j].at }

func (h expiries) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *expiries) Push(x any) { *h = append(*h, x.(item)) }

func (h *expiries) Pop() any {
	old := *h
	it := old[len(old)-1]
	*h = old[:len(old)-1]
	return it
}

// ── glob ──────────────────────────────────────────────────────────────────
