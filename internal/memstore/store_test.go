package memstore

import (
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/we-be/tritium/internal/resp"
)

// do runs one command on s and decodes the reply.
func do(t *testing.T, s *Store, args ...string) any {
	t.Helper()
	r := resp.NewReader(strings.NewReader(string(s.exec(nil, args))))
	v, err := r.ReadValue()
	if err != nil {
		return err
	}
	return v
}

// TestScanWalksEveryKeyOnce: a full walk with MATCH sees each matching key exactly once.
func TestScanWalksEveryKeyOnce(t *testing.T) {
	s := New(Options{})
	defer s.Close()
	for i := range 3000 {
		do(t, s, "SET", fmt.Sprintf("k:%d", i), "v")
	}
	do(t, s, "ZADD", "k:z", "1", "a")
	seen := map[string]int{}
	cursor, pages := "0", 0
	for {
		v := do(t, s, "SCAN", cursor, "MATCH", "k:1*", "COUNT", "100").([]any)
		for _, k := range v[1].([]any) {
			seen[string(k.([]byte))]++
		}
		pages++
		if cursor = string(v[0].([]byte)); cursor == "0" {
			break
		}
	}
	if len(seen) != 1111 || pages < 2 { // k:1, k:10-19, k:100-199, k:1000-1999
		t.Fatalf("saw %d keys in %d pages, want 1111 in several", len(seen), pages)
	}
	for k, n := range seen {
		if n != 1 {
			t.Fatalf("%s seen %d times", k, n)
		}
	}
	if v := do(t, s, "SCAN", "0", "TYPE", "zset", "COUNT", "5000").([]any)[1].([]any); len(v) != 1 {
		t.Fatalf("TYPE zset returned %d keys", len(v))
	}
}

// TestExpiryReturnsMemory: an expired key is gone from every command and its bytes are freed.
func TestExpiryReturnsMemory(t *testing.T) {
	s := New(Options{})
	defer s.Close()
	now := time.Now()
	s.now = func() time.Time { return now }
	do(t, s, "SET", "a", "value", "EX", "10")
	do(t, s, "ZADD", "z", "1", "m")
	do(t, s, "EXPIRE", "z", "5")
	if s.used == 0 || do(t, s, "TTL", "a") != int64(10) {
		t.Fatalf("used %d, ttl %v", s.used, do(t, s, "TTL", "a"))
	}
	now = now.Add(11 * time.Second)
	s.mu.Lock()
	s.sweep(100)
	s.mu.Unlock()
	if s.used != 0 || len(s.kv) != 0 || do(t, s, "DBSIZE") != int64(0) || do(t, s, "GET", "a") != nil {
		t.Fatalf("after expiry: used %d, %d keys", s.used, len(s.kv))
	}
}

// TestRewrittenTTLLeavesNoStaleItems: a key rewritten with a TTL does not
// leave one heap item per rewrite behind (#19); 20,000 rewrites held 20,000.
func TestRewrittenTTLLeavesNoStaleItems(t *testing.T) {
	s := New(Options{})
	defer s.Close()
	for range 20000 {
		do(t, s, "SET", "k", "v", "EX", "600")
	}
	if n := len(s.exp); n > 2*1+64+1 {
		t.Fatalf("one key rewritten 20,000 times holds %d heap items", n)
	}
}

// TestCompactedExpiryStillExpires: random writes, TTL drops and deletes over
// keys whose heap is compacted many times; every key still expires exactly
// when its last write said, and the heap stays bounded by its live items.
func TestCompactedExpiryStillExpires(t *testing.T) {
	s := New(Options{})
	defer s.Close()
	now := time.Now()
	s.now = func() time.Time { return now }
	r := rand.New(rand.NewPCG(19, 19))
	ttl := map[string]int{} // the TTL of each key's last write in seconds, 0 for none
	for range 50000 {
		k := "k:" + strconv.Itoa(r.IntN(300))
		switch n := r.IntN(10); {
		case n < 7:
			ttl[k] = 1 + r.IntN(100)
			do(t, s, "SET", k, "v", "EX", strconv.Itoa(ttl[k]))
		case n < 9:
			ttl[k] = 0
			do(t, s, "SET", k, "v")
		default:
			delete(ttl, k)
			do(t, s, "DEL", k)
		}
		if len(s.exp) > 2*s.expLive+64 {
			t.Fatalf("heap of %d items, past twice the %d live at its last compaction", len(s.exp), s.expLive)
		}
	}
	for i := range s.exp {
		if l, r := 2*i+1, 2*i+2; l < len(s.exp) && s.exp[l].at < s.exp[i].at || r < len(s.exp) && s.exp[r].at < s.exp[i].at {
			t.Fatalf("heap out of order at %d", i)
		}
	}
	for sec := 1; sec <= 101; sec++ {
		now = now.Add(time.Second)
		s.mu.Lock()
		s.sweep(math.MaxInt)
		s.mu.Unlock()
		for k, d := range ttl {
			_, kept := s.kv[k]
			if want := d == 0 || d > sec; kept != want {
				t.Fatalf("%s with EX %d, %d s on: kept %v", k, d, sec, kept)
			}
		}
	}
	if len(s.exp) != 0 {
		t.Fatalf("%d heap items left once every TTL has passed", len(s.exp))
	}
}

// TestMaxMemoryEvictsSoonestExpiring: past the limit the key expiring first goes; without an expiring key the write is refused.
func TestMaxMemoryEvictsSoonestExpiring(t *testing.T) {
	s := New(Options{MaxMemory: 3 * (keyOverhead + 6)})
	defer s.Close()
	do(t, s, "SET", "aaaaa", "1", "EX", "100")
	do(t, s, "SET", "bbbbb", "1", "EX", "10")
	do(t, s, "SET", "ccccc", "1", "EX", "50")
	if v := do(t, s, "SET", "ddddd", "1"); v != "OK" {
		t.Fatalf("SET under the limit: %v", v)
	}
	if do(t, s, "GET", "bbbbb") != nil || do(t, s, "GET", "aaaaa") == nil {
		t.Fatal("the soonest-expiring key should have gone first")
	}
	do(t, s, "SET", "eeeee", "1") // evicts ccccc, then aaaaa on the next
	do(t, s, "SET", "fffff", "1")
	if v := do(t, s, "SET", "ggggg", "1"); v == "OK" {
		t.Fatal("nothing expiring is left: the write must be refused")
	}
}

// TestMaxMemoryOverwriteOfSoonestExpiring: when the key being written is the one making
// room evicts, the whole new entry is charged; a write that still does not fit is refused (#18).
func TestMaxMemoryOverwriteOfSoonestExpiring(t *testing.T) {
	s := New(Options{MaxMemory: 2000})
	defer s.Close()
	do(t, s, "SET", "k", strings.Repeat("a", 500), "EX", "10") // 701, the only key with an expiry
	do(t, s, "SET", "p", strings.Repeat("b", 1000))            // 1201, no expiry: 1902 used
	if v := do(t, s, "SET", "k", strings.Repeat("c", 650), "EX", "10"); !isErr(v) || s.used > s.max {
		t.Errorf("SET answered %v, used %d of %d: k (851) and p (1201) do not fit", v, s.used, s.max)
	}
	if v := do(t, s, "SET", "k", strings.Repeat("c", 590), "EX", "10"); v != "OK" || s.used > s.max {
		t.Fatalf("SET that fits answered %v, used %d of %d", v, s.used, s.max)
	}

	z := New(Options{MaxMemory: 2000})
	defer z.Close()
	do(t, z, "ZADD", "z", "1", strings.Repeat("a", 100)) // 349
	do(t, z, "EXPIRE", "z", "10")
	do(t, z, "SET", "p", strings.Repeat("b", 1000)) // 1201: 1550 used
	// a new member costs 548 over the set; evicting the set leaves both members (897) to charge
	if v := do(t, z, "ZADD", "z", "1", strings.Repeat("a", 100), "2", strings.Repeat("b", 500)); !isErr(v) || z.used > z.max {
		t.Fatalf("ZADD answered %v, used %d of %d", v, z.used, z.max)
	}
}

// TestPipeBatchDoesNotDeadlock: a pipelined batch larger than any buffer is written whole before a reply is read.
func TestPipeBatchDoesNotDeadlock(t *testing.T) {
	s := New(Options{})
	defer s.Close()
	ln := Listen()
	defer ln.Close()
	go s.Serve(ln)
	c, err := ln.Dial()
	if err != nil {
		t.Fatal(err)
	}
	var buf []byte
	const n = 2000
	for i := range n {
		buf = append(buf, resp.NewCommand("SET", fmt.Sprintf("key-%d", i), strings.Repeat("x", 1000))...)
	}
	if _, err := c.Write(buf); err != nil {
		t.Fatal(err)
	}
	r := resp.NewReader(c)
	for range n {
		if err := r.ReadOK(); err != nil {
			t.Fatal(err)
		}
	}
}

// TestMatch: the glob's forms, including a * that crosses a slash.
func TestMatch(t *testing.T) {
	for _, tc := range []struct {
		p, s string
		want bool
	}{
		{"*", "", true}, {"k:*", "k:1/2", true}, {"k:?", "k:12", false}, {"[a-c]x", "bx", true},
		{"[^a-c]x", "bx", false}, {"\\*", "*", true}, {"\\*", "a", false}, {"a*b*c", "aXXbYYc", true}, {"a*b*c", "aXXbYY", false},
		{"*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*b", strings.Repeat("a", 200), false}, // exponential in a recursive matcher
		{"k:*:[0-9]", "k:x/y:7", true}, {"k:*", "", false}, {"", "", true},
		{`k\`, `k\`, true}, {`*\`, `ab\`, true}, {`k\`, "k", false}, {`k\`, "kx", false}, // a trailing \ is a literal \
	} {
		start := time.Now()
		if got := match(tc.p, tc.s); got != tc.want {
			t.Errorf("match(%q, %q) = %v", tc.p, tc.s, got)
		}
		if time.Since(start) > 50*time.Millisecond {
			t.Errorf("match(%q, …) took %v", tc.p, time.Since(start))
		}
	}
}

// TestZRemRangeByRank: a cap of "everything but the last N" removes nothing while under N, then the oldest.
func TestZRemRangeByRank(t *testing.T) {
	s := New(Options{})
	defer s.Close()
	do(t, s, "ZADD", "z", "1", "a", "2", "b", "3", "c")
	if n := do(t, s, "ZREMRANGEBYRANK", "z", "0", "-5"); n != int64(0) {
		t.Fatalf("removed %v under the cap", n)
	}
	if n := do(t, s, "ZREMRANGEBYRANK", "z", "0", "-3"); n != int64(1) || do(t, s, "ZCARD", "z") != int64(2) {
		t.Fatalf("removed %v, want the oldest one", n)
	}
}

// TestStampedWritesSettle: the newer stamp wins whichever order writes arrive, a delete keeps an older write from returning, and a set overrides an older delete.
func TestStampedWritesSettle(t *testing.T) {
	s := New(Options{})
	defer s.Close()
	do(t, s, "STAMPED", "20", "SET", "k", "new", "EX", "60")
	do(t, s, "STAMPED", "10", "SET", "k", "old", "EX", "60")
	if v := do(t, s, "GET", "k"); string(v.([]byte)) != "new" || do(t, s, "STAMPOF", "k") != int64(20) {
		t.Fatalf("older write landed: %s", v)
	}
	do(t, s, "STAMPED", "30", "DEL", "k")
	do(t, s, "STAMPED", "25", "SET", "k", "late", "EX", "60")
	if do(t, s, "GET", "k") != nil || do(t, s, "STAMPOF", "k") != int64(30) {
		t.Fatal("a write older than the delete came back")
	}
	do(t, s, "STAMPED", "40", "SET", "k", "again", "EX", "60")
	if v := do(t, s, "GET", "k"); string(v.([]byte)) != "again" || len(s.tomb) != 0 {
		t.Fatalf("a newer write after the delete: %v, %d tombstones", v, len(s.tomb))
	}
	do(t, s, "STAMPED", "5", "ZADD", "z", "1", "a") // sorted sets are not stamped
	if do(t, s, "ZCARD", "z") != int64(1) {
		t.Fatal("a stamped sorted-set write was refused")
	}
}

// TestRefusedStampedWriteKeepsTheStamp: a stamped SET the store refuses
// (OOM, NX on a key that exists, a syntax error) leaves the key's stamp as it
// was. Stamping the old value with the refused write's stamp made the repair's
// replay of that same write read as already superseded, so a full replica
// kept its old value for good once it had room again.
func TestRefusedStampedWriteKeepsTheStamp(t *testing.T) {
	s := New(Options{MaxMemory: 1000})
	defer s.Close()
	do(t, s, "STAMPED", "10", "SET", "k", "old")
	do(t, s, "SET", "p", strings.Repeat("b", 500)) // no expiry: nothing to evict
	if v := do(t, s, "STAMPED", "20", "SET", "k", strings.Repeat("n", 400)); !isErr(v) {
		t.Fatalf("SET past the limit answered %v", v)
	}
	if v := do(t, s, "STAMPOF", "k"); v != int64(10) {
		t.Fatalf("refused write left stamp %v, want 10", v)
	}
	do(t, s, "DEL", "p")
	do(t, s, "STAMPED", "20", "SET", "k", strings.Repeat("n", 400)) // the repair's replay
	if v := do(t, s, "GET", "k"); v == nil || string(v.([]byte)) != strings.Repeat("n", 400) {
		t.Fatalf("the replay once there is room did not land: %q", v)
	}
	for _, w := range [][]string{{"SET", "k", "nx", "NX"}, {"SET", "k", "bad", "BOGUS"}, {"SETEX", "k", "0", "bad"}} {
		do(t, s, append([]string{"STAMPED", "30"}, w...)...)
		if v := do(t, s, "STAMPOF", "k"); v != int64(20) {
			t.Fatalf("%v, not applied, left stamp %v, want 20", w, v)
		}
	}
}

// TestScanPageIsBounded: COUNT is a hint up to a limit, never the whole keyspace.
func TestScanPageIsBounded(t *testing.T) {
	s := New(Options{})
	defer s.Close()
	for i := range 30000 {
		do(t, s, "SET", "big:"+strconv.Itoa(i), "v")
	}
	page := do(t, s, "SCAN", "0", "COUNT", "2000000000").([]any)
	if n := len(page[1].([]any)); n >= 30000 || string(page[0].([]byte)) == "0" {
		t.Fatalf("one page held %d keys and cursor %s", n, page[0])
	}
}

// TestGetWrongType: GET and GETDEL on a sorted set are WRONGTYPE as in Redis, not a missing key; MGET still answers nil for it.
func TestGetWrongType(t *testing.T) {
	s := New(Options{})
	defer s.Close()
	do(t, s, "ZADD", "z", "1", "a")
	if err, ok := do(t, s, "GET", "z").(error); !ok || !strings.Contains(err.Error(), "WRONGTYPE") {
		t.Fatalf("GET on a sorted set: %v", err)
	}
	if _, ok := do(t, s, "GETDEL", "z").(error); !ok || do(t, s, "ZCARD", "z") != int64(1) {
		t.Fatal("GETDEL on a sorted set was not refused")
	}
	if v := do(t, s, "MGET", "z").([]any); v[0] != nil {
		t.Fatalf("MGET on a sorted set: %v", v)
	}
}

// TestZSetOnString: every sorted-set command refuses a string with WRONGTYPE
// and leaves it be; ZREMRANGEBYSCORE and ZREMRANGEBYRANK once deleted it.
func TestZSetOnString(t *testing.T) {
	s := New(Options{})
	defer s.Close()
	do(t, s, "SET", "k", "v")
	for _, args := range [][]string{
		{"ZADD", "k", "1", "m"}, {"ZCARD", "k"}, {"ZREM", "k", "m"},
		{"ZRANGEBYSCORE", "k", "-inf", "+inf"}, {"ZREMRANGEBYSCORE", "k", "0", "1"},
		{"ZREMRANGEBYRANK", "k", "0", "-1"},
	} {
		if err, ok := do(t, s, args...).(error); !ok || !strings.Contains(err.Error(), "WRONGTYPE") {
			t.Fatalf("%v: %v", args, do(t, s, args...))
		}
	}
	if v, _ := do(t, s, "GET", "k").([]byte); string(v) != "v" {
		t.Fatalf("the string is gone: %q", v)
	}
	if n := do(t, s, "ZREMRANGEBYRANK", "missing", "0", "-1"); n != int64(0) {
		t.Fatalf("ZREMRANGEBYRANK on a missing key: %v", n)
	}
}

// TestLongTTL: a TTL past the 292 years a Duration holds, and past 2262 where
// UnixNano ends, keeps the key through a sweep and reads back whole (#8).
func TestLongTTL(t *testing.T) {
	s := New(Options{})
	defer s.Close()
	do(t, s, "SET", "a", "v", "EX", "10000000000")
	do(t, s, "SETEX", "b", "10000000000", "v")
	do(t, s, "SET", "c", "v", "PX", "10000000000000")
	do(t, s, "SET", "d", "v")
	do(t, s, "EXPIRE", "d", "10000000000")
	if n := do(t, s, "DBSIZE"); n != int64(4) { // DBSIZE sweeps everything expired first
		t.Fatalf("DBSIZE after a sweep: %v", n)
	}
	for _, k := range []string{"a", "b", "c", "d"} {
		if ttl := do(t, s, "TTL", k); ttl != int64(10000000000) {
			t.Fatalf("TTL %s: %v", k, ttl)
		}
		if pttl := do(t, s, "PTTL", k).(int64); pttl <= 10000000000000-1000 || pttl > 10000000000000 {
			t.Fatalf("PTTL %s: %v", k, pttl)
		}
	}
	for _, args := range [][]string{
		{"SET", "e", "v", "EX", "9223372036854775"}, {"SET", "e", "v", "PX", "9223372036854775807"},
		{"SETEX", "e", "9223372036854775807", "v"}, {"EXPIRE", "a", "9223372036854775"},
	} {
		if err, ok := do(t, s, args...).(error); !ok || !strings.Contains(err.Error(), "invalid expire time") {
			t.Fatalf("%v: %v", args, err)
		}
	}
}

// TestExpiryNotANumber: the store words a non-number expiry as Valkey does (#9).
func TestExpiryNotANumber(t *testing.T) {
	s := New(Options{})
	defer s.Close()
	for _, args := range [][]string{
		{"SET", "k", "v", "EX", "abc"}, {"SETEX", "k", "abc", "v"}, {"EXPIRE", "k", "abc"},
	} {
		if err, ok := do(t, s, args...).(error); !ok || !strings.Contains(err.Error(), "not an integer") {
			t.Fatalf("%v: %v", args, err)
		}
	}
}

// TestFormatScore: a score reads back as Valkey 9.2.1 writes it (#11); every
// row is ZADD then ZSCORE against a real one.
func TestFormatScore(t *testing.T) {
	for in, want := range map[string]string{
		"-0": "0", "3": "3", "1.5": "1.5", "0.1": "0.1", "-123.25": "-123.25", "123.456": "123.456",
		"inf": "inf", "-inf": "-inf", "+inf": "inf",
		"1e-7": "1e-7", "1.5e-7": "1.5e-7", "-1.5e-7": "-1.5e-7", "0.000001": "0.000001",
		"0.0000015": "1.5e-6", "5e-5": "0.00005", "2.5e-4": "0.00025", "0.00012": "0.00012",
		"0.001234": "0.001234", "1.2345678901234567": "1.2345678901234567",
		"1.2345678901234567e-5": "1.2345678901234568e-5", "-2.5e-10": "-2.5e-10",
		"5e-324": "5e-324", "2.2250738585072014e-308": "2.2250738585072014e-308",
		"1e8": "100000000", "1e17": "100000000000000000", "1e18": "1000000000000000000",
		"123456789012345678": "123456789012345680", "4611686018427387905": "4611686018427387904",
		"9223372036854775808": "9223372036854776000", "1234567890123456789012": "1234567890123456800000",
		"1e19": "1e+19", "1.2345e19": "1.2345e+19", "1e20": "1e+20", "-1e21": "-1e+21",
		"1.5e21": "1.5e+21", "1e100": "1e+100", "1.7976931348623157e308": "1.7976931348623157e+308",
	} {
		f, _, err := parseBound(in)
		if err != nil {
			t.Fatal(in, err)
		}
		if got := formatScore(f); got != want {
			t.Errorf("%s: got %s, want %s", in, got, want)
		}
	}
}

// TestParseScore: ZADD takes and refuses what Valkey 9.2.1 does (#13), and a
// range bound reads more leniently, as Valkey's bare strtod does. Every row
// was checked against a real one.
func TestParseScore(t *testing.T) {
	for in, want := range map[string]float64{
		"0x10": 16, "0X1A": 26, "-0x10": -16, "+0x10": 16, "0x1.8p1": 3, "0x1p4": 16, "0x.8": 0.5,
		".5": 0.5, "5.": 5, "+1.5": 1.5, "infinity": math.Inf(1), "-Infinity": math.Inf(-1), "INF": math.Inf(1),
		"3e-324": 5e-324,
	} {
		if f, err := ParseScore(in); err != nil || f != want {
			t.Errorf("ParseScore(%q) = %v, %v; want %v", in, f, err, want)
		}
	}
	for _, in := range []string{"0x", "1e", "0x10p", "1_000", "0x1_0", "1e400", "-1e400", "1e-400", "0x1p-2000", " 1", "1 ", "0b1", "0o7", "nan"} {
		if f, err := ParseScore(in); err == nil {
			t.Errorf("ParseScore(%q) = %v, want an error", in, f)
		}
	}
	for in, want := range map[string]float64{"1e400": math.Inf(1), "-1e400": math.Inf(-1), "1e-400": 0, "0x10": 16, "(0x10": 16, " 1": 1, "( 1": 1} {
		if f, _, err := parseBound(in); err != nil || f != want {
			t.Errorf("parseBound(%q) = %v, %v; want %v", in, f, err, want)
		}
	}
	for _, in := range []string{"0x1_0", "nan", "1 "} {
		if _, _, err := parseBound(in); err == nil {
			t.Errorf("parseBound(%q): want an error", in)
		}
	}
}

// TestExpireOptions: EXPIRE's options combine as in Valkey, and a key without
// an expiry counts as one that never comes: GT never beats it, LT always does.
func TestExpireOptions(t *testing.T) {
	s := New(Options{})
	defer s.Close()
	do(t, s, "SET", "k", "v")
	for _, c := range []struct {
		args []string
		want int64
	}{
		{[]string{"100", "GT"}, 0}, {[]string{"100", "XX"}, 0}, {[]string{"100", "XX", "LT"}, 0},
		{[]string{"100", "LT"}, 1}, // the TTL is now 100
		{[]string{"200", "XX", "GT"}, 1}, {[]string{"150", "GT", "XX"}, 0}, {[]string{"50", "LT", "XX"}, 1},
		{[]string{"60", "LT", "LT"}, 0}, {[]string{"500", "NX"}, 0},
	} {
		if got := do(t, s, append([]string{"EXPIRE", "k"}, c.args...)...); got != c.want {
			t.Fatalf("EXPIRE k %v: %v, want %d", c.args, got, c.want)
		}
	}
	if ttl := do(t, s, "TTL", "k"); ttl != int64(50) {
		t.Fatalf("TTL: %v", ttl)
	}
	if err, ok := do(t, s, "EXPIRE", "k", "5", "GT", "LT").(error); !ok || !strings.Contains(err.Error(), "GT and LT") {
		t.Fatalf("GT LT: %v", err)
	}
}

// The table refuses a command with the wrong number of arguments before its
// handler runs, and says which command, as a real server does.
func TestArity(t *testing.T) {
	s := New(Options{})
	defer s.Close()
	for _, args := range [][]string{{"GET", "k", "extra"}, {"DEL"}, {"STAMPED", "7", "SET", "k"}} {
		err, ok := do(t, s, args...).(error)
		if !ok || !strings.Contains(err.Error(), "wrong number of arguments") {
			t.Fatalf("%v: %v", args, err)
		}
	}
	if err, _ := do(t, s, "NOPE").(error); err == nil || !strings.Contains(err.Error(), "unknown command") {
		t.Fatalf("NOPE: %v", err)
	}
}

// TestPanicCostsItsConnection: a command that panics ends its own connection
// and the store keeps answering, since in a node it shares the process.
func TestPanicCostsItsConnection(t *testing.T) {
	commands["BOOM"] = command{0, 0, func(*Store, []byte, []string) []byte { panic("boom") }}
	defer delete(commands, "BOOM")
	s := New(Options{})
	defer s.Close()
	ln := Listen()
	defer ln.Close()
	go s.Serve(ln)
	c, err := ln.Dial()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Write([]byte("*1\r\n$4\r\nBOOM\r\n")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("the connection outlived its command's panic")
	}
	if v := do(t, s, "PING"); fmt.Sprint(v) != "PONG" {
		t.Fatalf("the store stopped answering: %v", v)
	}
}

// TestZAddRefusesNaN: NaN passes every range test and has no sort order, so
// the store refuses it as a score and as a bound; the infinities stay valid.
func TestZAddRefusesNaN(t *testing.T) {
	s := New(Options{})
	defer s.Close()
	for _, nan := range []string{"nan", "NaN", "-nan"} {
		if v := do(t, s, "ZADD", "z", nan, "a"); !strings.HasSuffix(fmt.Sprint(v), "ERR value is not a valid float") {
			t.Errorf("ZADD z %s a: %v", nan, v)
		}
		if v := do(t, s, "ZRANGEBYSCORE", "z", nan, "+inf"); !strings.HasSuffix(fmt.Sprint(v), "ERR min or max is not a float") {
			t.Errorf("ZRANGEBYSCORE z %s +inf: %v", nan, v)
		}
	}
	if v := do(t, s, "ZADD", "z", "+inf", "a", "-inf", "b", "inf", "c"); fmt.Sprint(v) != "3" {
		t.Errorf("ZADD with infinite scores: %v", v)
	}
}

func isErr(v any) bool { _, ok := v.(error); return ok }
