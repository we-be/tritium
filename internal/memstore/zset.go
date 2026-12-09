package memstore

import (
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/we-be/tritium/internal/resp"
)

// Sorted sets: members kept sorted by score, ranged by score bounds.

func (s *Store) zadd(b []byte, args []string) []byte {
	nx := len(args) > 2 && strings.EqualFold(args[2], "NX")
	if nx {
		args = append(args[:2], args[3:]...)
	}
	if len(args) < 4 || len(args)%2 != 0 {
		return errArgs(b, "ZADD")
	}
	k := args[1]
	e := s.live(k)
	if e != nil && e.zset == nil {
		return wrongType(b)
	}
	scores := make([]float64, 0, (len(args)-2)/2)
	need, fresh := int64(0), keyOverhead+int64(len(k)) // fresh: the set created anew
	for i := 2; i < len(args); i += 2 {
		score, err := ParseScore(args[i])
		if err != nil {
			return resp.AppendError(b, "ERR value is not a valid float")
		}
		scores = append(scores, score)
		grow := memberOverhead + int64(len(args[i+1]))
		fresh += grow
		if e != nil {
			if _, ok := e.zset[args[i+1]]; !ok {
				need += grow
			}
		}
	}
	if e == nil {
		need = fresh
	}
	if !s.room(k, need, fresh) {
		return errOOM(b)
	}
	if e = s.kv[k]; e == nil { // room may have evicted it
		e = &entry{zset: map[string]float64{}, size: keyOverhead + int64(len(k))}
		s.put(k, e)
	}
	var added int64
	for i := 3; i < len(args); i += 2 {
		m := args[i]
		if _, ok := e.zset[m]; !ok {
			added++
			grow := memberOverhead + int64(len(m))
			e.size += grow
			s.used += grow
		} else if nx {
			continue
		}
		e.zset[m] = scores[(i-3)/2]
	}
	return resp.AppendInt(b, added)
}

// zrangebyscore handles ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count].
func (s *Store) zrangebyscore(b []byte, args []string) []byte {
	lo, loEx, err1 := parseBound(args[2])
	hi, hiEx, err2 := parseBound(args[3])
	if err1 != nil || err2 != nil {
		return resp.AppendError(b, "ERR min or max is not a float")
	}
	if s.isString(args[1]) {
		return wrongType(b)
	}
	withScores, offset, count := false, 0, -1
	for i := 4; i < len(args); i++ {
		switch strings.ToUpper(args[i]) {
		case "WITHSCORES":
			withScores = true
		case "LIMIT":
			if i+2 >= len(args) {
				return resp.AppendError(b, "ERR syntax error")
			}
			offset, err1 = strconv.Atoi(args[i+1])
			count, err2 = strconv.Atoi(args[i+2])
			if err1 != nil || err2 != nil {
				return resp.AppendError(b, "ERR value is not an integer or out of range")
			}
			i += 2
		default:
			return resp.AppendError(b, "ERR syntax error")
		}
	}
	members := s.zrange(args[1], lo, loEx, hi, hiEx)
	if offset < 0 || offset > len(members) { // a negative offset walks off the end, as in Redis: nothing
		offset = len(members)
	}
	members = members[offset:]
	if count >= 0 && count < len(members) {
		members = members[:count]
	}
	n := len(members)
	if withScores {
		n *= 2
	}
	b = resp.AppendArray(b, n)
	e := s.live(args[1])
	for _, m := range members {
		b = resp.AppendBulkString(b, m)
		if withScores {
			b = resp.AppendBulkString(b, formatScore(e.zset[m]))
		}
	}
	return b
}

func (s *Store) zrem(b []byte, args []string) []byte {
	if s.isString(args[1]) {
		return wrongType(b)
	}
	var n int64
	if e := s.live(args[1]); e != nil && e.zset != nil {
		for _, m := range args[2:] {
			if _, ok := e.zset[m]; ok {
				s.zdel(e, m)
				n++
			}
		}
		s.dropEmpty(args[1], e)
	}
	return resp.AppendInt(b, n)
}

func (s *Store) zremrangebyscore(b []byte, args []string) []byte {
	lo, loEx, err1 := parseBound(args[2])
	hi, hiEx, err2 := parseBound(args[3])
	if err1 != nil || err2 != nil {
		return resp.AppendError(b, "ERR min or max is not a float")
	}
	if s.isString(args[1]) { // a string's zset is empty, so dropEmpty would delete it
		return wrongType(b)
	}
	members := s.zrange(args[1], lo, loEx, hi, hiEx)
	if e := s.live(args[1]); e != nil {
		for _, m := range members {
			s.zdel(e, m)
		}
		s.dropEmpty(args[1], e)
	}
	return resp.AppendInt(b, int64(len(members)))
}

// zremrangebyrank removes members by position in score order; a negative
// rank counts from the end, as on a real server.
func (s *Store) zremrangebyrank(b []byte, args []string) []byte {
	start, err1 := strconv.Atoi(args[2])
	stop, err2 := strconv.Atoi(args[3])
	if err1 != nil || err2 != nil {
		return resp.AppendError(b, "ERR value is not an integer or out of range")
	}
	e := s.live(args[1])
	if e == nil {
		return resp.AppendInt(b, 0)
	}
	if e.zset == nil {
		return wrongType(b)
	}
	members := sorted(e)
	n := len(members)
	if start < 0 {
		start += n
	}
	if stop < 0 {
		stop += n
	}
	start = max(start, 0) // a stop still negative means the range is empty
	if start > stop || start >= n {
		return resp.AppendInt(b, 0)
	}
	stop = min(stop, n-1)
	for _, m := range members[start : stop+1] {
		s.zdel(e, m)
	}
	s.dropEmpty(args[1], e)
	return resp.AppendInt(b, int64(stop-start+1))
}

func (s *Store) zcard(b []byte, args []string) []byte {
	e := s.live(args[1])
	if e == nil {
		return resp.AppendInt(b, 0)
	}
	if e.zset == nil {
		return wrongType(b)
	}
	return resp.AppendInt(b, int64(len(e.zset)))
}

func (s *Store) zdel(e *entry, m string) {
	shrink := memberOverhead + int64(len(m))
	delete(e.zset, m)
	e.size -= shrink
	s.used -= shrink
}

// dropEmpty removes a sorted set its last member left, as a real server does.
func (s *Store) dropEmpty(k string, e *entry) {
	if len(e.zset) == 0 {
		s.remove(k, e)
	}
}

// zrange lists a sorted set's members with scores in [lo, hi], ordered by
// score then member.
func (s *Store) zrange(k string, lo float64, loEx bool, hi float64, hiEx bool) []string {
	e := s.live(k)
	if e == nil || e.zset == nil {
		return nil
	}
	var members []string
	for m, sc := range e.zset {
		if sc < lo || sc > hi || (loEx && sc == lo) || (hiEx && sc == hi) {
			continue
		}
		members = append(members, m)
	}
	sortMembers(e, members)
	return members
}

func sorted(e *entry) []string {
	members := make([]string, 0, len(e.zset))
	for m := range e.zset {
		members = append(members, m)
	}
	sortMembers(e, members)
	return members
}

func sortMembers(e *entry, members []string) {
	slices.SortFunc(members, func(a, b string) int {
		if e.zset[a] != e.zset[b] {
			if e.zset[a] < e.zset[b] {
				return -1
			}
			return 1
		}
		return strings.Compare(a, b)
	})
}

// parseBound reads a ZRANGEBYSCORE bound: a float, -inf, +inf, or "(" for
// exclusive. NaN is refused, as in Redis: no score is above or below it.
// Valkey reads a bound with a bare strtod, so leading space is skipped and a
// number past a double's range is taken as ±Inf or 0 rather than refused.
func parseBound(s string) (float64, bool, error) {
	exclusive := strings.HasPrefix(s, "(")
	s = strings.TrimLeft(strings.TrimPrefix(s, "("), " \t\n\v\f\r")
	f, _, err := strtod(s)
	if err == nil && math.IsNaN(f) {
		err = errNaN
	}
	return f, exclusive, err
}

// ParseScore reads a ZADD score as Valkey does: what strtod takes, hex
// included ("0x10" is 16), but not NaN, which fails every range test and has
// no sort order, and not a number past a double's range either way (1e400,
// 1e-400), which strtod flags and Valkey refuses.
func ParseScore(s string) (float64, error) {
	f, inRange, err := strtod(s)
	switch {
	case err != nil:
		return 0, err
	case math.IsNaN(f):
		return 0, errNaN
	case !inRange:
		return 0, errRange
	}
	return f, nil
}

// strtod reads a float as C's strtod does, which is what Valkey reads scores
// and bounds with: ParseFloat's syntax less its underscores, and a hex float
// needs no p exponent. inRange is false for a number that overflowed to ±Inf
// or underflowed to 0, where strtod sets ERANGE; ParseFloat says nothing of
// an underflow, so a zero whose digits are not all zero is one.
func strtod(s string) (f float64, inRange bool, err error) {
	if strings.Contains(s, "_") {
		return 0, false, errSyntax
	}
	t := strings.ToLower(strings.TrimLeft(s, "+-"))
	hex := strings.HasPrefix(t, "0x")
	if hex && !strings.Contains(t, "p") {
		s += "p0"
	}
	f, err = strconv.ParseFloat(s, 64)
	if errors.Is(err, strconv.ErrRange) {
		return f, false, nil
	}
	if err != nil || f != 0 {
		return f, err == nil, err
	}
	mant, _, _ := strings.Cut(t, "e")
	if hex {
		mant, _, _ = strings.Cut(t[2:], "p")
	}
	return f, !strings.ContainsAny(mant, "123456789abcdef"), nil
}

var (
	errNaN    = errors.New("NaN is not a score")
	errRange  = errors.New("score out of range")
	errSyntax = errors.New("not a float")
)

// formatScore writes a score as Valkey does (#11): an integer within ±2^62 as
// one, inf and -inf for the infinities, and anything else as fpconv_dtoa
// writes it — the shortest digits that read back the same, plain unless the
// exponent runs long, else d.ddde±x.
func formatScore(f float64) string {
	switch {
	case math.IsInf(f, 1):
		return "inf"
	case math.IsInf(f, -1):
		return "-inf"
	case f >= -(1<<62) && f <= 1<<62 && f == math.Trunc(f):
		return strconv.FormatInt(int64(f), 10) // and -0 is 0
	}
	sci := strconv.FormatFloat(f, 'e', -1, 64) // [-]d[.ddd]e±xx, the shortest digits
	sign := ""
	if sci[0] == '-' {
		sign, sci = "-", sci[1:]
	}
	mant, e, _ := strings.Cut(sci, "e")
	x, _ := strconv.Atoi(e) // the first digit's power of ten
	digits := strings.Replace(mant, ".", "", 1)
	n := len(digits)
	k := x - n + 1 // f is digits × 10^k
	exp := max(x, -x)
	switch {
	case k >= 0 && exp < n+7:
		return sign + digits + strings.Repeat("0", k)
	case k < 0 && (k > -7 || exp < 4):
		if point := n + k; point > 0 {
			return sign + digits[:point] + "." + digits[point:]
		}
		return sign + "0." + strings.Repeat("0", -(n+k)) + digits
	}
	if n > 1 {
		mant = digits[:1] + "." + digits[1:]
	}
	if x < 0 {
		return sign + mant + "e-" + strconv.Itoa(exp)
	}
	return sign + mant + "e+" + strconv.Itoa(exp)
}
