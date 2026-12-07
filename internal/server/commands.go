package server

import (
	"errors"
	"math"
	"strconv"
	"strings"

	"github.com/we-be/tritium/internal/replica"
	"github.com/we-be/tritium/internal/resp"
	"github.com/we-be/tritium/pkg/storage"
)

// ttlCommand is what a replicated sorted-set write is followed by, so every
// key still expires.
func ttlCommand(key string) resp.Command {
	return resp.NewCommand("EXPIRE", key, strconv.Itoa(DefaultTTL))
}

var (
	replyOK        = resp.AppendSimpleString(nil, "OK")
	replyNoAuth    = resp.AppendError(nil, "NOAUTH Authentication required.")
	replyWrongPass = resp.AppendError(nil, "WRONGPASS invalid username-password pair or user is disabled.")
	replyNoPerm    = resp.AppendError(nil, "NOPERM only cluster peers may run this command")
)

type command struct {
	min, max    int // argument counts after the name; max -1 means unbounded
	fn          func(*session, []string) []byte
	passthrough bool   // fn receives the command name as args[0]
	peer        bool   // changes membership or writes straight into the store: another node only
	access      access // what it does to which keys, for a limited principal; zero refuses it
}

// commands are dispatched after authentication, each through allow. AUTH,
// HELLO and QUIT are handled before it in dispatch. SCAN, TYPE, DBSIZE and
// the cluster view have no access: a limited principal learns nothing about
// keys it was not granted, or about the fleet.
var commands = map[string]command{
	"PING":              {min: 0, max: 1, fn: (*session).ping, access: open},
	"ECHO":              {min: 1, max: 1, fn: (*session).echo, access: open},
	"SET":               {min: 2, max: -1, fn: (*session).set, access: writes},
	"SETEX":             {min: 3, max: 3, fn: (*session).setex, access: writes},
	"GET":               {min: 1, max: 1, fn: (*session).get, access: reads},
	"GETDEL":            {min: 1, max: 1, fn: (*session).getdel, access: readWrite},
	"MGET":              {min: 1, max: -1, fn: (*session).mget, access: readsAll},
	"DEL":               {min: 1, max: -1, fn: (*session).del, access: writesAll},
	"EXISTS":            {min: 1, max: -1, fn: (*session).exists, access: readsAll},
	"TTL":               {min: 1, max: 1, fn: (*session).ttl, access: reads},
	"EXPIRE":            {min: 2, max: 3, fn: (*session).expire, access: writes},
	"ZADD":              {min: 3, max: -1, fn: (*session).zadd, access: writes},
	"ZRANGEBYSCORE":     {min: 3, max: -1, fn: (*session).query, passthrough: true, access: reads},
	"ZREM":              {min: 2, max: -1, fn: (*session).mutate, passthrough: true, access: writes},
	"ZREMRANGEBYSCORE":  {min: 3, max: 3, fn: (*session).mutate, passthrough: true, access: writes},
	"ZCARD":             {min: 1, max: 1, fn: (*session).query, passthrough: true, access: reads},
	"SCAN":              {min: 1, max: -1, fn: (*session).query, passthrough: true},
	"TYPE":              {min: 1, max: 1, fn: (*session).query, passthrough: true},
	"DBSIZE":            {min: 0, max: 0, fn: (*session).query, passthrough: true},
	"INFO":              {min: 0, max: -1, fn: (*session).info, access: open},
	"CLIENT":            {min: 1, max: -1, fn: (*session).client, access: open},
	"COMMAND":           {min: 0, max: -1, fn: (*session).command, access: open},
	"SELECT":            {min: 1, max: 1, fn: (*session).selectDB, access: open},
	"ACL":               {min: 1, max: -1, fn: (*session).acl, access: open},
	"TRITIUM.NODES":     {min: 0, max: 0, fn: (*session).nodes, access: nodes},
	"TRITIUM.GOSSIP":    {min: 1, max: 1, fn: (*session).gossip, peer: true},
	"TRITIUM.REPLICATE": {min: 2, max: -1, fn: (*session).replicate, peer: true},
	"TRITIUM.PEERLINK":  {min: 1, max: 1, fn: (*session).peerlink, peer: true},
}

// TRITIUM.FORWARD dispatches the command it carries, so it joins the table
// at init rather than in the literal that dispatch reads.
func init() {
	commands["TRITIUM.FORWARD"] = command{min: 2, max: -1, fn: (*session).forwardHandler, peer: true}
}

// set handles SET key value [EX seconds | PX milliseconds] [NX]. A write
// without an expiry gets DefaultTTL; XX, KEEPTTL and GET are not supported.
func (s *session) set(args []string) []byte {
	key, value := args[0], args[1]
	ttl := int64(DefaultTTL) * 1000 // milliseconds
	nx := false
	// unit is the expiry option seen, EX or PX, and expire its last value. One
	// may repeat (the last wins); mixing the two is a syntax error, and the
	// value is read once every option has parsed, as Redis and Valkey do.
	unit, expire := "", ""
	for i := 2; i < len(args); i++ {
		switch opt := strings.ToUpper(args[i]); opt {
		case "NX":
			nx = true
		case "EX", "PX":
			if i+1 >= len(args) || (unit != "" && unit != opt) {
				return resp.AppendError(nil, "ERR syntax error")
			}
			unit, expire = opt, args[i+1]
			i++
		default:
			return resp.AppendError(nil, "ERR syntax error")
		}
	}
	if unit != "" {
		perUnit := int64(1000)
		if unit == "PX" { // kept in milliseconds: rounded up to seconds, a PX 100 key lived a second (#10)
			perUnit = 1
		}
		var bad []byte
		if ttl, bad = expiryArg(expire, "set", perUnit); bad != nil {
			return bad
		}
	}
	ttl = s.userTTL(ttl)
	if !nx {
		return s.write(key, value, ttl)
	}
	// NX is decided by the primary; replicas only hear about it if it won.
	q, rep := s.stampedPair(append([]string{"SET", key, value}, append(replica.Expiry(ttl), "NX")...), replica.SetCommand(key, value, ttl))
	v, err := s.w().Query(q...)
	if err != nil {
		return errMsg(err)
	}
	if v == nil {
		return s.null()
	}
	s.w().Replicate(resp.NewCommand(rep...))
	s.srv.bytes.Add(int64(len(value)))
	return replyOK
}

// stampedPair stamps a write the primary runs itself and the form its
// replicas get, with one stamp for both; without stamps they pass through.
func (s *session) stampedPair(local, remote []string) ([]string, []string) {
	on, primary := s.srv.store.Stamps()
	if !on {
		return local, remote
	}
	n := strconv.FormatUint(s.srv.clock.next(), 10)
	remote = append([]string{"STAMPED", n}, remote...)
	if primary {
		local = append([]string{"STAMPED", n}, local...)
	}
	return local, remote
}

func (s *session) setex(args []string) []byte {
	ttl, bad := expiryArg(args[1], "setex", 1000)
	if bad != nil {
		return bad
	}
	return s.write(args[0], args[2], s.userTTL(ttl))
}

// expiryArg reads an expiry in milliseconds, given perUnit of them to the
// argument's unit, as Valkey does: a word, or a number past an int64, is not
// an integer; 0 and below, or more milliseconds than an int64 holds, are an
// invalid expire time.
func expiryArg(arg, cmd string, perUnit int64) (int64, []byte) {
	n, err := strconv.ParseInt(arg, 10, 64)
	if err != nil {
		return 0, resp.AppendError(nil, "ERR value is not an integer or out of range")
	}
	if n <= 0 || n > math.MaxInt64/perUnit {
		return 0, resp.AppendError(nil, "ERR invalid expire time in '"+cmd+"' command")
	}
	return n * perUnit, nil
}

// userTTL caps what a user with prefix rights may ask for, in milliseconds:
// with eviction ordered by expiry, a key living for years would outlast
// everyone else's in the store and push theirs out first.
func (s *session) userTTL(ms int64) int64 {
	if s.who.limited() && ms > DefaultTTL*1000 {
		return DefaultTTL * 1000
	}
	return ms
}

func (s *session) write(key, value string, ttl int64) []byte {
	if err := s.w().Set(key, []byte(value), ttl); err != nil {
		return errMsg(err)
	}
	s.srv.bytes.Add(int64(len(value)))
	return replyOK
}

// null is the protocol's null reply.
func (s *session) null() []byte {
	if s.proto == 3 {
		return []byte("_\r\n")
	}
	return resp.AppendNull(nil)
}

func (s *session) get(args []string) []byte {
	v, err := s.srv.store.Get(args[0])
	if errors.Is(err, storage.ErrNotFound) {
		return s.null()
	}
	if err != nil {
		return errMsg(err)
	}
	s.srv.bytes.Add(int64(len(v)))
	return resp.AppendBulk(nil, v)
}

// getdel reads and removes a key in one step on the primary, then tells
// the replicas to drop it.
func (s *session) getdel(args []string) []byte {
	q, rep := s.stampedPair([]string{"GETDEL", args[0]}, []string{"DEL", args[0]})
	v, err := s.w().Query(q...)
	if err != nil {
		return errMsg(err)
	}
	if v == nil {
		return s.null()
	}
	s.w().Replicate(resp.NewCommand(rep...))
	b, _ := v.([]byte)
	s.srv.bytes.Add(int64(len(b)))
	return resp.AppendBulk(nil, b)
}

func (s *session) mget(args []string) []byte {
	return s.query(append([]string{"MGET"}, args...))
}

// del removes keys, each through its owner: the keys of one DEL may belong
// to several nodes, so they are grouped and the counts added up.
func (s *session) del(args []string) []byte {
	if s.forwarded || !s.srv.cfg.Ownership {
		return integer(s.w().Delete(args...))
	}
	byOwner := map[string][]string{}
	for _, k := range args {
		owner := s.srv.ownerOf(k)
		byOwner[owner] = append(byOwner[owner], k)
	}
	var total int64
	for owner, keys := range byOwner {
		if owner != "" {
			v, err := s.srv.forward(owner, append([]string{"DEL"}, keys...))
			if se, ok := errors.AsType[*resp.ServerError](err); ok {
				return resp.AppendError(nil, se.Msg)
			}
			if err == nil {
				n, _ := v.(int64)
				total += n
				s.srv.forwarded.Add(1)
				continue
			}
			s.srv.fallbacks.Add(1)
		}
		n, err := s.w().Delete(keys...)
		if err != nil {
			return errMsg(err)
		}
		total += n
	}
	return resp.AppendInt(nil, total)
}

// zadd handles ZADD key score member [score member ...], plain form only,
// and refreshes the set's TTL so it expires like everything else.
func (s *session) zadd(args []string) []byte {
	if len(args)%2 != 1 {
		return resp.AppendError(nil, "ERR syntax error")
	}
	for i := 1; i < len(args); i += 2 {
		if f, err := strconv.ParseFloat(args[i], 64); err != nil || math.IsNaN(f) { // NaN has no place in an order
			return resp.AppendError(nil, "ERR value is not a valid float")
		}
	}
	out, err := s.w().Mutate(resp.NewCommand(append([]string{"ZADD"}, args...)...), ttlCommand(args[0]))
	if err != nil {
		return errMsg(err)
	}
	return resp.AppendValue(nil, out[0])
}

// query passes a read-only command through to the primary. The command name
// is args[0] when called directly by dispatch. SCAN, TYPE and DBSIZE go
// through here too, reading the local primary like GET; the cursor SCAN
// hands back is the store's own, opaque to us. KEYS stays unsupported: it
// has no cursor and is O(n) on a real store.
func (s *session) query(args []string) []byte {
	v, err := s.w().Query(args...)
	if err != nil {
		return errMsg(err)
	}
	return resp.AppendValue(nil, v)
}

// mutate passes a write through to the primary and replicates it.
func (s *session) mutate(args []string) []byte {
	out, err := s.w().Mutate(resp.NewCommand(args...))
	if err != nil {
		return errMsg(err)
	}
	return resp.AppendValue(nil, out[0])
}

// expire handles EXPIRE key seconds [NX|XX|GT|LT]. Seconds must be
// positive: keys are removed with DEL, not by expiring them into the past.
func (s *session) expire(args []string) []byte {
	ms, bad := expiryArg(args[1], "expire", 1000)
	if bad != nil {
		return bad
	}
	args[1] = strconv.FormatInt(s.userTTL(ms)/1000, 10)
	if len(args) == 3 {
		switch strings.ToUpper(args[2]) {
		case "NX", "XX", "GT", "LT":
		default:
			return resp.AppendError(nil, "ERR Unsupported option "+args[2])
		}
	}
	return s.mutate(append([]string{"EXPIRE"}, args...))
}

func (s *session) exists(args []string) []byte {
	return integer(s.srv.store.Exists(args...))
}

func (s *session) ttl(args []string) []byte {
	return integer(s.srv.store.TTL(args[0]))
}

func integer(n int64, err error) []byte {
	if err != nil {
		return errMsg(err)
	}
	return resp.AppendInt(nil, n)
}
