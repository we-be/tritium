package server

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/we-be/tritium/internal/config"
	"github.com/we-be/tritium/internal/memstore"
	"github.com/we-be/tritium/internal/resp"
	"github.com/we-be/tritium/internal/resptest"
	"github.com/we-be/tritium/pkg/storage"
	"github.com/we-be/tritium/pkg/tritium"
)

// testPeerPW is the peer password every clustered test config in this
// package shares, so nodes started separately can still AUTH as peers.
const testPeerPW = "peer-test-pw"

func startNode(t *testing.T, cfg config.Config) *Server {
	t.Helper()
	if cfg.StoreAddr == "" {
		cfg.StoreAddr = resptest.Addr(t)
	}
	cfg.ListenAddr, cfg.PoolSize, cfg.Ownership = "127.0.0.1:0", 2, true
	if cfg.PeerPassword == "" {
		cfg.PeerPassword = testPeerPW
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(cfg.ListenAddr); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Stop() })
	if cfg.JoinAddr != "" {
		if err := s.Join(cfg.JoinAddr); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

// raw is a bare RESP connection for poking at the protocol directly.
type raw struct {
	t    *testing.T
	conn net.Conn
	r    *resp.Reader
}

func dial(t *testing.T, s *Server) raw {
	t.Helper()
	conn, err := net.Dial("tcp", s.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return raw{t, conn, resp.NewReader(conn)}
}

func (c raw) do(args ...string) (any, error) {
	return resp.NewCommand(args...).Do(c.conn, c.r)
}

func (c raw) want(want any, args ...string) {
	c.t.Helper()
	got, err := c.do(args...)
	if err != nil {
		c.t.Fatalf("%v: %v", args, err)
	}
	if gb, ok := got.([]byte); ok {
		got = string(gb)
	}
	if got != want {
		c.t.Fatalf("%v: got %#v, want %#v", args, got, want)
	}
}

func (c raw) wantErr(prefix string, args ...string) {
	c.t.Helper()
	_, err := c.do(args...)
	var se *resp.ServerError
	if !errors.As(err, &se) || !strings.HasPrefix(se.Msg, prefix) {
		c.t.Fatalf("%v: got %v, want error starting %q", args, err, prefix)
	}
}

// The sorted-set commands refuse a string key with WRONGTYPE, as Valkey does:
// they once read it as an empty set, and ZREMRANGEBYSCORE then deleted it (#12).
func TestZSetWrongType(t *testing.T) {
	c := dial(t, startNode(t, config.Config{}))
	c.want("OK", "SET", "zwt:str", "v", "EX", "100")
	for _, cmd := range [][]string{
		{"ZADD", "zwt:str", "1", "m"},
		{"ZCARD", "zwt:str"},
		{"ZREM", "zwt:str", "m"},
		{"ZRANGEBYSCORE", "zwt:str", "-inf", "+inf"},
		{"ZREMRANGEBYSCORE", "zwt:str", "0", "1"},
	} {
		c.wantErr("WRONGTYPE", cmd...)
	}
	c.want("v", "GET", "zwt:str")
	c.want(int64(0), "ZCARD", "zwt:missing")
	c.want(int64(0), "ZREM", "zwt:missing", "m")
}

// A TTL past the 292 years a time.Duration holds once wrapped into the past
// and the key vanished at once (#8). Valkey keeps it, and refuses an expiry
// whose Unix milliseconds overflow an int64.
func TestLongTTL(t *testing.T) {
	c := dial(t, startNode(t, config.Config{}))
	c.want("OK", "SET", "ttl:a", "v", "EX", "10000000000")
	c.want("OK", "SETEX", "ttl:b", "10000000000", "v")
	c.want("OK", "SET", "ttl:c", "v", "EX", "60")
	c.want(int64(1), "EXPIRE", "ttl:c", "10000000000")
	for _, k := range []string{"ttl:a", "ttl:b", "ttl:c"} {
		c.want("v", "GET", k)
		if ttl, err := c.do("TTL", k); err != nil || ttl.(int64) < 9999999990 || ttl.(int64) > 10000000000 {
			t.Fatalf("TTL %s: %v, %v", k, ttl, err)
		}
	}
	c.wantErr("ERR invalid expire time", "SET", "ttl:d", "v", "EX", "9223372036854775807")
	c.wantErr("ERR invalid expire time in 'setex'", "SETEX", "ttl:d", "9223372036854775807", "v")
	c.wantErr("ERR invalid expire time in 'expire'", "EXPIRE", "ttl:c", "9223372036854775807")
	c.want("v", "GET", "ttl:c")
	c.want(int64(0), "EXISTS", "ttl:d")
}

// An expiry that is not a number, or does not fit in an int64, is "not an
// integer" as in Valkey; "invalid expire time" is for 0 and below (#9).
func TestExpiryNotANumber(t *testing.T) {
	c := dial(t, startNode(t, config.Config{}))
	c.want("OK", "SET", "exn:k", "v", "EX", "60")
	for _, cmd := range [][]string{
		{"SET", "exn:a", "v", "EX", "abc"},
		{"SET", "exn:a", "v", "PX", "abc"},
		{"SET", "exn:a", "v", "EX", "99999999999999999999"},
		{"SETEX", "exn:a", "abc", "v"},
		{"SETEX", "exn:a", "99999999999999999999", "v"},
		{"EXPIRE", "exn:k", "abc"},
		{"EXPIRE", "exn:k", "99999999999999999999"},
	} {
		c.wantErr("ERR value is not an integer or out of range", cmd...)
	}
	c.wantErr("ERR invalid expire time in 'set' command", "SET", "exn:a", "v", "EX", "0")
	c.wantErr("ERR invalid expire time in 'set' command", "SET", "exn:a", "v", "EX", "-1")
	c.wantErr("ERR invalid expire time in 'setex' command", "SETEX", "exn:a", "0", "v")
	c.want("v", "GET", "exn:k")
}

// ZRANGEBYSCORE WITHSCORES writes a score as Valkey does: inf, not +Inf, and
// 1e+20 and 1e-7 in exponent form (#11).
func TestScoreFormat(t *testing.T) {
	c := dial(t, startNode(t, config.Config{}))
	for i, tc := range []struct{ in, want string }{
		{"inf", "inf"}, {"-inf", "-inf"}, {"+inf", "inf"}, {"-0", "0"},
		{"1e-7", "1e-7"}, {"1e20", "1e+20"}, {"1.5", "1.5"}, {"123456789012345678", "123456789012345680"},
	} {
		k := "score:" + strconv.Itoa(i)
		c.want(int64(1), "ZADD", k, tc.in, "m")
		if v, err := c.do("ZRANGEBYSCORE", k, "-inf", "+inf", "WITHSCORES"); err != nil || !reflect.DeepEqual(v, []any{[]byte("m"), []byte(tc.want)}) {
			t.Errorf("score %s: %q, %v; want %s", tc.in, v, err, tc.want)
		}
	}
}

// A PX expiry is kept in milliseconds: rounded up to whole seconds, a PX 100
// key lived a full second and TTL answered 1 (#10). The NX form too.
func TestPXMilliseconds(t *testing.T) {
	c := dial(t, startNode(t, config.Config{}))
	c.want("OK", "SET", "px:k", "v", "PX", "100")
	c.want("OK", "SET", "px:nx", "v", "PX", "100", "NX")
	c.want("OK", "SET", "px:long", "v", "PX", "1500")
	c.want(int64(0), "TTL", "px:k")
	time.Sleep(300 * time.Millisecond)
	c.want(int64(-2), "TTL", "px:k")
	c.want(nil, "GET", "px:k")
	c.want(int64(0), "EXISTS", "px:k", "px:nx")
	c.want("v", "GET", "px:long")
}

// Replies #13 found worded or shaped unlike Valkey's, each checked against
// Valkey 9.2.1.
func TestValkeyReplies(t *testing.T) {
	c := dial(t, startNode(t, config.Config{}))
	c.want(int64(1), "ZADD", "vr:z", "0x10", "m")
	c.wantErr("ERR value is not a valid float", "ZADD", "vr:z", "1e400", "m")
	if v, err := c.do("ZRANGEBYSCORE", "vr:z", "0xf", "1e400", "WITHSCORES"); err != nil || !reflect.DeepEqual(v, []any{[]byte("m"), []byte("16")}) {
		t.Fatalf("ZRANGEBYSCORE with hex and out-of-range bounds: %q, %v", v, err)
	}
	c.want("OK", "SET", "vr:k", "v", "EX", "100")
	c.wantErr("ERR NX and XX, GT or LT options at the same time are not compatible", "EXPIRE", "vr:k", "500", "NX", "XX")
	c.wantErr("ERR NX and XX, GT or LT options at the same time are not compatible", "EXPIRE", "vr:k", "500", "NX", "GT")
	c.wantErr("ERR GT and LT options at the same time are not compatible", "EXPIRE", "vr:k", "500", "GT", "LT")
	c.wantErr("ERR Unsupported option FOO", "EXPIRE", "vr:k", "500", "FOO")
	c.want(int64(1), "EXPIRE", "vr:k", "500", "XX", "GT")
	c.want(int64(0), "EXPIRE", "vr:k", "400", "XX", "GT")
	c.want(int64(0), "EXPIRE", "vr:k", "500", "NX", "NX")
	c.wantErr("ERR unknown type name 'nosuch'", "SCAN", "0", "TYPE", "nosuch")
	if v, err := c.do("SCAN", "0", "TYPE", "HASH"); err != nil || len(v.([]any)[1].([]any)) != 0 {
		t.Fatalf("SCAN TYPE HASH: %v, %v", v, err)
	}
	c.wantErr("ERR syntax error", "SCAN", "0", "COUNT", "0")
	c.wantErr("ERR syntax error", "SCAN", "0", "COUNT", "-1")
	c.wantErr("ERR value is not an integer or out of range", "SCAN", "0", "COUNT", "abc")
	c.wantErr("ERR value is not an integer or out of range", "SELECT", "abc")
	c.wantErr("ERR DB index is out of range", "SELECT", "1")
	c.wantErr("ERR Protocol version is not an integer or out of range", "HELLO", "abc")
	c.wantErr("NOPROTO", "HELLO", "1")
	c.want("OK", "CLIENT", "SETNAME", "named")
	c.want("OK", "CLIENT", "SETNAME", "")
	c.want(nil, "CLIENT", "GETNAME")
	v, err := c.do("HELLO", "2")
	if err != nil {
		t.Fatal(err)
	}
	if hello := v.([]any); len(hello) != 14 || string(hello[12].([]byte)) != "modules" || len(hello[13].([]any)) != 0 {
		t.Fatalf("HELLO: %q", hello)
	}
}

func TestCommands(t *testing.T) {
	s := startNode(t, config.Config{})
	c := dial(t, s)

	c.want("PONG", "PING")
	c.want("hi", "PING", "hi")
	c.want("OK", "SET", "cmd:k", "v", "EX", "60")
	c.want("v", "GET", "cmd:k")
	if ttl, err := c.do("TTL", "cmd:k"); err != nil || ttl.(int64) <= 0 || ttl.(int64) > 60 {
		t.Fatalf("TTL: %v, %v", ttl, err)
	}
	c.want(int64(0), "EXPIRE", "cmd:k", "30", "GT")
	c.want(int64(1), "EXPIRE", "cmd:k", "90", "GT")
	if ttl, err := c.do("TTL", "cmd:k"); err != nil || ttl.(int64) <= 60 {
		t.Fatalf("TTL after EXPIRE GT: %v, %v", ttl, err)
	}
	c.wantErr("ERR invalid expire time", "EXPIRE", "cmd:k", "0")
	c.want("OK", "SET", "cmd:k2", "v2", "px", "1500")
	c.want("OK", "SETEX", "cmd:k3", "30", "v3")
	c.want(nil, "SET", "cmd:k", "other", "NX")
	c.want("OK", "SET", "cmd:nx", "first", "NX", "EX", "60")
	c.want(int64(3), "EXISTS", "cmd:k", "cmd:k2", "cmd:k3", "cmd:missing")
	if v, err := c.do("MGET", "cmd:k", "cmd:missing"); err != nil || !reflect.DeepEqual(v, []any{[]byte("v"), nil}) {
		t.Fatalf("MGET: %#v, %v", v, err)
	}
	c.want("first", "GETDEL", "cmd:nx")
	c.want(nil, "GETDEL", "cmd:nx")
	c.want(int64(3), "DEL", "cmd:k", "cmd:k2", "cmd:k3")
	c.want(nil, "GET", "cmd:k")

	c.want(int64(2), "ZADD", "cmd:z", "2", "b", "1", "a")
	c.want(int64(0), "ZADD", "cmd:z", "3", "b")
	c.wantErr("ERR", "ZADD", "cmd:z", "x", "a")
	if v, err := c.do("ZRANGEBYSCORE", "cmd:z", "(1", "+inf", "WITHSCORES", "LIMIT", "0", "10"); err != nil || !reflect.DeepEqual(v, []any{[]byte("b"), []byte("3")}) {
		t.Fatalf("ZRANGEBYSCORE: %#v, %v", v, err)
	}
	// A negative LIMIT offset is an empty page; in the store it once indexed a slice and took the node down.
	if v, err := c.do("ZRANGEBYSCORE", "cmd:z", "-inf", "+inf", "LIMIT", "-1", "10"); err != nil || !reflect.DeepEqual(v, []any{}) {
		t.Fatalf("ZRANGEBYSCORE with a negative offset: %#v, %v", v, err)
	}
	c.wantErr("ERR", "ZRANGEBYSCORE", "cmd:z", "-inf", "+inf", "LIMIT", "x", "10")
	if ttl, err := c.do("TTL", "cmd:z"); err != nil || ttl.(int64) <= 0 {
		t.Fatalf("sorted set did not get a TTL: %v, %v", ttl, err)
	}
	c.want(int64(2), "ZCARD", "cmd:z")
	c.want(int64(1), "ZREM", "cmd:z", "a")
	c.want(int64(1), "ZREMRANGEBYSCORE", "cmd:z", "-inf", "+inf")
	c.want(int64(0), "ZCARD", "cmd:z")
	c.want("OK", "CLIENT", "SETNAME", "test")
	c.want("OK", "SELECT", "0")
	c.wantErr("ERR DB index", "SELECT", "1")
	c.wantErr("ERR unknown command", "FLUSHALL")
	c.wantErr("ERR wrong number of arguments for 'get'", "GET")
	c.wantErr("ERR syntax error", "SET", "cmd:k", "v", "XX")
	c.wantErr("ERR AUTH <password> called without", "AUTH", "x")
	if info, err := c.do("INFO", "tritium"); err != nil || !strings.Contains(string(info.([]byte)), "node_id:node-") {
		t.Fatalf("INFO tritium: %q, %v", info, err)
	}
	if st := s.Stats(); st.ActiveConnections != 1 || st.BytesTransferred != 16 { // v, v, v2, v3, first (nx), first (getdel)
		t.Fatalf("stats: %+v", st)
	}
}

func TestAuth(t *testing.T) {
	s := startNode(t, config.Config{Password: "s3cret", PeerPassword: "peer-s3cret"})
	c := dial(t, s)

	c.wantErr("NOAUTH", "GET", "auth:k")
	c.wantErr("WRONGPASS", "AUTH", "wrong")
	c.wantErr("WRONGPASS", "AUTH", "admin", "s3cret")
	c.wantErr("WRONGPASS", "AUTH", "peer", "s3cret")
	c.want("OK", "AUTH", "s3cret")
	c.want("PONG", "PING")

	// A client may read the view but not change membership; a peer may do both.
	self := s.cluster.localJSON()
	if _, err := c.do("TRITIUM.NODES"); err != nil {
		t.Fatalf("client TRITIUM.NODES: %v", err)
	}
	c.wantErr("NOPERM", "TRITIUM.GOSSIP", self)
	c.want("OK", "AUTH", "peer", "peer-s3cret")
	if _, err := c.do("TRITIUM.GOSSIP", self); err != nil {
		t.Fatalf("peer TRITIUM.GOSSIP: %v", err)
	}

	h := dial(t, s)
	h.wantErr("NOPROTO", "HELLO", "4")
	h.wantErr("NOAUTH", "HELLO", "2")
	h.wantErr("NOAUTH", "HELLO", "2", "SETNAME", "early")
	if v, err := h.do("HELLO", "2", "AUTH", "default", "s3cret", "SETNAME", "x"); err != nil || len(v.([]any)) != 14 {
		t.Fatalf("HELLO with AUTH: %v, %v", v, err)
	}
	h.want("x", "CLIENT", "GETNAME")
	h.want("PONG", "PING")
}

// HELLO 3 switches the connection to RESP3: a map reply and "_" nulls.
func TestRESP3(t *testing.T) {
	s := startNode(t, config.Config{})
	c := dial(t, s)
	if _, err := resp.NewCommand("HELLO", "3").WriteTo(c.conn); err != nil {
		t.Fatal(err)
	}
	if _, err := resp.NewCommand("GET", "resp3:missing").WriteTo(c.conn); err != nil {
		t.Fatal(err)
	}
	// Both replies may arrive in one read or two.
	c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var got string
	for buf := make([]byte, 512); !strings.HasSuffix(got, "_\r\n"); {
		n, err := c.conn.Read(buf)
		if err != nil {
			t.Fatalf("after %q: %v", got, err)
		}
		got += string(buf[:n])
	}
	if !strings.HasPrefix(got, "%7\r\n$6\r\nserver\r\n$7\r\ntritium\r\n") {
		t.Fatalf("RESP3 replies: %q", got)
	}
}

// Two nodes with client and peer passwords: join, announce and gossip all
// run as the peer user, and a write through one lands in the other's store.
func TestJoinReplicates(t *testing.T) {
	seed := startNode(t, config.Config{Password: "pw", PeerPassword: "peer-pw"})
	peer := startNode(t, config.Config{Password: "pw", PeerPassword: "peer-pw", JoinAddr: seed.Addr()})
	if seed.cluster.local.StoreAddr != peer.cluster.local.StoreAddr { // a shared store (TRITIUM_RESP_ADDR) is never attached
		waitFor(t, "the seed to replicate to the peer's node, never its store", func() bool { // attach follows the announce it raced
			r := seed.store.Replicas()
			return len(r) == 1 && r[0] == peer.Addr()
		})
	}
	c0 := dial(t, seed)
	c0.want("OK", "AUTH", "pw")
	c0.wantErr("NOPERM", "TRITIUM.REPLICATE", "SETEX", "x", "1", "y") // clients cannot inject writes

	if n := len(seed.Nodes()); n != 2 {
		t.Fatalf("seed sees %d nodes, want 2", n)
	}
	if n := len(peer.Nodes()); n != 2 {
		t.Fatalf("peer sees %d nodes, want 2", n)
	}
	client, err := tritium.NewClient(&tritium.ClientOptions{Address: peer.Addr(), Password: "pw"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Set("join:k", []byte("v"), nil); err != nil {
		t.Fatal(err)
	}
	if v, err := seed.store.Get("join:k"); err != nil || string(v) != "v" {
		t.Fatalf("write did not reach the seed's store: %q, %v", v, err)
	}
	if _, err := client.Do("ZADD", "join:z", "1", "a"); err != nil {
		t.Fatal(err)
	}
	if n, err := seed.store.Query("ZCARD", "join:z"); err != nil || n != int64(1) {
		t.Fatalf("sorted-set write did not reach the seed's store: %v, %v", n, err)
	}
}

// Mutual TLS between nodes and from a client, with a plaintext client refused.
func TestTLS(t *testing.T) {
	certFile, keyFile, pool := selfSigned(t)
	cfg := config.Config{TLSCert: certFile, TLSKey: keyFile, TLSCA: certFile, TLSClientAuth: true}
	seed := startNode(t, cfg)
	cfg.JoinAddr = seed.Addr()
	peer := startNode(t, cfg)
	if n := len(peer.Nodes()); n != 2 {
		t.Fatalf("peer sees %d nodes over TLS, want 2", n)
	}

	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	client, err := tritium.NewClient(&tritium.ClientOptions{
		Address: seed.Addr(),
		TLS:     &tls.Config{RootCAs: pool, Certificates: []tls.Certificate{cert}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Ping(); err != nil {
		t.Fatal(err)
	}
	// TLS 1.3 clients only learn of a rejected certificate on their first read.
	noCert, err := tritium.NewClient(&tritium.ClientOptions{Address: seed.Addr(), TLS: &tls.Config{RootCAs: pool}})
	if err == nil {
		err = noCert.Ping()
	}
	if err == nil {
		t.Fatal("client without a certificate was accepted under TLS_CLIENT_AUTH")
	}
	plain := dial(t, seed)
	if _, err := plain.do("PING"); err == nil {
		t.Fatal("plaintext client was accepted on a TLS listener")
	}
}

// A node reaches a TLS store under SECURE_STORE_TLS, verified against
// SECURE_STORE_CA; a store under a CA the node does not trust is refused.
func TestStoreTLS(t *testing.T) {
	certFile, keyFile, _ := selfSigned(t)
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}})
	if err != nil {
		t.Fatal(err)
	}
	st := memstore.New(memstore.Options{})
	go st.Serve(ln)
	t.Cleanup(func() { ln.Close(); st.Close() })

	cfg := config.Config{StoreAddr: ln.Addr().String(), StoreTLS: true, StoreCA: certFile, PoolSize: 1, PeerPassword: testPeerPW}
	s, err := New(cfg)
	if err == nil {
		err = s.Start("127.0.0.1:0")
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Stop() })
	dial(t, s).want("OK", "SET", "tls:k", "v")

	cfg.StoreCA, _, _ = selfSigned(t) // a different CA
	bad, err := New(cfg)
	if err == nil {
		err = bad.Start("127.0.0.1:0")
	}
	if err == nil {
		t.Cleanup(func() { bad.Stop() })
		if _, err = dial(t, bad).do("SET", "tls:k", "v"); err == nil {
			t.Fatal("a store under a CA the node does not trust was written through")
		}
	}
}

// selfSigned writes a certificate that is its own CA, valid for 127.0.0.1,
// usable for both server and client auth.
func selfSigned(t *testing.T) (certFile, keyFile string, pool *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "tritium-test"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	pool = x509.NewCertPool()
	pool.AppendCertsFromPEM(certPEM)
	return certFile, keyFile, pool
}

// A node whose seed is down keeps trying, and joins when the seed comes up.
func TestRejoinsSeed(t *testing.T) {
	defer func(d time.Duration) { rejoinInterval = d }(rejoinInterval)
	rejoinInterval = 100 * time.Millisecond
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	seedAddr := ln.Addr().String()
	ln.Close() // reserved for the seed, which is not up yet

	late, err := New(config.Config{StoreAddr: resptest.Addr(t), PoolSize: 2, JoinAddr: seedAddr, PeerPassword: testPeerPW})
	if err != nil {
		t.Fatal(err)
	}
	if err := late.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { late.Stop() })
	time.Sleep(3 * rejoinInterval)
	if n := len(late.Nodes()); n != 1 {
		t.Fatalf("saw %d nodes before the seed existed", n)
	}

	seed, err := New(config.Config{StoreAddr: resptest.Addr(t), PoolSize: 2, PeerPassword: testPeerPW})
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.Start(seedAddr); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { seed.Stop() })
	deadline := time.Now().Add(5 * time.Second)
	for len(late.Nodes()) != 2 || len(seed.Nodes()) != 2 {
		if time.Now().After(deadline) {
			t.Fatalf("no rejoin: late sees %d, seed sees %d", len(late.Nodes()), len(seed.Nodes()))
		}
		time.Sleep(rejoinInterval)
	}
}

// hurry shrinks the cluster's clocks for one test.
func hurry(t *testing.T) {
	saved := []time.Duration{gossipInterval, healthInterval, degradedAfter, downAfter, evictAfter, rejoinInterval}
	t.Cleanup(func() {
		gossipInterval, healthInterval, degradedAfter, downAfter, evictAfter, rejoinInterval = saved[0], saved[1], saved[2], saved[3], saved[4], saved[5]
	})
	gossipInterval, healthInterval, degradedAfter, downAfter, evictAfter, rejoinInterval =
		100*time.Millisecond, 100*time.Millisecond, 200*time.Millisecond, 300*time.Millisecond, 10*time.Second, 100*time.Millisecond
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for " + what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Two nodes whose stores both say 127.0.0.1, or both embedded, have two stores, not one.
func TestPrivateStoresAreNotShared(t *testing.T) {
	for addr, want := range map[string]bool{"127.0.0.1:6380": true, "localhost:6380": true, "[::1]:6380": true, "embedded": true, "bazzite.local:6380": false, "10.0.0.4:6380": false} {
		if private(addr) != want {
			t.Fatalf("private(%q) = %v", addr, !want)
		}
	}
}

// A node with no store address runs its own: writes replicate between two
// such nodes, and INFO shows the store as embedded with its key count.
func TestEmbeddedStore(t *testing.T) {
	seed, err := New(config.Config{ListenAddr: "127.0.0.1:0", PoolSize: 2, StoreMaxMemory: 1 << 20, PeerPassword: testPeerPW})
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.Start(seed.cfg.ListenAddr); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { seed.Stop() })
	peer, err := New(config.Config{ListenAddr: "127.0.0.1:0", PoolSize: 2, JoinAddr: seed.Addr(), PeerPassword: testPeerPW})
	if err != nil {
		t.Fatal(err)
	}
	if err := peer.Start(peer.cfg.ListenAddr); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peer.Stop() })
	if err := peer.Join(seed.Addr()); err != nil {
		t.Fatal(err)
	}
	dial(t, seed).want("OK", "SET", "k", "v", "EX", "60")
	dial(t, peer).want("v", "GET", "k")
	info, err := dial(t, seed).do("INFO", "store")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"store_addr:embedded", "store_status:ok", "store_keys:", "store_maxmemory:1048576"} {
		if !strings.Contains(string(info.([]byte)), want) {
			t.Fatalf("INFO lacks %q:\n%s", want, info)
		}
	}
}

// A peer that was down comes back with an empty store and is brought up to
// date: what was written while it was away is copied over on attach.
func TestResyncAfterOutage(t *testing.T) {
	hurry(t)
	seed := startNode(t, config.Config{})
	peer := startNode(t, config.Config{JoinAddr: seed.Addr()})
	peerAddr, peerID := peer.Addr(), peer.cluster.local.ID
	c := dial(t, seed)
	c.want("OK", "SET", "sync:before", "v1", "EX", "60")
	c.want(int64(1), "ZADD", "sync:z", "1", "a")

	peer.Stop()
	waitFor(t, "the seed to see the peer down", func() bool {
		n, ok := seed.Nodes()[peerID]
		return ok && n.State == storage.NodeStateDown
	})
	c.want("OK", "SET", "sync:during", "v2", "EX", "60") // the peer misses this

	cfg := config.Config{StoreAddr: resptest.Addr(t), ListenAddr: peerAddr, PoolSize: 2, JoinAddr: seed.Addr(), PeerPassword: testPeerPW}
	back, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := back.Start(peerAddr); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { back.Stop() })
	if err := back.Join(seed.Addr()); err != nil {
		t.Fatal(err)
	}
	bc := dial(t, back)
	waitFor(t, "the resync to land", func() bool { // keys arrive in scan order: wait for all of them
		n, _ := bc.do("EXISTS", "sync:before", "sync:during", "sync:z")
		return n == int64(3)
	})
	bc.want("v1", "GET", "sync:before")
	bc.want("v2", "GET", "sync:during")
	bc.want(int64(1), "ZCARD", "sync:z")
	if ttl, _ := bc.do("TTL", "sync:during"); ttl.(int64) <= 0 || ttl.(int64) > 60 {
		t.Fatalf("resynced key lost its TTL: %v", ttl)
	}
}

// A peer that restarts with an empty store faster than it can read as down
// still gets what it missed: its new Started marks it a fresh incarnation.
func TestQuickRestartResyncs(t *testing.T) {
	hurry(t)
	seed := startNode(t, config.Config{})
	peer := startNode(t, config.Config{JoinAddr: seed.Addr()})
	peerAddr := peer.Addr()
	c := dial(t, seed)
	c.want("OK", "SET", "quick:before", "v1", "EX", "60")
	peer.Stop()
	c.want("OK", "SET", "quick:during", "v2", "EX", "60") // the peer misses this, and is back before downAfter
	back, err := New(config.Config{StoreAddr: resptest.Addr(t), ListenAddr: peerAddr, PoolSize: 2, JoinAddr: seed.Addr(), PeerPassword: testPeerPW})
	if err != nil {
		t.Fatal(err)
	}
	if err := back.Start(peerAddr); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { back.Stop() })
	if err := back.Join(seed.Addr()); err != nil {
		t.Fatal(err)
	}
	bc := dial(t, back)
	waitFor(t, "the quick restart to be resynced", func() bool {
		n, _ := bc.do("EXISTS", "quick:before", "quick:during")
		return n == int64(2)
	})
}

// A peer that was forgotten during an outage and restarts on the store it
// had still reads as a fresh incarnation: what it holds is stale and the
// survivor's copy wins.
func TestRestartAfterEvictionIsOverwritten(t *testing.T) {
	hurry(t)
	evictAfter = 400 * time.Millisecond
	seed := startNode(t, config.Config{})
	peer := startNode(t, config.Config{JoinAddr: seed.Addr()})
	if seed.cluster.local.StoreAddr == peer.cluster.local.StoreAddr {
		t.Skip("a shared store cannot diverge")
	}
	peerAddr, peerStore, peerID := peer.Addr(), peer.cluster.local.StoreAddr, peer.cluster.local.ID
	c := dial(t, seed)
	c.want("OK", "SET", "evict:k", "old", "EX", "60")
	waitFor(t, "the write to replicate", func() bool {
		v, _ := dial(t, peer).do("GET", "evict:k")
		return string(v.([]byte)) == "old"
	})
	peer.Stop()
	waitFor(t, "the seed to forget the peer", func() bool {
		_, ok := seed.Nodes()[peerID]
		return !ok
	})
	c.want("OK", "SET", "evict:k", "new", "EX", "60")

	back, err := New(config.Config{StoreAddr: peerStore, ListenAddr: peerAddr, PoolSize: 2, JoinAddr: seed.Addr(), PeerPassword: testPeerPW})
	if err != nil {
		t.Fatal(err)
	}
	if err := back.Start(peerAddr); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { back.Stop() })
	if err := back.Join(seed.Addr()); err != nil {
		t.Fatal(err)
	}
	bc := dial(t, back)
	waitFor(t, "the survivor's copy to win", func() bool {
		v, _ := bc.do("GET", "evict:k")
		return string(v.([]byte)) == "new"
	})
	c.want("new", "GET", "evict:k")
}

// A reload — the fleet's `systemctl reload`, which restarts the node and
// keeps its store — is back before its peer reads it as down, on a store
// that still holds what it had. What the peer changed meanwhile wins: an
// overwrite, a delete and a new key all reach the reloaded node, and its
// stale copy never travels back.
func TestReloadOnTheKeptStore(t *testing.T) {
	hurry(t)
	seed := startNode(t, config.Config{})
	peer := startNode(t, config.Config{JoinAddr: seed.Addr()})
	if seed.cluster.local.StoreAddr == peer.cluster.local.StoreAddr {
		t.Skip("a shared store cannot diverge")
	}
	peerAddr, peerStore := peer.Addr(), peer.cluster.local.StoreAddr
	c := dial(t, seed)
	c.want("OK", "SET", "reload:k", "old", "EX", "60")
	c.want("OK", "SET", "reload:gone", "x", "EX", "60")
	waitFor(t, "the writes to replicate", func() bool {
		n, _ := dial(t, peer).do("EXISTS", "reload:k", "reload:gone")
		return n == int64(2)
	})
	peer.Stop()
	c.want("OK", "SET", "reload:k", "new", "EX", "60")
	c.want(int64(1), "DEL", "reload:gone")
	c.want("OK", "SET", "reload:added", "y", "EX", "60")

	back, err := New(config.Config{StoreAddr: peerStore, ListenAddr: peerAddr, PoolSize: 2, JoinAddr: seed.Addr(), PeerPassword: testPeerPW})
	if err != nil {
		t.Fatal(err)
	}
	if err := back.Start(peerAddr); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { back.Stop() })
	if err := back.Join(seed.Addr()); err != nil {
		t.Fatal(err)
	}
	bc := dial(t, back)
	waitFor(t, "the reloaded node to catch up", func() bool {
		v, _ := bc.do("GET", "reload:k")
		b, _ := v.([]byte)
		n, _ := bc.do("EXISTS", "reload:gone", "reload:added")
		return string(b) == "new" && n == int64(1)
	})
	bc.want(int64(0), "EXISTS", "reload:gone")
	c.want("new", "GET", "reload:k")
	c.want(int64(0), "EXISTS", "reload:gone")
}

// A node that notices it was away — its own clock did not tick for longer
// than peers wait before writing a node off — comes back as a fresh
// incarnation: peers re-attach and overwrite what it holds.
func TestStalledNodeIsOverwritten(t *testing.T) {
	hurry(t)
	seed := startNode(t, config.Config{})
	peer := startNode(t, config.Config{JoinAddr: seed.Addr()})
	if seed.cluster.local.StoreAddr == peer.cluster.local.StoreAddr {
		t.Skip("a shared store cannot diverge")
	}
	c, pc := dial(t, seed), dial(t, peer)
	c.want("OK", "SET", "stall:k", "fresh", "EX", "60")
	waitFor(t, "the write to replicate", func() bool {
		v, _ := pc.do("GET", "stall:k")
		return string(v.([]byte)) == "fresh"
	})
	store, err := net.Dial("tcp", peer.cluster.local.StoreAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := resp.NewCommand("SET", "stall:k", "stale", "EX", "60").Do(store, resp.NewReader(store)); err != nil {
		t.Fatal(err) // straight into the peer's store: the copy it would hold after missing a write
	}
	was := peer.cluster.localCopy().Started
	peer.cluster.mu.Lock()
	peer.cluster.tick = time.Now().Add(-2 * downAfter)
	peer.cluster.mu.Unlock()
	waitFor(t, "the peer to notice its stall", func() bool { return peer.cluster.localCopy().Started.After(was) })
	waitFor(t, "the seed's copy to win", func() bool {
		v, _ := pc.do("GET", "stall:k")
		return string(v.([]byte)) == "fresh"
	})
	waitFor(t, "both to be attached again", func() bool {
		return len(seed.store.Replicas()) == 1 && len(peer.store.Replicas()) == 1
	})
}

// INFO reports the store through the node, and the cluster view carries
// each node's version and seeds.
func TestInfoStoreAndView(t *testing.T) {
	seed := startNode(t, config.Config{})
	peer := startNode(t, config.Config{JoinAddr: seed.Addr()})
	c := dial(t, seed)
	info, err := c.do("INFO", "store", "tritium")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"store_status:ok", "version:", "seeds:", "held_replicas:0"} {
		if !strings.Contains(string(info.([]byte)), want) {
			t.Fatalf("INFO lacks %q:\n%s", want, info)
		}
	}
	n, ok := seed.Nodes()[peer.cluster.local.ID]
	if !ok || n.Version == "" || !slices.Equal(n.Seeds, []string{seed.Addr()}) {
		t.Fatalf("the seed's view of the peer: %+v", n)
	}
}

// A build from a checkout reports a readable version, a release its tag.
func TestShortVersion(t *testing.T) {
	for in, want := range map[string]string{
		"v0.9.1-0.20260907003558-86af7bd77692": "v0.9.1-dev.86af7bd",
		"v0.9.0":                               "v0.9.0",
		"dev":                                  "dev",
	} {
		if got := shortVersion(in); got != want {
			t.Fatalf("shortVersion(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestScanMatchTrailingBackslash: a pattern that ends in a backslash matches a
// literal backslash there, as in Redis and Valkey.
func TestScanMatchTrailingBackslash(t *testing.T) {
	s := startNode(t, config.Config{})
	c := dial(t, s)
	key := `scan:bs:k\`
	c.want("OK", "SET", key, "v", "EX", "60")
	for cursor := "0"; ; {
		v, err := c.do("SCAN", cursor, "MATCH", key, "COUNT", "1000")
		if err != nil {
			t.Fatal(err)
		}
		page := v.([]any)
		for _, k := range page[1].([]any) {
			if string(k.([]byte)) == key {
				return
			}
		}
		if cursor = string(page[0].([]byte)); cursor == "0" {
			break
		}
	}
	t.Fatalf("SCAN MATCH %s did not return the key", key)
}

// TestScanDanglingOption: an option with no value after it is a syntax error
// in Redis and Valkey, not a word to skip.
func TestScanDanglingOption(t *testing.T) {
	s := startNode(t, config.Config{})
	c := dial(t, s)
	c.wantErr("ERR syntax error", "SCAN", "0", "MATCH")
	c.wantErr("ERR syntax error", "SCAN", "0", "MATCH", "*", "COUNT")
}

// TestZAddNaN: a score of nan is refused by Redis and Valkey, since no order
// can hold it.
func TestZAddNaN(t *testing.T) {
	s := startNode(t, config.Config{})
	c := dial(t, s)
	c.wantErr("ERR", "ZADD", "zadd:nan", "nan", "a")
	c.wantErr("ERR", "ZRANGEBYSCORE", "zadd:nan", "nan", "+inf")
	c.want(int64(2), "ZADD", "zadd:nan", "+inf", "a", "-inf", "b")
}

// TestSetExpiryOptions: EX and PX are alternatives, so SET refuses the two
// together in either order, as Redis and Valkey do; the same one twice is
// accepted and the last value wins, as is NX twice (#6).
func TestSetExpiryOptions(t *testing.T) {
	s := startNode(t, config.Config{})
	c := dial(t, s)
	c.wantErr("ERR syntax error", "SET", "setopt:a", "v", "EX", "60", "PX", "60000")
	c.wantErr("ERR syntax error", "SET", "setopt:a", "v", "px", "60000", "ex", "60")
	c.wantErr("ERR syntax error", "SET", "setopt:a", "v", "EX", "nope", "PX", "5")
	c.want(nil, "GET", "setopt:a")
	c.want("OK", "SET", "setopt:c", "v", "EX", "60", "EX", "5")
	if ttl, err := c.do("TTL", "setopt:c"); err != nil || ttl.(int64) <= 0 || ttl.(int64) > 5 {
		t.Fatalf("TTL setopt:c = %v, %v; want the last EX, 5", ttl, err)
	}
	c.want("OK", "SET", "setopt:d", "v", "NX", "NX")
	c.wantErr("ERR invalid expire time", "SET", "setopt:e", "v", "EX", "0")
}

// TestStopClosesAConnectionAcceptedMeanwhile: a connection accepted while
// Stop runs, registered only after Stop closed every one it knew, was served
// on and Stop waited for its handler for as long as the client kept it open:
// a peer's pooled connection, forever (seen as a 10-minute hang of
// TestRestartAfterEvictionIsOverwritten's cleanup).
func TestStopClosesAConnectionAcceptedMeanwhile(t *testing.T) {
	accepted, release := make(chan struct{}), make(chan struct{})
	var first sync.Once
	afterAccept = func() { first.Do(func() { close(accepted); <-release }) } // set before the accept loop starts
	s := startNode(t, config.Config{})
	t.Cleanup(func() { afterAccept = func() {} }) // runs after the Stop below has returned, the accept loop gone
	c, err := net.Dial("tcp", s.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	<-accepted
	stopped := make(chan struct{})
	go func() { s.Stop(); close(stopped) }()
	time.Sleep(50 * time.Millisecond) // Stop has closed what it knew and waits on the accept loop
	close(release)
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		c.Close() // lets the handler, and so Stop and the cleanup, finish
		<-stopped
		t.Fatal("Stop waited on a connection accepted while it ran")
	}
}
