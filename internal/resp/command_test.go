package resp

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

// slowReadCommand is ReadCommand as it was before it parsed commands
// directly: through ReadValue, then each element checked and copied. It is
// the reference the direct parser must agree with.
func slowReadCommand(r *Reader) ([]string, error) {
	v, err := r.ReadValue()
	if err != nil {
		return nil, err
	}
	arr, ok := v.([]any)
	if !ok {
		return nil, ErrInvalidCommand
	}
	args := make([]string, len(arr))
	for i, e := range arr {
		b, ok := e.([]byte)
		if !ok {
			return nil, ErrInvalidCommand
		}
		args[i] = string(b)
	}
	return args, nil
}

// session reads a stream the way every caller does, until the first error,
// which ends the connection. class is how it ended: "proto" is answered with
// a Protocol error before the close, "io" is closed without a word.
func session(read func(*Reader) ([]string, error), in []byte) (cmds [][]string, class string) {
	r := NewReader(bytes.NewReader(in))
	for {
		args, err := read(r)
		if err != nil {
			if errors.Is(err, ErrInvalidCommand) || errors.Is(err, ErrInvalidType) {
				return cmds, "proto"
			}
			return cmds, "io"
		}
		cmds = append(cmds, args)
	}
}

func checkSame(t *testing.T, in []byte) {
	t.Helper()
	want, wantClass := session(slowReadCommand, in)
	got, gotClass := session((*Reader).ReadCommand, in)
	if wantClass != gotClass || !slices.EqualFunc(want, got, slices.Equal) {
		t.Fatalf("stream %q: reference read %q then %s, ReadCommand %q then %s", in, want, wantClass, got, gotClass)
	}
}

func command(args ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	return b.String()
}

var commandSeeds = []string{
	command("SET", "key", "value", "EX", "60"), command(), command("PING") + command("GET", "k"),
	"*-1\r\n", "*0\r\n" + command("PING"), "+OK\r\n", ":1\r\n", "$3\r\nabc\r\n", "PING\r\n", "\r\n",
	"*1\r\n:1\r\n" + command("PING"), "*2\r\n:1\r\n$1\r\na\r\n" + command("PING"), "*1\r\n$-1\r\n" + command("PING"),
	"*2\r\n$-1\r\n$1\r\na\r\n", "*2\r\n:1\r\n$9\r\nab", "*1\r\n*1\r\n$1\r\na\r\n" + command("PING"),
	"*1\r\n-ERR x\r\n" + command("PING"), "*1\r\n+OK\r\n" + command("PING"), "*2\r\n%1\r\n$1\r\na\r\n",
	"*1\r\n$+1\r\na\r\n", "*+1\r\n$1\r\na\r\n", "*1\r\n$-0\r\n\r\n", "*1\r\n$01\r\na\r\n", "*01\r\n$1\r\na\r\n",
	"*1\r\n$1\r\nab\r\n", "*1\r\n$2\r\na\r\n", "*1\r\n$1\r\na\n", "*1\r\n$1\na\r\n", "*1\n$1\r\na\r\n",
	"*1\r\n$1\r\r\na\r\n", "*1\r\n$\r\n\r\n", "*\r\n", "*1\r\n$ 1\r\na\r\n", "*1 \r\n$1\r\na\r\n", "*1\r\n$1x\r\na\r\n",
	"*1\r\n$0\r\n\r\n", "*2\r\n$0\r\n\r\n$0\r\n\r\n", "*1\r\n$4\r\n\r\n\r\n\r\n", "*1\r\n$-5\r\n", "*-5\r\n",
	"*1\r\n$536870913\r\n", "*1\r\n$536870912\r\nabc", "*1048577\r\n", "*1048576\r\n$1\r\na\r\n",
	"*9223372036854775807\r\n", "*9223372036854775808\r\n", "*1\r\n$9223372036854775808\r\n",
	"*1\r\n$999999999999999999\r\n", "*1\r\n$1000000000000000000\r\n", "*--1\r\n", "*1\r\n$1-\r\na\r\n",
	"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n", "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nab", "*", "*1", "*1\r", "*1\r\n$",
	"*1\r\n$1", "*1\r\n$1\r", "*1\r\n$1\r\n", "*1\r\n$1\r\na", "*1\r\n$1\r\na\r", "*1\r\n$1_0\r\nabcdefghij\r\n",
	"*1\r\n$" + strings.Repeat("0", 100) + "1\r\na\r\n" + command("PING"), "*1\r\n$1\r\n\x00\r\n",
	"*2\r\n$1\r\na\r\nX", "*1\r\n$4094\r\n" + strings.Repeat("x", 4094) + "\r\n", "*1\r\n$4095\r\n" + strings.Repeat("x", 4095) + "\r\n",
}

// TestReadCommandMatchesReference: on hand-picked edges, the direct parser
// accepts the same commands, returns the same strings and ends the same way.
func TestReadCommandMatchesReference(t *testing.T) {
	for _, s := range commandSeeds {
		checkSame(t, []byte(s))
	}
}

// TestReadCommandMatchesReferenceRandom: the same on damaged streams — wrong
// counts and lengths, bad terminators, foreign type bytes, cuts — and on
// bulks either side of the reader's buffer and of readN's first MiB.
func TestReadCommandMatchesReferenceRandom(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for range 50_000 {
		checkSame(t, damagedStream(rng))
	}
	for _, n := range []int{4093, 4094, 4095, 4096, 1<<20 - 3, 1<<20 - 2, 1 << 20, 3<<20 + 7} {
		v := strings.Repeat("x", n-1) + "\r"
		in := []byte(command("SET", "k", v) + command("PING"))
		checkSame(t, in)
		in[len(in)-len(command("PING"))-1] = 'x' // the big bulk's terminator
		checkSame(t, in)
		checkSame(t, in[:len(in)-len(command("PING"))-5])
	}
}

func damagedStream(rng *rand.Rand) []byte {
	const noise = "*$:+-%\r\n0123456789 x\x00"
	var b []byte
	for range rng.IntN(3) + 1 {
		args := make([]string, rng.IntN(5))
		for i := range args {
			args[i] = strings.Repeat("v", rng.IntN(6))
		}
		b = append(b, command(args...)...)
	}
	for range rng.IntN(4) {
		if len(b) == 0 {
			break
		}
		i := rng.IntN(len(b))
		switch rng.IntN(4) {
		case 0:
			b[i] = noise[rng.IntN(len(noise))]
		case 1:
			b = append(b[:i], b[i+1:]...)
		case 2:
			b = slices.Insert(b, i, noise[rng.IntN(len(noise))])
		case 3:
			b = b[:i]
		}
	}
	return b
}

func FuzzReadCommand(f *testing.F) {
	for _, s := range commandSeeds {
		f.Add([]byte(s))
	}
	f.Fuzz(checkSame)
}

// TestReadCommandAllocs: a command costs its argument slice and one string
// per argument, and nothing else.
func TestReadCommandAllocs(t *testing.T) {
	in := []byte(command("SET", "key", "value", "EX", "60"))
	r := NewReader(bytes.NewReader(nil))
	src := bytes.NewReader(in)
	allocs := testing.AllocsPerRun(1000, func() {
		src.Reset(in)
		r.r.Reset(src)
		if _, err := r.ReadCommand(); err != nil {
			t.Fatal(err)
		}
	})
	if allocs > 6 {
		t.Fatalf("a 5-argument command allocates %v times, want at most 6", allocs)
	}
}

func BenchmarkReadCommand(b *testing.B) {
	var batch []byte
	for i := range 100 {
		batch = append(batch, command("SET", fmt.Sprintf("k%d", i), "value", "EX", "60")...)
	}
	src := bytes.NewReader(batch)
	r := NewReader(src)
	b.SetBytes(int64(len(batch)))
	b.ReportAllocs()
	for b.Loop() {
		src.Reset(batch)
		r.r.Reset(src)
		for range 100 {
			if _, err := r.ReadCommand(); err != nil {
				b.Fatal(err)
			}
		}
	}
}
