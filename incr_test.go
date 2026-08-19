package kvspace_test

import (
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/array2d/kvspace-go"
	_ "github.com/array2d/kvspace-go/art"
	_ "github.com/array2d/kvspace-go/redis"
)

func TestParseCounter(t *testing.T) {
	n, err := kvspace.ParseCounter(kvspace.None{})
	if err != nil || n != 0 {
		t.Fatalf("none: n=%d err=%v", n, err)
	}
	n, err = kvspace.ParseCounter(kvspace.NewChar("7"))
	if err != nil || n != 7 {
		t.Fatalf("char: n=%d err=%v", n, err)
	}
	n, err = kvspace.ParseCounter(kvspace.NewChar("10"))
	if err != nil || n != 10 {
		t.Fatalf("two-digit char: n=%d err=%v (Char.ArrayLen is rune count)", n, err)
	}
	if _, err = kvspace.ParseCounter(kvspace.NewChar("1e2")); err == nil {
		t.Fatal("1e2 is not a counter")
	}
	if _, err = kvspace.ParseCounter(kvspace.NewChar("1.0")); err == nil {
		t.Fatal("1.0 is not a counter")
	}
	if _, err = kvspace.ParseCounter(kvspace.NewInt64(9)); err == nil {
		t.Fatal("int64 is not a counter")
	}
	if _, err = kvspace.ParseCounter(kvspace.NewChar("abc")); err == nil {
		t.Fatal("corrupt char must fail")
	}
	if _, err = kvspace.ParseCounter(kvspace.NewBool(true)); err == nil {
		t.Fatal("bool must fail")
	}
}

func TestIncr(t *testing.T) {
	for i, dsn := range incrDSNs(t) {
		t.Run(dsn, func(t *testing.T) {
			kv := kvspace.Conn(dsn)
			if kv == nil {
				t.Fatalf("Conn(%s) returned nil", dsn)
			}
			root := "/‥incr/" + strconv.Itoa(i) + "/"
			kvspace.MkIndexRecursive(kv, root)

			key := root + "n"
			n, err := kv.Incr(key)
			if err != nil || n != 1 {
				t.Fatalf("absent -> 1, got n=%d err=%v", n, err)
			}
			n, err = kv.Incr(key)
			if err != nil || n != 2 {
				t.Fatalf("persist -> 2, got n=%d err=%v", n, err)
			}
			got := kvspace.GetOne(kv, key)
			if got.Kind() != kvspace.KindString || got.String() != "2" {
				t.Fatalf("stored form must stay Char, got kind=%s val=%q", got.Kind(), got.String())
			}

			bad := root + "bad"
			if err := kv.Set([]kvspace.KVPair{{Key: bad, Val: kvspace.NewChar("x")}}); err != nil {
				t.Fatal(err)
			}
			if _, err := kv.Incr(bad); err == nil {
				t.Fatal("non-integer must fail")
			}

			if _, err := kv.Incr(root); err == nil {
				t.Fatal("directory must fail")
			}
			if _, err := kv.Incr("relkey"); err == nil {
				t.Fatal("relative key must fail")
			}
			for _, bad := range []string{"1e2", "1.0"} {
				bk := root + "sci-" + bad
				if err := kv.Set([]kvspace.KVPair{{Key: bk, Val: kvspace.NewChar(bad)}}); err != nil {
					t.Fatal(err)
				}
				if _, err := kv.Incr(bk); err == nil {
					t.Fatalf("%q must fail on every backend", bad)
				}
				if got := kvspace.GetOne(kv, bk).String(); got != bad {
					t.Fatalf("failed incr must not rewrite %q, got %q", bad, got)
				}
			}

			big := root + "big"
			const two53 = "9007199254740992"
			if err := kv.Set([]kvspace.KVPair{{Key: big, Val: kvspace.NewChar(two53)}}); err != nil {
				t.Fatal(err)
			}
			n, err = kv.Incr(big)
			if err != nil || n != 9007199254740993 {
				t.Fatalf("2^53+1 got n=%d err=%v", n, err)
			}
			if got := kvspace.GetOne(kv, big).String(); got != "9007199254740993" {
				t.Fatalf("2^53 stored %q", got)
			}

			maxk := root + "max"
			if err := kv.Set([]kvspace.KVPair{{Key: maxk, Val: kvspace.NewChar("9223372036854775807")}}); err != nil {
				t.Fatal(err)
			}
			if _, err := kv.Incr(maxk); err == nil {
				t.Fatal("MaxInt64 must overflow, not wrap")
			}
			if got := kvspace.GetOne(kv, maxk).String(); got != "9223372036854775807" {
				t.Fatalf("overflow must not rewrite, got %q", got)
			}
			padded := root + "max0"
			if err := kv.Set([]kvspace.KVPair{{Key: padded, Val: kvspace.NewChar("09223372036854775807")}}); err != nil {
				t.Fatal(err)
			}
			if _, err := kv.Incr(padded); err == nil {
				t.Fatal("leading-zero MaxInt64 must overflow")
			}
			if got := kvspace.GetOne(kv, padded).String(); got != "09223372036854775807" {
				t.Fatalf("overflow must not rewrite padded max, got %q", got)
			}
			over := root + "over"
			if err := kv.Set([]kvspace.KVPair{{Key: over, Val: kvspace.NewChar("9223372036854775808")}}); err != nil {
				t.Fatal(err)
			}
			if _, err := kv.Incr(over); err == nil {
				t.Fatal("MaxInt64+1 must overflow")
			}
			if got := kvspace.GetOne(kv, over).String(); got != "9223372036854775808" {
				t.Fatalf("overflow must not rewrite MaxInt64+1, got %q", got)
			}

			lead := root + "lead"
			if err := kv.Set([]kvspace.KVPair{{Key: lead, Val: kvspace.NewChar("007")}}); err != nil {
				t.Fatal(err)
			}
			n, err = kv.Incr(lead)
			if err != nil || n != 8 {
				t.Fatalf("007 -> 8, got n=%d err=%v", n, err)
			}
			if got := kvspace.GetOne(kv, lead).String(); got != "8" {
				t.Fatalf("leading zeros must canonicalize, got %q", got)
			}

			pfile := root + "pfile/"
			if err := kv.Set([]kvspace.KVPair{{Key: pfile, Val: kvspace.NewChar("x")}}); err != nil {
				t.Log("backend refuses a file at a directory key; skip dirty-parent")
			} else {
				child := root + "pfile/c"
				if _, err := kv.Incr(child); err == nil {
					t.Fatal("incr under a non-dir parent must fail")
				}
				if !kvspace.IsNone(kvspace.GetOne(kv, child)) {
					t.Fatal("failed incr must not leave the counter")
				}
			}
		})
	}
}

func TestIncrMkIndexRecursiveDoesNotWipe(t *testing.T) {
	for _, dsn := range incrDSNs(t) {
		t.Run(dsn, func(t *testing.T) {
			kv := kvspace.Conn(dsn)
			if kv == nil {
				t.Fatal("nil conn")
			}
			if _, err := kv.Incr("/vthread/‥seq"); err != nil {
				t.Fatal(err)
			}
			kvspace.MkIndexRecursive(kv, "/vthread/0/")
			kids := map[string]bool{}
			for _, n := range kv.List("/vthread/", false) {
				kids[n] = true
			}
			if !kids["‥seq"] {
				t.Fatalf("MkIndexRecursive must not drop ‥seq, list=%v", kv.List("/vthread/", false))
			}
		})
	}
}

func TestIncrConcurrentSiblingDirsKeepGrandparent(t *testing.T) {
	for _, dsn := range incrDSNs(t) {
		t.Run(dsn, func(t *testing.T) {
			kv := kvspace.Conn(dsn)
			if kv == nil {
				t.Fatal("nil conn")
			}
			var wg sync.WaitGroup
			wg.Add(2)
			errc := make(chan error, 2)
			for _, key := range []string{"/p/a/x", "/p/b/y"} {
				go func(key string) {
					defer wg.Done()
					_, err := kv.Incr(key)
					errc <- err
				}(key)
			}
			wg.Wait()
			close(errc)
			for err := range errc {
				if err != nil {
					t.Fatal(err)
				}
			}
			kids := map[string]bool{}
			for _, n := range kv.List("/p/", false) {
				kids[n] = true
			}
			if !kids["a/"] || !kids["b/"] {
				t.Fatalf("grandparent must list both dirs, list=%v", kv.List("/p/", false))
			}
		})
	}
}

func TestIncrConcurrentFirstInsertKeepsBothChildren(t *testing.T) {
	for _, dsn := range incrDSNs(t) {
		t.Run(dsn, func(t *testing.T) {
			kv := kvspace.Conn(dsn)
			if kv == nil {
				t.Fatal("nil conn")
			}
			parent := "/‥incr/first/"
			var wg sync.WaitGroup
			wg.Add(2)
			errc := make(chan error, 2)
			for _, name := range []string{"a", "b"} {
				go func(name string) {
					defer wg.Done()
					_, err := kv.Incr(parent + name)
					errc <- err
				}(name)
			}
			wg.Wait()
			close(errc)
			for err := range errc {
				if err != nil {
					t.Fatal(err)
				}
			}
			kids := map[string]bool{}
			for _, n := range kv.List(parent, false) {
				kids[n] = true
			}
			if !kids["a"] || !kids["b"] {
				t.Fatalf("both children must stay in the index, list=%v", kv.List(parent, false))
			}
		})
	}
}

func TestIncrConcurrentUnique(t *testing.T) {
	const workers, each = 8, 50
	want := workers * each
	for i, dsn := range incrDSNs(t) {
		t.Run(dsn, func(t *testing.T) {
			kv := kvspace.Conn(dsn)
			if kv == nil {
				t.Fatalf("Conn(%s) returned nil", dsn)
			}
			key := fmt.Sprintf("/‥incr/%d/conc", i)
			kvspace.MkIndexRecursive(kv, "/‥incr/"+strconv.Itoa(i)+"/")

			got := make([]int64, want)
			var wg sync.WaitGroup
			wg.Add(workers)
			for w := 0; w < workers; w++ {
				go func(off int) {
					defer wg.Done()
					for j := 0; j < each; j++ {
						n, err := kv.Incr(key)
						if err != nil {
							t.Errorf("incr: %v", err)
							return
						}
						got[off+j] = n
					}
				}(w * each)
			}
			wg.Wait()

			sort.Slice(got, func(a, b int) bool { return got[a] < got[b] })
			for k := 0; k < want; k++ {
				if got[k] != int64(k+1) {
					t.Fatalf("values must be 1..%d with no collision; at %d got %d", want, k, got[k])
				}
			}
			stored := kvspace.GetOne(kv, key)
			if stored.Kind() != kvspace.KindString || stored.String() != strconv.Itoa(want) {
				t.Fatalf("counter must persist %d, got kind=%s val=%q", want, stored.Kind(), stored.String())
			}
		})
	}
}

func incrDSNs(t *testing.T) []string {
	t.Helper()
	dsns := []string{"art://incr-" + t.Name() + "-" + strconv.FormatInt(time.Now().UnixNano(), 10)}
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		t.Log("SKIPPING redis: redis-server is not on PATH")
		return dsns
	}
	addr := incrFreePort(t)
	logPath := filepath.Join(t.TempDir(), "redis.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { logFile.Close() })
	cmd := exec.Command(bin, "--bind", "127.0.0.1", "--port", incrPortOf(addr), "--save", "", "--appendonly", "no")
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		t.Fatalf("start redis: %v", err)
	}
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
	})
	incrWaitRedis(t, addr, logPath)
	return append(dsns, "redis://"+addr)
}

func incrFreePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	return addr
}

func incrPortOf(addr string) string {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		panic(err)
	}
	return port
}

func incrWaitRedis(t *testing.T, addr, logPath string) {
	t.Helper()
	for i := 0; i < 100; i++ {
		if incrRedisPongs(addr) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	out, _ := os.ReadFile(logPath)
	t.Fatalf("no redis answered PING on %s; server output:\n%s", addr, out)
}

func incrRedisPongs(addr string) bool {
	c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
	if err != nil {
		return false
	}
	defer c.Close()
	if err := c.SetDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
		return false
	}
	if _, err := c.Write([]byte("PING\r\n")); err != nil {
		return false
	}
	reply := make([]byte, len("+PONG\r\n"))
	_, err = io.ReadFull(c, reply)
	return err == nil && string(reply) == "+PONG\r\n"
}
