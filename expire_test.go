package kvspace_test

import (
	"strings"
	"testing"
	"time"

	"github.com/array2d/kvspace-go"
)

func TestExpire(t *testing.T) {
	for _, dsn := range incrDSNs(t) {
		t.Run(dsn, func(t *testing.T) {
			kv := kvspace.Conn(dsn)
			if kv == nil {
				t.Fatal("nil conn")
			}
			root := "/‥exp/"
			kvspace.MkIndexRecursive(kv, root)
			key := root + "k"
			if err := kv.Set([]kvspace.KVPair{{Key: key, Val: kvspace.NewChar("v")}}); err != nil {
				t.Fatal(err)
			}

			if err := kv.Expire(key, 0); err == nil {
				t.Fatal("zero duration must fail")
			}
			if err := kv.Expire("relkey", time.Second); err == nil {
				t.Fatal("relative key must fail")
			}
			if err := kv.Expire(root+"missing", time.Second); err == nil {
				t.Fatal("missing key must fail")
			}
			if err := kv.Expire(root, time.Second); err == nil {
				t.Fatal("directory must fail")
			}

			sib := root + "k/"
			if err := kv.Set([]kvspace.KVPair{{Key: sib, Val: kvspace.NewIndex([]string{"x"})}}); err != nil {
				t.Fatal(err)
			}
			if err := kv.Set([]kvspace.KVPair{{Key: sib + "x", Val: kvspace.NewChar("1")}}); err != nil {
				t.Fatal(err)
			}

			if err := kv.Expire(key, 40*time.Millisecond); err != nil {
				t.Fatal(err)
			}
			if got := kvspace.GetOne(kv, key); got.String() != "v" {
				t.Fatalf("Get must still see the value before TTL, got %q", got.String())
			}
			kids := kv.List(root, false)
			hasFile, hasDir := false, false
			for _, n := range kids {
				if n == "k" {
					hasFile = true
				}
				if n == "k/" {
					hasDir = true
				}
			}
			if hasFile {
				t.Fatalf("List must drop the file name at Expire, got %v", kids)
			}
			if !hasDir {
				t.Fatalf("Expire of a file must not drop the sibling dir, got %v", kids)
			}
			if kvspace.GetOne(kv, sib+"x").String() != "1" {
				t.Fatal("sibling dir contents must survive Expire of the file")
			}

			// Expire owner DisConn must not cancel reap: a second Conn
			// on the same named store still sees the key vanish.
			var reader kvspace.KVSpace = kv
			if strings.HasPrefix(dsn, "art://") {
				other := kvspace.Conn(dsn)
				if err := kv.DisConn(); err != nil {
					t.Fatal(err)
				}
				reader = other
			}

			deadline := time.Now().Add(300 * time.Millisecond)
			for time.Now().Before(deadline) {
				if kvspace.IsNone(kvspace.GetOne(reader, key)) {
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			t.Fatal("Get must be None after TTL")
		})
	}
}
