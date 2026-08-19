package kvspace_test

import (
	"testing"
	"time"

	"github.com/array2d/kvspace-go"
)

func TestWatchAny(t *testing.T) {
	for _, dsn := range incrDSNs(t) {
		t.Run(dsn, func(t *testing.T) {
			kv := kvspace.Conn(dsn)
			if kv == nil {
				t.Fatal("nil conn")
			}
			a, b := "/‥wa/a", "/‥wa/b"
			if err := kv.Notify(b, kvspace.NewChar("B")); err != nil {
				t.Fatal(err)
			}
			gotKey, gotVal := kv.WatchAny([]string{a, b}, time.Second)
			if gotKey != b || gotVal.String() != "B" {
				t.Fatalf("want %s=B, got %s=%q", b, gotKey, gotVal.String())
			}

			if err := kv.Notify(a, kvspace.NewChar("A")); err != nil {
				t.Fatal(err)
			}
			if err := kv.Notify(b, kvspace.NewChar("B2")); err != nil {
				t.Fatal(err)
			}
			gotKey, gotVal = kv.WatchAny([]string{a, b}, time.Second)
			if kvspace.IsNone(gotVal) {
				t.Fatal("one of two queued Notifies must arrive")
			}
			other := a
			if gotKey == a {
				other = b
			} else if gotKey != b {
				t.Fatalf("unexpected key %q", gotKey)
			}
			if left := kv.Watch(other, time.Second); kvspace.IsNone(left) {
				t.Fatal("the other Notify must still be queued")
			}

			k, v := kv.WatchAny([]string{a, b}, 50*time.Millisecond)
			if k != "" || !kvspace.IsNone(v) {
				t.Fatalf("timeout must be empty, got %s=%q", k, v.String())
			}
		})
	}
}

func TestWatchAnyEmptyPanics(t *testing.T) {
	kv := kvspace.Conn("art://watchany-empty")
	defer func() {
		if recover() == nil {
			t.Fatal("empty keys must panic")
		}
	}()
	kv.WatchAny(nil, time.Second)
}
