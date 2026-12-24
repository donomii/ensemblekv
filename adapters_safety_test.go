package ensemblekv

import (
	"bytes"
	"errors"
	"testing"

	nudb "github.com/iand/gonudb"
)

func TestBoltClosedErrorPropagationAndSafeIteration(t *testing.T) {
	dir := t.TempDir()
	store, err := NewBoltDbShim(dir, 4096, 1024*1024)
	if err != nil {
		t.Fatalf("NewBoltDbShim: %v", err)
	}

	if err := store.Put([]byte("a"), []byte("one")); err != nil {
		t.Fatalf("Put(a): %v", err)
	}
	if err := store.Put([]byte("b"), []byte("two")); err != nil {
		t.Fatalf("Put(b): %v", err)
	}

	// Callback deletes upcoming key 'b' and allocates new keys while holding returned value slice.
	var captured []byte
	visited, err := store.MapFunc(func(k, v []byte) error {
		if string(k) == "a" {
			captured = v
			if err := store.Delete([]byte("b")); err != nil {
				return err
			}
			for i := 0; i < 50; i++ {
				if err := store.Put([]byte{byte('c' + i)}, bytes.Repeat([]byte("x"), 512)); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("MapFunc with callback mutations: %v", err)
	}
	if !visited["a"] || visited["b"] {
		t.Fatalf("visited = %v, want a=true and b absent", visited)
	}
	if string(captured) != "one" {
		t.Fatalf("captured slice corrupted during Bolt updates: got %q, want \"one\"", captured)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := store.Put([]byte("after-close"), []byte("v")); err == nil {
		t.Fatalf("Put on closed BoltDbShim expected error, got nil")
	}
	if _, err := store.Get([]byte("a")); err == nil {
		t.Fatalf("Get on closed BoltDbShim expected error, got nil")
	}
	if err := store.Delete([]byte("a")); err == nil {
		t.Fatalf("Delete on closed BoltDbShim expected error, got nil")
	}
}

func TestSQLiteLiteralPrefixAndCallbackMutation(t *testing.T) {
	dir := t.TempDir()
	store, err := NewSQLiteKVStore(dir, 4096, 1024*1024)
	if err != nil {
		t.Fatalf("NewSQLiteKVStore: %v", err)
	}
	defer store.Close()

	wildKey := []byte("pre%_fix\x00\xff/1")
	otherKey := []byte("preXXfix\x00\xff/1")
	nextKey := []byte("pre%_fix\x00\xff/2")
	for _, k := range [][]byte{wildKey, otherKey, nextKey} {
		if err := store.Put(k, []byte("val")); err != nil {
			t.Fatalf("Put(%x): %v", k, err)
		}
	}
	if err := store.Put([]byte("nil-empty"), nil); err != nil {
		t.Fatalf("Put(nil-empty, nil): %v", err)
	}
	gotEmpty, err := store.Get([]byte("nil-empty"))
	if err != nil || gotEmpty == nil || len(gotEmpty) != 0 {
		t.Fatalf("Get(nil-empty) = %v, err=%v; want non-nil empty slice", gotEmpty, err)
	}

	// Prefix contains SQL LIKE wildcards '%', '_', NUL, and non-UTF-8 0xff, and callback deletes nextKey.
	visited, err := store.MapPrefixFunc([]byte("pre%_fix\x00\xff/"), func(k, v []byte) error {
		if bytes.Equal(k, wildKey) {
			return store.Delete(nextKey)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("MapPrefixFunc: %v", err)
	}
	if !visited[string(wildKey)] || visited[string(otherKey)] || visited[string(nextKey)] {
		t.Fatalf("unexpected SQLite prefix matches: %v", visited)
	}
}

func TestNuDbRejectsDuplicateKeyOverwrite(t *testing.T) {
	dir := t.TempDir()
	store, err := NewNuDbShim(dir, 4096, 1024*1024)
	if err != nil {
		t.Fatalf("NewNuDbShim: %v", err)
	}
	defer store.Close()

	if err := store.Put([]byte("immutable"), []byte("first")); err != nil {
		t.Fatalf("initial Put: %v", err)
	}
	err = store.Put([]byte("immutable"), []byte("second"))
	if !errors.Is(err, nudb.ErrKeyExists) {
		t.Fatalf("overwrite Put err = %v, want nudb.ErrKeyExists", err)
	}
}
