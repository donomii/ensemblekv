package ensemblekv

import (
	"bytes"
	"testing"
)

func TestLinelsmReopenPersistenceTombstoneOrderingAndCallbackWrites(t *testing.T) {
	dir := t.TempDir()
	store, err := NewLinelsm(dir, 4096, 100, 1024*1024, BoltDbCreator)
	if err != nil {
		t.Fatalf("NewLinelsm: %v", err)
	}

	if err := store.Put([]byte("alpha"), []byte("v1")); err != nil {
		t.Fatalf("Put(alpha, v1): %v", err)
	}
	if err := store.Put([]byte("beta"), []byte("old-beta")); err != nil {
		t.Fatalf("Put(beta): %v", err)
	}
	if err := store.Put([]byte("empty"), []byte{}); err != nil {
		t.Fatalf("Put(empty): %v", err)
	}
	// Flush pushes alpha/beta/empty up to the highest tier.
	if err := store.Flush(); err != nil {
		t.Fatalf("first Flush: %v", err)
	}

	// Delete alpha and flush tombstone upward, then re-insert alpha and flush again:
	// an older tombstone in the destination tier must not shadow the newer live value!
	if err := store.Delete([]byte("alpha")); err != nil {
		t.Fatalf("Delete(alpha): %v", err)
	}
	if err := store.Flush(); err != nil {
		t.Fatalf("tombstone Flush: %v", err)
	}
	if err := store.Put([]byte("alpha"), []byte("v2")); err != nil {
		t.Fatalf("re-Put(alpha, v2): %v", err)
	}
	// Delete beta in Tier 0 WITHOUT flushing, then close (Close flushes and saves metadata).
	if err := store.Delete([]byte("beta")); err != nil {
		t.Fatalf("Delete(beta): %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := NewLinelsm(dir, 4096, 100, 1024*1024, BoltDbCreator)
	if err != nil {
		t.Fatalf("reopen NewLinelsm: %v", err)
	}
	defer reopened.Close()

	gotAlpha, err := reopened.Get([]byte("alpha"))
	if err != nil || string(gotAlpha) != "v2" {
		t.Fatalf("reopened Get(alpha) = %q, err=%v; want \"v2\"", gotAlpha, err)
	}
	if reopened.Exists([]byte("beta")) {
		t.Fatalf("reopened Exists(beta) = true, want false after tombstone")
	}
	if !reopened.Exists([]byte("empty")) {
		t.Fatalf("reopened Exists(empty) = false, want true for empty slice value")
	}
	gotEmpty, err := reopened.Get([]byte("empty"))
	if err != nil || !bytes.Equal(gotEmpty, []byte{}) {
		t.Fatalf("reopened Get(empty) = %v, err=%v", gotEmpty, err)
	}

	// Keys() and MapFunc() must expose logical unprefixed keys and permit callback writes without deadlocking.
	visited, err := reopened.MapFunc(func(k, v []byte) error {
		if bytes.HasPrefix(k, []byte("d:")) || bytes.HasPrefix(k, []byte("t:")) {
			t.Fatalf("MapFunc exposed internal prefix key %q", k)
		}
		if string(k) == "alpha" {
			return reopened.Put([]byte("gamma"), []byte("from-callback"))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("MapFunc with callback write: %v", err)
	}
	if !visited["alpha"] || visited["beta"] {
		t.Fatalf("visited = %v, want alpha=true and beta absent", visited)
	}
	gotGamma, err := reopened.Get([]byte("gamma"))
	if err != nil || string(gotGamma) != "from-callback" {
		t.Fatalf("Get(gamma) = %q, err=%v", gotGamma, err)
	}
}
