package ensemblekv

import (
	"fmt"
	"testing"
)

func TestTreeLSMSplitReopenDeleteAndCallbackWrite(t *testing.T) {
	dir := t.TempDir()
	// Small fileSize triggers split after a couple of entries (BoltDbShim.Size() returns entry count).
	tree, err := NewTreeLSM(dir, 4096, 12, 0, BoltDbCreator)
	if err != nil {
		t.Fatalf("NewTreeLSM: %v", err)
	}

	// Before split, Keys() must return live keys from currentStore.
	if err := tree.Put([]byte("pre"), []byte("v0")); err != nil {
		t.Fatalf("Put(pre): %v", err)
	}
	if len(tree.Keys()) != 1 {
		t.Fatalf("Keys() before split = %d, want 1", len(tree.Keys()))
	}

	for i := 0; i < 12; i++ {
		k := []byte(fmt.Sprintf("item-%d", i))
		v := []byte(fmt.Sprintf("val-%d", i))
		if err := tree.Put(k, v); err != nil {
			t.Fatalf("Put(%s): %v", k, err)
		}
	}

	// Delete a pre-split key and ensure stale parent copy is NOT returned.
	if err := tree.Delete([]byte("pre")); err != nil {
		t.Fatalf("Delete(pre): %v", err)
	}
	if tree.Exists([]byte("pre")) {
		t.Fatalf("Exists(pre) after split+Delete = true, want false")
	}

	// Callback write inside MapFunc must not deadlock.
	_, err = tree.MapFunc(func(k, v []byte) error {
		if string(k) == "item-0" {
			return tree.Put([]byte("cb"), []byte("ok"))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("MapFunc callback write: %v", err)
	}

	if err := tree.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := NewTreeLSM(dir, 4096, 12, 0, BoltDbCreator)
	if err != nil {
		t.Fatalf("reopen NewTreeLSM: %v", err)
	}
	defer reopened.Close()

	if reopened.Exists([]byte("pre")) {
		t.Fatalf("reopened Exists(pre) = true, want false")
	}
	for i := 0; i < 8; i++ {
		k := []byte(fmt.Sprintf("item-%d", i))
		got, err := reopened.Get(k)
		if err != nil || string(got) != fmt.Sprintf("val-%d", i) {
			t.Fatalf("reopened Get(%s) = %q, err=%v", k, got, err)
		}
	}
	gotCB, err := reopened.Get([]byte("cb"))
	if err != nil || string(gotCB) != "ok" {
		t.Fatalf("reopened Get(cb) = %q, err=%v", gotCB, err)
	}
}

func TestStarLSMNestedSplitReopenDeleteAndCallbackWrite(t *testing.T) {
	dir := t.TempDir()
	star, err := NewStarLSM(dir, 4096, 1024*1024, BoltDbCreator)
	if err != nil {
		t.Fatalf("NewStarLSM: %v", err)
	}

	if err := star.Put([]byte("root-key"), []byte("r0")); err != nil {
		t.Fatalf("Put(root-key): %v", err)
	}
	if len(star.Keys()) != 1 {
		t.Fatalf("StarLSM Keys() before split = %d, want 1", len(star.Keys()))
	}

	// Trigger two nested levels of split directly on real stores to verify depth/prefix reopen.
	rootHash := star.hashKey([]byte("root-key"))
	if err := star.split(rootHash); err != nil {
		t.Fatalf("root split: %v", err)
	}
	childPrefix := star.getPrefixAtDepth(rootHash, 0)
	if err := star.subStores[childPrefix].split(rootHash); err != nil {
		t.Fatalf("nested child split: %v", err)
	}

	if err := star.Put([]byte("post-split"), []byte("ps")); err != nil {
		t.Fatalf("Put(post-split): %v", err)
	}
	if err := star.Delete([]byte("root-key")); err != nil {
		t.Fatalf("Delete(root-key): %v", err)
	}
	if star.Exists([]byte("root-key")) {
		t.Fatalf("StarLSM Exists(root-key) after delete = true (fell back to stale ancestor!)")
	}

	_, err = star.MapFunc(func(k, v []byte) error {
		if string(k) == "post-split" {
			return star.Put([]byte("star-cb"), []byte("done"))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("StarLSM MapFunc callback write: %v", err)
	}

	if err := star.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := NewStarLSM(dir, 4096, 1024*1024, BoltDbCreator)
	if err != nil {
		t.Fatalf("reopen NewStarLSM: %v", err)
	}
	defer reopened.Close()

	if reopened.Exists([]byte("root-key")) {
		t.Fatalf("reopened StarLSM resurrected deleted root-key")
	}
	gotPS, err := reopened.Get([]byte("post-split"))
	if err != nil || string(gotPS) != "ps" {
		t.Fatalf("reopened Get(post-split) = %q, err=%v", gotPS, err)
	}
	gotCB, err := reopened.Get([]byte("star-cb"))
	if err != nil || string(gotCB) != "done" {
		t.Fatalf("reopened Get(star-cb) = %q, err=%v", gotCB, err)
	}
}
