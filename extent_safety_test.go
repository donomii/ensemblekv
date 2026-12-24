package ensemblekv

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestExtentPairedRecordRecoveryEmptyValuesAndLiveKeys(t *testing.T) {
	dir := t.TempDir()
	store, err := NewExtentKeyValueStore(dir, 4096, 1024*1024)
	if err != nil {
		t.Fatalf("NewExtentKeyValueStore: %v", err)
	}

	if err := store.Put([]byte{}, []byte("bad")); err == nil {
		t.Fatalf("Put empty key expected error, got nil")
	}

	// Empty value as the very first record (offset 0) followed by another record and a deletion.
	if err := store.Put([]byte("empty-first"), []byte{}); err != nil {
		t.Fatalf("Put(empty-first): %v", err)
	}
	if err := store.Put([]byte("keep"), []byte("kept-val")); err != nil {
		t.Fatalf("Put(keep): %v", err)
	}
	if err := store.Put([]byte("del"), []byte("gone-val")); err != nil {
		t.Fatalf("Put(del): %v", err)
	}
	if err := store.Delete([]byte("del")); err != nil {
		t.Fatalf("Delete(del): %v", err)
	}

	gotEmpty, err := store.Get([]byte("empty-first"))
	if err != nil || gotEmpty == nil || len(gotEmpty) != 0 {
		t.Fatalf("Get(empty-first) = %v, err=%v; want non-nil empty slice", gotEmpty, err)
	}

	// Deleted key must not appear in Keys() or List().
	for _, k := range store.Keys() {
		if string(k) == "del" {
			t.Fatalf("Keys() included deleted key 'del'")
		}
	}

	// MapFunc must propagate callback errors and allow callback writes without deadlocking.
	wantErr := errors.New("stop-iteration")
	_, mapErr := store.MapFunc(func(k, v []byte) error {
		if string(k) == "keep" {
			if err := store.Put([]byte("added-in-callback"), []byte("ok")); err != nil {
				return err
			}
			return wantErr
		}
		return nil
	})
	if !errors.Is(mapErr, wantErr) {
		t.Fatalf("MapFunc err = %v, want %v", mapErr, wantErr)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate an interrupted Put that wrote values.dat and values.index before keys.dat/keys.index.
	fVal, err := os.OpenFile(filepath.Join(dir, "values.dat"), os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("open values.dat: %v", err)
	}
	_, _ = fVal.Write([]byte("orphan-value-bytes"))
	_ = fVal.Close()

	fValIdx, err := os.OpenFile(filepath.Join(dir, "values.index"), os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("open values.index: %v", err)
	}
	_, _ = fValIdx.Write([]byte{0, 0, 0, 0, 0, 0, 1, 0})
	_ = fValIdx.Close()

	reopened, err := NewExtentKeyValueStore(dir, 4096, 1024*1024)
	if err != nil {
		t.Fatalf("reopen after interrupted Put: %v", err)
	}
	defer reopened.Close()

	gotEmpty2, err := reopened.Get([]byte("empty-first"))
	if err != nil || gotEmpty2 == nil || !bytes.Equal(gotEmpty2, []byte{}) {
		t.Fatalf("reopened Get(empty-first) = %v, err=%v", gotEmpty2, err)
	}
	gotKeep, err := reopened.Get([]byte("keep"))
	if err != nil || string(gotKeep) != "kept-val" {
		t.Fatalf("reopened Get(keep) = %q, err=%v", gotKeep, err)
	}
	if reopened.Exists([]byte("del")) {
		t.Fatalf("reopened Exists(del) = true, want false")
	}
}
