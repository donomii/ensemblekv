package ensemblekv

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestJsonKVBinaryKeysLegacyLoadAndAtomicSave(t *testing.T) {
	dir := t.TempDir()
	storePath := filepath.Join(dir, "store.json")

	// Verify legacy JSON object format remains readable and file permissions are preserved.
	if err := os.WriteFile(storePath, []byte(`{"legacy":"dmFsdWU="}`), 0600); err != nil {
		t.Fatalf("write legacy store.json: %v", err)
	}

	store, err := JsonKVCreator(dir, 4096, 1024*1024)
	if err != nil {
		t.Fatalf("open legacy JsonKV: %v", err)
	}

	gotLegacy, err := store.Get([]byte("legacy"))
	if err != nil || string(gotLegacy) != "value" {
		t.Fatalf("Get(legacy) = %q, err=%v; want \"value\"", gotLegacy, err)
	}

	binKey1 := []byte{0xff, 0x00, 0xfe, 'a'}
	binKey2 := []byte{0xff, 0x00, 0xfd, 'b'}
	val1 := []byte("binary-one")
	if err := store.Put(binKey1, val1); err != nil {
		t.Fatalf("Put(binKey1): %v", err)
	}
	if err := store.Put(binKey2, []byte{}); err != nil {
		t.Fatalf("Put(binKey2, empty): %v", err)
	}

	// Mutating caller buffer or returned buffer must not alter stored bytes.
	val1[0] = 'X'
	read1, err := store.Get(binKey1)
	if err != nil || string(read1) != "binary-one" {
		t.Fatalf("Get(binKey1) after caller mutation = %q, err=%v", read1, err)
	}
	read1[0] = 'Z'

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	info, err := os.Stat(storePath)
	if err != nil {
		t.Fatalf("Stat(%s): %v", storePath, err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("store.json permissions = %o, want 0600", info.Mode().Perm())
	}

	reopened, err := JsonKVCreator(dir, 4096, 1024*1024)
	if err != nil {
		t.Fatalf("reopen JsonKV: %v", err)
	}
	defer reopened.Close()

	got1, err := reopened.Get(binKey1)
	if err != nil || string(got1) != "binary-one" {
		t.Fatalf("reopened Get(binKey1) = %q, err=%v", got1, err)
	}
	got2, err := reopened.Get(binKey2)
	if err != nil || !bytes.Equal(got2, []byte{}) {
		t.Fatalf("reopened Get(binKey2) = %v, err=%v; want empty slice", got2, err)
	}

	matched := 0
	_, err = reopened.MapPrefixFunc([]byte{0xff, 0x00}, func(k, v []byte) error {
		matched++
		return nil
	})
	if err != nil || matched != 2 {
		t.Fatalf("MapPrefixFunc binary prefix matched=%d err=%v, want 2", matched, err)
	}
}
