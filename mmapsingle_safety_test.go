package ensemblekv

import (
	"bytes"
	"path/filepath"
	"testing"
)

func TestMmapSingleMultiPageFlushAndCloseSafety(t *testing.T) {
	dir := t.TempDir()
	store, err := NewMmapSingleKV(dir, 4096, 4*1024*1024)
	if err != nil {
		t.Fatalf("NewMmapSingleKV(%s): %v", dir, err)
	}

	earlyKey := []byte("early-page-key")
	earlyVal := bytes.Repeat([]byte("A"), 64*1024)
	if err := store.Put(earlyKey, earlyVal); err != nil {
		t.Fatalf("Put earlyKey: %v", err)
	}

	filler := bytes.Repeat([]byte("B"), 1536*1024)
	if err := store.Put([]byte("later-region-key"), filler); err != nil {
		t.Fatalf("Put filler (>1MB past earlyKey): %v", err)
	}

	emptyKey := []byte("empty-val-key")
	if err := store.Put(emptyKey, []byte{}); err != nil {
		t.Fatalf("Put empty value: %v", err)
	}

	if err := store.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	reopenedBeforeClose, err := NewMmapSingleKV(filepath.Join(dir), 4096, 4*1024*1024)
	if err != nil {
		t.Fatalf("Reopen flushed store: %v", err)
	}
	gotEarly, err := reopenedBeforeClose.Get(earlyKey)
	if err != nil || !bytes.Equal(gotEarly, earlyVal) {
		t.Fatalf("reopened Get(earlyKey) len=%d err=%v, want len=%d", len(gotEarly), err, len(earlyVal))
	}
	gotEmpty, err := reopenedBeforeClose.Get(emptyKey)
	if err != nil || len(gotEmpty) != 0 {
		t.Fatalf("reopened Get(emptyKey) = %v, err=%v; want empty slice", gotEmpty, err)
	}
	if err := reopenedBeforeClose.Close(); err != nil {
		t.Fatalf("Close reopened store: %v", err)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("second Close should be idempotent, got: %v", err)
	}
	if _, err := store.Get(earlyKey); err == nil {
		t.Fatalf("Get after Close expected error, got nil")
	}
	if err := store.Put([]byte("post-close"), []byte("x")); err == nil {
		t.Fatalf("Put after Close expected error, got nil")
	}
	if err := store.Delete(earlyKey); err == nil {
		t.Fatalf("Delete after Close expected error, got nil")
	}
	if err := store.Flush(); err == nil {
		t.Fatalf("Flush after Close expected error, got nil")
	}
}
