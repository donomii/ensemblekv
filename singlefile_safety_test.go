package ensemblekv

import (
	"bytes"
	"path/filepath"
	"testing"
)

func TestSingleFileWALPreservedAcrossRepeatedUnflushedReopens(t *testing.T) {
	path := filepath.Join(t.TempDir(), "singlefile.lsm")

	s1, err := NewSingleFileLSM(path, 4096, 16*1024*1024)
	if err != nil {
		t.Fatalf("open s1: %v", err)
	}
	// Put a larger key/value in WAL and simulate crash by closing raw file without Flush/Close.
	bigVal := bytes.Repeat([]byte("first-wal-record-"), 128)
	if err := s1.Put([]byte("k1"), bigVal); err != nil {
		t.Fatalf("s1.Put(k1): %v", err)
	}
	_ = s1.file.Close()

	// Reopen (replays k1 into memTable without flushing), write a tiny k2, and crash again!
	// Previously loadFromDisk reset walSize=0, so k2 overwrote k1 in the WAL on disk.
	s2, err := NewSingleFileLSM(path, 4096, 16*1024*1024)
	if err != nil {
		t.Fatalf("open s2: %v", err)
	}
	if err := s2.Put([]byte("k2"), []byte("tiny")); err != nil {
		t.Fatalf("s2.Put(k2): %v", err)
	}
	_ = s2.file.Close()

	s3, err := NewSingleFileLSM(path, 4096, 16*1024*1024)
	if err != nil {
		t.Fatalf("open s3: %v", err)
	}
	defer s3.Close()

	got1, err := s3.Get([]byte("k1"))
	if err != nil || !bytes.Equal(got1, bigVal) {
		t.Fatalf("s3.Get(k1) err=%v len=%d, want len=%d", err, len(got1), len(bigVal))
	}
	got2, err := s3.Get([]byte("k2"))
	if err != nil || string(got2) != "tiny" {
		t.Fatalf("s3.Get(k2) = %q, err=%v; want \"tiny\"", got2, err)
	}
}

func TestSingleFileKeysNewestSSTableWinsAndCallerSliceUnmodified(t *testing.T) {
	path := filepath.Join(t.TempDir(), "newest.lsm")
	s, err := NewSingleFileLSM(path, 4096, 16*1024*1024)
	if err != nil {
		t.Fatalf("NewSingleFileLSM: %v", err)
	}
	defer s.Close()

	// Caller key slice with spare capacity must not have value bytes appended into its backing array.
	buf := make([]byte, 4, 32)
	copy(buf, "keyA")
	fullView := buf[:10]
	if err := s.Put(buf, []byte("valueA")); err != nil {
		t.Fatalf("Put(buf): %v", err)
	}
	for i := 4; i < len(fullView); i++ {
		if fullView[i] != 0 {
			t.Fatalf("Put mutated caller key backing array at index %d: %q", i, fullView)
		}
	}

	if err := s.Put([]byte("gone"), []byte("v1")); err != nil {
		t.Fatalf("Put(gone): %v", err)
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("first Flush: %v", err)
	}

	// Tombstone 'gone' in a newer SSTable and ensure Keys()/MapFunc() do not resurrect it from SSTable 0.
	if err := s.Delete([]byte("gone")); err != nil {
		t.Fatalf("Delete(gone): %v", err)
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("second Flush: %v", err)
	}

	for _, k := range s.Keys() {
		if string(k) == "gone" {
			t.Fatalf("Keys() returned deleted key 'gone' from older SSTable")
		}
	}
}
