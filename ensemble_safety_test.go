package ensemblekv

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestEnsembleConcurrentCompactWithDeletesUpdatesAndReopen(t *testing.T) {
	// Test against SQLiteCreator specifically because SQLiteKV.Delete returns an error on missing keys,
	// which previously broke dual-deletes when deleting an uncopied key during ConcurrentCompact!
	dir := t.TempDir()
	s, err := NewEnsembleKv(dir, 4, 4096, 1000, 2*1024*1024, SQLiteCreator)
	if err != nil {
		t.Fatalf("NewEnsembleKv: %v", err)
	}

	const total = 80
	for i := 0; i < total; i++ {
		k := []byte(fmt.Sprintf("k-%03d", i))
		v := []byte(fmt.Sprintf("v-%03d", i))
		if err := s.Put(k, v); err != nil {
			t.Fatalf("seed Put(%s): %v", k, err)
		}
	}

	var wg sync.WaitGroup
	wg.Add(2)
	errCh := make(chan error, 4)

	go func() {
		defer wg.Done()
		if err := s.ConcurrentCompact(); err != nil {
			errCh <- fmt.Errorf("ConcurrentCompact: %w", err)
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < total; i++ {
			k := []byte(fmt.Sprintf("k-%03d", i))
			switch i % 3 {
			case 0:
				// Delete existing keys concurrently (some copied, some not yet copied).
				if err := s.Delete(k); err != nil {
					errCh <- fmt.Errorf("Delete(%s): %w", k, err)
					return
				}
			case 1:
				// Overwrite with updated value (including empty values).
				newVal := []byte(fmt.Sprintf("updated-%03d", i))
				if i%6 == 1 {
					newVal = []byte{}
				}
				if err := s.Put(k, newVal); err != nil {
					errCh <- fmt.Errorf("overwrite Put(%s): %w", k, err)
					return
				}
			}
		}
	}()

	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Second Close and post-Close operations must be safe.
	if err := s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := s.ConcurrentCompact(); err == nil {
		t.Fatalf("ConcurrentCompact on closed store expected error, got nil")
	}

	reopened, err := NewEnsembleKv(dir, 4, 4096, 1000, 2*1024*1024, SQLiteCreator)
	if err != nil {
		t.Fatalf("reopen NewEnsembleKv: %v", err)
	}
	defer reopened.Close()

	for i := 0; i < total; i++ {
		k := []byte(fmt.Sprintf("k-%03d", i))
		switch i % 3 {
		case 0:
			if reopened.Exists(k) {
				t.Fatalf("key %s resurrected after concurrent compaction + delete", k)
			}
		case 1:
			want := fmt.Sprintf("updated-%03d", i)
			if i%6 == 1 {
				want = ""
			}
			got, err := reopened.Get(k)
			if err != nil || string(got) != want {
				t.Fatalf("Get(%s) = %q, err=%v; want %q", k, got, err, want)
			}
		default:
			want := fmt.Sprintf("v-%03d", i)
			got, err := reopened.Get(k)
			if err != nil || string(got) != want {
				t.Fatalf("Get(%s) = %q, err=%v; want %q", k, got, err, want)
			}
		}
	}
}

func TestEnsembleValidationAndInterruptedSwapRecovery(t *testing.T) {
	if _, err := NewEnsembleKv(t.TempDir(), 0, 4096, 100, 1024*1024, BoltDbCreator); err == nil {
		t.Fatalf("NewEnsembleKv(N=0) expected error, got nil")
	}
	if _, err := NewEnsembleKv(t.TempDir(), 2, 4096, 100, 1024*1024, nil); err == nil {
		t.Fatalf("NewEnsembleKv(nil creator) expected error, got nil")
	}

	// Simulate an interrupted swap where shard 0 was moved to 0.old and an empty 0 directory remained.
	dir := t.TempDir()
	s, err := NewEnsembleKv(dir, 2, 4096, 100, 1024*1024, BoltDbCreator)
	if err != nil {
		t.Fatalf("NewEnsembleKv: %v", err)
	}
	if err := s.Put([]byte("survivor"), []byte("intact")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	for shard := 0; shard < 2; shard++ {
		sub := filepath.Join(dir, "0", fmt.Sprintf("%d", shard))
		old := sub + ".old"
		if err := os.Rename(sub, old); err != nil {
			t.Fatalf("Rename %s -> %s: %v", sub, old, err)
		}
		if err := os.MkdirAll(sub, 0755); err != nil {
			t.Fatalf("MkdirAll empty %s: %v", sub, err)
		}
	}

	recovered, err := NewEnsembleKv(dir, 2, 4096, 100, 1024*1024, BoltDbCreator)
	if err != nil {
		t.Fatalf("recover NewEnsembleKv: %v", err)
	}
	defer recovered.Close()

	got, err := recovered.Get([]byte("survivor"))
	if err != nil || string(got) != "intact" {
		t.Fatalf("recovered Get(survivor) = %q, err=%v; want \"intact\"", got, err)
	}
}
