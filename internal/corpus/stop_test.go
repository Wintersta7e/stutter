package corpus_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/Wintersta7e/stutter/internal/corpus"
)

// TestAStoppedServerHasNowhereLeftToWrite: the bus writes a consumer's state from a goroutine that
// shutting down does not wait for, so that write can land after Checkpoint, Restore or Close has
// returned (measured, with a delay put into the server's flush). Found at the path the stopped server
// wrote through, it would put the previous run's acknowledgements into a restored store, or fail the
// removal of a closed one with "directory not empty". So once the server is down, that path is gone.
func TestAStoppedServerHasNowhereLeftToWrite(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	store := startIn(t, root)

	_, err := direct(t, store).CreateOrUpdateConsumer(t.Context(), corpus.StreamName, jetstream.ConsumerConfig{
		Durable:   "late",
		AckPolicy: jetstream.AckExplicitPolicy,
	})
	if err != nil {
		t.Fatalf("CreateOrUpdateConsumer() error = %v", err)
	}

	stopped := consumerDir(t, store, "late")

	checkpoint, err := store.Checkpoint(t.Context(), filepath.Join(root, "B0"))
	if err != nil {
		t.Fatalf("Checkpoint() error = %v", err)
	}

	lateWriteFails(t, "Checkpoint", stopped)

	stopped = consumerDir(t, store, "late")

	if err := store.Restore(t.Context(), checkpoint); err != nil {
		t.Fatalf("Restore() error = %v", err)
	}

	lateWriteFails(t, "Restore", stopped)

	stopped = consumerDir(t, store, "late")

	store.Close()

	lateWriteFails(t, "Close", stopped)
}

// lateWriteFails writes into dir the way the server's consumer flush does, by path, and wants the path
// gone.
func lateWriteFails(t *testing.T, after, dir string) {
	t.Helper()

	err := os.WriteFile(filepath.Join(dir, "o.dat.tmp"), []byte("late"), 0o600)
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("after %s, a write into %s gave %v, want the path gone", after, dir, err)
	}
}

// liveDir is the one directory inside the store that the running server runs from.
func liveDir(t *testing.T, store *corpus.Corpus) string {
	t.Helper()

	entries, err := os.ReadDir(store.StoreDir())
	if err != nil || len(entries) != 1 || !entries[0].IsDir() {
		t.Fatalf("the store holds %v (read error %v), want one directory", entries, err)
	}

	return filepath.Join(store.StoreDir(), entries[0].Name())
}

// consumerDir finds the one directory the running server keeps the named consumer's state in.
func consumerDir(t *testing.T, store *corpus.Corpus, name string) string {
	t.Helper()

	var found []string

	err := filepath.WalkDir(store.StoreDir(), func(path string, entry fs.DirEntry, err error) error {
		if err == nil && entry.IsDir() && entry.Name() == name && filepath.Base(filepath.Dir(path)) == "obs" {
			found = append(found, path)
		}

		return err
	})
	if err != nil || len(found) != 1 {
		t.Fatalf("consumer %s's directories in the store = %v (walk error %v), want one", name, found, err)
	}

	return found[0]
}
