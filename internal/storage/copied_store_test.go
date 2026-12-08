package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// A closed empty store's database and receipt keys copied to a new directory
// start as a restored database (the test helper viewstest.NewDataDir relies
// on it): the database says it had restore metadata, so the store moves the
// copy to a new timeline once, and the copy's next start is a plain restart.
// With its metadata copied too, the copy holds every head the metadata
// recorded, so it is the same database in another file: not a restore.
func TestACopiedStoreStartsAsARestore(t *testing.T) {
	ctx := context.Background()
	template := filepath.Join(t.TempDir(), "template")
	s, err := Open(ctx, template)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	copyOf := func(names ...string) string {
		dir := filepath.Join(t.TempDir(), "data")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		for _, name := range names {
			data, err := os.ReadFile(filepath.Join(template, name))
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}
	files := []string{databaseName, databaseName + "-wal", receiptKeysName}
	dir := copyOf(files...)
	s, err = open(ctx, config{dataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if want := "restore-state.json is missing although it existed"; s.restoredBecause != want {
		t.Fatalf("a copy without metadata: restored because %q, want %q", s.restoredBecause, want)
	}
	if st := s.meta.state(); st == nil || st.DBFile == nil || *st.DBFile != s.dbIdentity || st.Incarnation == "" {
		t.Fatalf("the copy's metadata %+v, want its own file and incarnation", st)
	}
	s.Close()
	s, err = open(ctx, config{dataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if s.restoredBecause != "" {
		t.Fatalf("the copy's second start was restored: %s", s.restoredBecause)
	}
	s.Close()
	s, err = open(ctx, config{dataDir: copyOf(append(files, stateName)...)})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.restoredBecause != "" {
		t.Fatalf("an identical copy with its metadata: restored because %q", s.restoredBecause)
	}
}
