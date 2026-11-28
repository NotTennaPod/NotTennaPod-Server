package sealed_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/sealed"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// A new server that stops while it writes its secrets key (a crash or a
// power cut between creating the key's temporary file and renaming it) leaves
// that temporary file behind. The next start opens the data directory and
// loads the key as serve does, and starts: it makes the key, and the key it
// made is the one every later start loads.
func TestAKeyWriteCutShortDoesNotStopTheNextStart(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "data")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	// What the first start left: the temporary file, written in part, and no key.
	if err := os.WriteFile(filepath.Join(dir, sealed.KeyFile+".tmp"), []byte("part of a key"), 0o600); err != nil {
		t.Fatal(err)
	}
	start := func() *sealed.Box {
		t.Helper()
		store, err := storage.Open(ctx, dir)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		box, err := sealed.LoadOrCreate(store.Dir())
		if err != nil {
			t.Fatalf("the server cannot start: cannot load the secrets key: %v", err)
		}
		return box
	}
	box := start()
	value := box.Seal([]byte("a private feed's password"), []byte("context"))
	opened, err := start().Open(value, []byte("context"))
	if err != nil || !bytes.Equal(opened, []byte("a private feed's password")) {
		t.Fatalf("a value sealed after the first start does not open after the next: %q %v", opened, err)
	}
}
