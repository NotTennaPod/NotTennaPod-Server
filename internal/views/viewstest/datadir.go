package viewstest

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// templateFiles are what a new data directory gets from the template: the
// empty store's database and its receipt keys, never its lock or setup code.
var templateFiles = []string{"nottennapod.db", "nottennapod.db-wal", "receipt.keys"}

var template struct {
	once sync.Once
	dir  string
	err  error
}

// NewDataDir is a new data directory holding an empty, migrated store's
// database and receipt keys. The store is migrated once per test binary and
// copied for each call. A store opened on the copy starts as a restored
// database (storage's TestACopiedStoreStartsAsARestore): it moves to a new
// timeline once, which in an empty store revokes nothing, and every copy has
// the template's server ID and receipt keys. It is for tests of a running
// server whose obligations do not depend on how the store started; tests of
// the first start, the migrations or restore detection open an empty
// directory instead.
func NewDataDir(t testing.TB) string {
	t.Helper()
	template.once.Do(func() {
		dir, err := os.MkdirTemp("", "ntp-viewstest-template-")
		if err != nil {
			template.err = err
			return
		}
		template.dir = filepath.Join(dir, "data")
		s, err := storage.Open(context.Background(), template.dir)
		if err != nil {
			template.err = err
			return
		}
		template.err = s.Close()
	})
	if template.err != nil {
		t.Fatalf("the template data directory: %v", template.err)
	}
	dir := filepath.Join(t.TempDir(), "data")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range templateFiles {
		data, err := os.ReadFile(filepath.Join(template.dir, name))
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

// removeTemplate removes the template once the tests have run.
func removeTemplate() {
	if template.dir != "" {
		os.RemoveAll(filepath.Dir(template.dir))
	}
}
