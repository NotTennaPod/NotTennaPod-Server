package viewstest

import (
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// Only the schema and migration history are shared, once per test process.
var schema = sync.OnceValues(func() ([]byte, error) {
	dir, err := os.MkdirTemp("", "ntp-schema-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	return storage.MigratedSchemaForTesting(dir)
})

// NewDataDir prepares a running-server test's store. Open creates its
// identity and keys as on any first start. Tests of setup, identity,
// migration and restore detection start with an empty directory instead.
func NewDataDir(t testing.TB) string {
	t.Helper()
	data, err := schema()
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "data")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "nottennapod.db"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}
