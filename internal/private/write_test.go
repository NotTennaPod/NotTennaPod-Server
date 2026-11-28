package private

import (
	"os"
	"path/filepath"
	"testing"
)

// WriteFile replaces a file privately and leaves nothing beside it; a write
// cut short leaves only a temporary file that RemoveStaleTemps removes and
// that never blocks the next write.
func TestWriteFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "keys.json")
	if err := WriteFile(path, []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := WriteFile(path, []byte("two")); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v %v", st.Mode(), err)
	}
	if b, _ := os.ReadFile(path); string(b) != "two" {
		t.Fatalf("content %q", b)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Fatalf("%d entries left", len(entries))
	}
	// What a write stopped before its rename leaves.
	stale := filepath.Join(dir, ".keys.json.123.tmp")
	other := filepath.Join(dir, ".other.json.123.tmp")
	for _, f := range []string{stale, other} {
		if err := os.WriteFile(f, []byte("part"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := WriteFile(path, []byte("three")); err != nil {
		t.Fatalf("a write after one cut short: %v", err)
	}
	RemoveStaleTemps(dir, "keys.json")
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Errorf("the stale temporary file stayed: %v", err)
	}
	if _, err := os.Stat(other); err != nil {
		t.Errorf("another file's temporary was removed: %v", err)
	}
}
