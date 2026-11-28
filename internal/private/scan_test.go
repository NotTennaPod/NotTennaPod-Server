package private

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The startup scan makes every file private, refuses a file with a name
// outside, and refuses a symlink inside; the update's binary pair may share its
// file.
func TestScanMakesFilesPrivateAndRefusesOtherNames(t *testing.T) {
	d := t.TempDir()
	loose := filepath.Join(d, "backups", "old.db")
	os.MkdirAll(filepath.Dir(loose), 0o755)
	os.WriteFile(loose, []byte("backup"), 0o644)
	os.Chmod(loose, 0o644)
	if err := Tree(d); err != nil {
		t.Fatal(err)
	}
	for p, want := range map[string]os.FileMode{loose: 0o600, filepath.Dir(loose): 0o700} {
		if fi, _ := os.Stat(p); fi.Mode().Perm() != want {
			t.Errorf("%s is %04o, want %04o", filepath.Base(p), fi.Mode().Perm(), want)
		}
	}
	alias := filepath.Join(t.TempDir(), "alias")
	os.Link(loose, alias)
	err := Tree(d)
	if !errors.Is(err, ErrLinked) || !strings.Contains(err.Error(), loose) {
		t.Fatalf("a file with another name: %v", err)
	}
	os.Remove(alias)
	outside := t.TempDir()
	os.Symlink(outside, filepath.Join(d, "views"))
	if err := Tree(d); !errors.Is(err, ErrSymlink) {
		t.Fatalf("a symlink inside: %v", err)
	}
	os.Remove(filepath.Join(d, "views"))
	// A file with a second name, inside or outside.
	file := filepath.Join(d, "receipt.keys")
	os.WriteFile(file, []byte("keys"), 0o600)
	os.Link(file, file+".copy")
	if err := Tree(d); !errors.Is(err, ErrLinked) {
		t.Fatalf("a file with two names inside: %v", err)
	}
	os.Remove(file + ".copy")
	os.Link(file, filepath.Join(t.TempDir(), "outside"))
	if err := Tree(d); !errors.Is(err, ErrLinked) {
		t.Fatalf("a file with a name outside: %v", err)
	}
}
