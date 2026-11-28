package private

import (
	"os"
	"path/filepath"
	"strings"
)

// WriteFile writes data to path, private and durably: a new temporary file
// of its own name beside it (created exclusively, so nothing planted there is
// followed) is made 0600 and loses any ACL entry before a byte is written,
// then it is synced and renamed over path, and the directory is synced. An
// interrupted write leaves only its temporary file, ".<name>.*.tmp", which
// RemoveStaleTemps removes; it never blocks a later write.
func WriteFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return err
	}
	// No ACL entry, as its directory's inheritable ones would give.
	if err := Protect(tmp); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	return SyncDir(dir)
}

// SyncDir makes a directory's entries durable: F_FULLFSYNC on macOS (Go's
// File.Sync), fsync elsewhere.
func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// RemoveStaleTemps deletes the temporary files interrupted WriteFile calls
// left in dir for the named files.
func RemoveStaleTemps(dir string, names ...string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		for _, n := range names {
			if strings.HasPrefix(e.Name(), "."+n+".") && strings.HasSuffix(e.Name(), ".tmp") {
				os.Remove(filepath.Join(dir, e.Name()))
			}
		}
	}
}
