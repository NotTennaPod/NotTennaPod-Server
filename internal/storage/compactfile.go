package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/private"
)

// CompactFileReport is what the file shrink did: the database file's size
// before and after, and the live bytes it held.
type CompactFileReport struct {
	Before, After, Live int64
}

// compactingSuffix names the shrunk copy beside the database until it is
// swapped in.
const compactingSuffix = ".compacting"

// compactFileFault, when set (tests), fails a shrink once its copy is
// written.
var compactFileFault func() error

// CompactFile shrinks a stopped server's database file to its live size
// (PROTOCOL §17.17, "The file shrink"; deleted bodies leave free pages that
// SQLite reuses but never returns). Holding the directory's lock
// throughout, it raises every account's read-view generation (the copy may
// number rows anew), copies the database with VACUUM INTO beside it,
// verifies the copy as a backup is verified (integrity, foreign keys, its
// exact schema), and swaps it in by one rename once the live file's
// connections are closed. It needs free space beside the database equal to
// its live size. It never runs by itself. A stop before the rename leaves
// the database as it was (the next shrink removes the copy); after it, the
// new file.
func CompactFile(ctx context.Context, dataDir string, opts ...OpenOption) (CompactFileReport, error) {
	var rep CompactFileReport
	s, err := Open(ctx, dataDir, opts...)
	if err != nil {
		return rep, err
	}
	defer func() { s.Close() }()
	db := filepath.Join(s.dir, databaseName)
	copyPath := db + compactingSuffix
	_ = os.Remove(copyPath)
	// A failure anywhere leaves no copy on what is often a full disk (a
	// no-op once the copy is renamed into place).
	defer os.Remove(copyPath)
	rep.Before = fileSize(db) + fileSize(db+"-wal")
	var pages, freePages, pageSize int64
	for q, v := range map[string]*int64{"PRAGMA page_count": &pages, "PRAGMA freelist_count": &freePages, "PRAGMA page_size": &pageSize} {
		if err := s.writer.QueryRowContext(ctx, q).Scan(v); err != nil {
			return rep, err
		}
	}
	rep.Live = (pages - freePages) * pageSize
	if free, err := FreeBytes(s.dir); err != nil {
		return rep, NoSpace("cannot tell the free space beside the database: %v", err)
	} else if free < rep.Live+sqliteSlack {
		return rep, NoSpace("not enough free space to shrink the database: %d MB free, %d MB needed", free>>20, (rep.Live+sqliteSlack)>>20)
	}
	if err := s.Write(ctx, func(tx *WriteTx) error {
		ids, err := tx.Reader().AccountIDs()
		if err != nil {
			return err
		}
		return tx.SuspendViewCapture(ids...)
	}); err != nil {
		return rep, err
	}
	if err := s.copyInto(ctx, copyPath); err != nil {
		return rep, err
	}
	if compactFileFault != nil {
		if err := compactFileFault(); err != nil {
			return rep, err
		}
	}
	version, err := s.SchemaVersion(ctx)
	if err != nil {
		return rep, err
	}
	if err := VerifyDatabaseFile(ctx, copyPath, version); err != nil {
		return rep, fmt.Errorf("storage: the shrunk copy does not verify: %w", err)
	}
	if err := os.Chmod(copyPath, 0o600); err != nil {
		return rep, err
	}
	if err := syncFile(copyPath); err != nil {
		return rep, err
	}
	// The databases close (the write-ahead log folds into the old file);
	// the directory's lock stays held until the copy is in place.
	lock := s.lock
	s.lock = nil
	defer lock.Close()
	if err := s.Close(); err != nil {
		return rep, err
	}
	for _, sfx := range []string{"-wal", "-shm"} {
		if err := os.Remove(db + sfx); err != nil && !errors.Is(err, os.ErrNotExist) {
			return rep, err
		}
	}
	if err := os.Rename(copyPath, db); err != nil {
		return rep, err
	}
	if err := private.SyncDir(s.dir); err != nil {
		return rep, err
	}
	rep.After = fileSize(db)
	return rep, nil
}

func fileSize(path string) int64 {
	if fi, err := os.Stat(path); err == nil {
		return fi.Size()
	}
	return 0
}
