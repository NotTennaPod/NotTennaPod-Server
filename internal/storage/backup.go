package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/private"
)

// ErrBackupRunning is returned while another backup of the same store runs.
var ErrBackupRunning = errors.New("storage: a backup is already running")

// BackupInfo describes a published backup.
type BackupInfo struct {
	Path    string // the backup folder
	Size    int64  // its files' bytes
	TakenAt int64  // Unix milliseconds
}

const backupTempPrefix = ".nottennapod-backup-"

// BackupOptions guard a backup's writes (backupsched.Run gives every backup
// its free-space checks) and name its kind.
type BackupOptions struct {
	// Start is called with the backup lock held, after the folder's
	// temporaries left by an interrupted backup are removed and before
	// anything is written; an error refuses the backup.
	Start func() error
	// Space is asked before each 32 MiB the backup writes itself (the
	// compressed copies); an error stops the backup.
	Space func(writing int64) error
	// Kind is the manifest's kind (default BackupOnDemand).
	Kind string
}

// Backup writes a consistent, verified, compressed and signed backup folder
// into dir (PROTOCOL §11, §17.15), named by BackupName, with no free-space
// guard: the server's backups go through backupsched, which adds it.
func (s *Store) Backup(ctx context.Context, dir string) (BackupInfo, error) {
	return s.BackupAs(ctx, dir, func(taken time.Time) (string, error) { return BackupName(dir, taken) }, BackupOptions{})
}

// BackupAs writes a backup folder into dir (PROTOCOL §11.2, §17.15), named
// by name given the backup's time (scheduled backups carry their
// publication counter in the name, PROTOCOL §14). It copies one snapshot of
// the main file on its own connection, outside write serialization, so
// pushes continue, and with it each library's replay base, while no base
// advance can commit (copyPair); the main copy is marked as a backup and
// checked, the base copies checked against the positions it records; each
// is compressed and signed, read back through the restore's own reader (MAC
// first, then the decoder); the manifest records every account's head, base
// and settled state from the main copy and binds the files. Everything is
// written in a private temporary folder, made durable and renamed into
// place. Only one backup runs at a time. A crash leaves only temporaries
// named .nottennapod-backup-*, which the next backup into the folder
// removes first.
func (s *Store) BackupAs(ctx context.Context, dir string, name func(taken time.Time) (string, error), opts BackupOptions) (BackupInfo, error) {
	if !s.backupMu.TryLock() {
		return BackupInfo{}, ErrBackupRunning
	}
	defer s.backupMu.Unlock()
	if s.closed.Load() {
		return BackupInfo{}, ErrClosed
	}
	// The folder must belong to the server's user and is made 0700.
	if err := private.Dir(dir); err != nil {
		return BackupInfo{}, fmt.Errorf("storage: backup directory: %w", err)
	}
	if err := private.Tree(dir); err != nil {
		return BackupInfo{}, fmt.Errorf("storage: backup directory: %w", err)
	}
	// What an interrupted backup left goes before the space is checked: it
	// must never stop the backup that removes it.
	removeStaleBackupTemps(dir)
	if opts.Start != nil {
		if err := opts.Start(); err != nil {
			return BackupInfo{}, err
		}
	}
	kind := opts.Kind
	if kind == "" {
		kind = BackupOnDemand
	}
	want, err := s.SchemaVersion(ctx)
	if err != nil {
		return BackupInfo{}, err
	}
	var incarnation string
	if err := s.query().QueryRowContext(ctx, "SELECT COALESCE((SELECT value FROM server_meta WHERE key = 'incarnation'), '')").Scan(&incarnation); err != nil {
		return BackupInfo{}, err
	}
	serverID, err := s.ServerID(ctx)
	if err != nil {
		return BackupInfo{}, err
	}
	if len(s.receiptKeys) == 0 {
		return BackupInfo{}, errors.New("storage: a backup needs the server's receipt keys")
	}
	key := s.receiptKeys[0]
	taken := s.now().UTC()
	// A simulated crash (tests) leaves the temporaries, as a real one does.
	crashed := false
	fault := func(point string) error {
		if h := s.hooks.backupFault; h != nil {
			if err := h(point); err != nil {
				crashed = true
				return err
			}
		}
		return nil
	}
	// Everything is written in a private folder of random name, created
	// exclusively; the folder published is checked to be this one.
	work, err := os.MkdirTemp(dir, backupTempPrefix+"*.tmp")
	if err != nil {
		return BackupInfo{}, fmt.Errorf("storage: creating the backup folder: %w", err)
	}
	if err := private.RealDir(work); err != nil {
		os.RemoveAll(work)
		return BackupInfo{}, err
	}
	workInfo, err := os.Lstat(work)
	if err != nil {
		return BackupInfo{}, err
	}
	defer func() {
		if !crashed {
			os.RemoveAll(work) // a no-op once renamed
		}
	}()
	rawMain := filepath.Join(work, "main.raw")
	bases, err := s.copyPair(ctx, rawMain, work)
	if err != nil {
		return BackupInfo{}, err
	}
	// Writes made during the copy waited in the log behind its read.
	s.CheckpointWAL(ctx, "backup")
	if err := checkPairCopies(ctx, rawMain, bases); err != nil {
		return BackupInfo{}, err
	}
	libs, err := librariesOf(ctx, rawMain)
	if err != nil {
		return BackupInfo{}, fmt.Errorf("storage: reading the backup's heads: %w", err)
	}
	if err := markBackup(ctx, rawMain, incarnation, taken.UnixMilli()); err != nil {
		return BackupInfo{}, err
	}
	for _, p := range append([]string{rawMain}, slices.Collect(maps.Values(bases))...) {
		if err := VerifyDatabaseFile(ctx, p, want); err != nil {
			return BackupInfo{}, err
		}
	}
	if err := fault("raw"); err != nil {
		return BackupInfo{}, err
	}
	m := Manifest{Format: manifestFormat, Version: 1, ServerID: serverID, Kind: kind, CreatedAt: taken.UnixMilli(), Libraries: libs}
	if m.Main, err = sealFile(ctx, rawMain, work, backupMainName, serverID, key, opts.Space, fault); err != nil {
		return BackupInfo{}, err
	}
	for i := range m.Libraries {
		l := &m.Libraries[i]
		raw, ok := bases[l.AccountID]
		if !ok {
			continue
		}
		f, err := sealFile(ctx, raw, work, baseBackupName(l.AccountID, l.LogID), serverID, key, opts.Space, fault)
		if err != nil {
			return BackupInfo{}, err
		}
		l.Base = &f
	}
	for _, p := range append([]string{rawMain}, slices.Collect(maps.Values(bases))...) {
		if err := os.Remove(p); err != nil {
			return BackupInfo{}, err
		}
	}
	manifest, err := m.encode(key)
	if err != nil {
		return BackupInfo{}, err
	}
	if err := private.WriteFile(filepath.Join(work, backupManifestName), manifest); err != nil {
		return BackupInfo{}, fmt.Errorf("storage: writing the backup's manifest: %w", err)
	}
	// The folder is read back as a restore reads it: the manifest's MAC,
	// then each file's size and SHA-256 against it.
	back, err := ReadManifest(work, serverID, map[string][]byte{key.ID: key.Secret})
	if err == nil {
		for _, f := range back.files() {
			if sum, derr := fileDigest(filepath.Join(work, f.File)); derr != nil || sum != f.SHA256 {
				err = fmt.Errorf("%s is not the file its manifest names", f.File)
			}
		}
	}
	if err != nil {
		return BackupInfo{}, fmt.Errorf("storage: the backup does not read back: %w", err)
	}
	if err := private.SyncDir(work); err != nil {
		return BackupInfo{}, fmt.Errorf("storage: making backup durable: %w", err)
	}
	if err := fault("self-checked"); err != nil {
		return BackupInfo{}, err
	}
	final, err := name(taken)
	if err != nil {
		return BackupInfo{}, err
	}
	if fi, err := os.Lstat(work); err != nil || !os.SameFile(fi, workInfo) {
		return BackupInfo{}, errors.New("storage: the backup folder was replaced while it was written")
	}
	if err := os.Rename(work, final); err != nil {
		return BackupInfo{}, fmt.Errorf("storage: publishing backup: %w", err)
	}
	if fi, err := os.Lstat(final); err != nil || !os.SameFile(fi, workInfo) {
		os.RemoveAll(final)
		return BackupInfo{}, errors.New("storage: the backup folder was replaced while it was written")
	}
	if err := private.SyncDir(dir); err != nil {
		return BackupInfo{}, fmt.Errorf("storage: making backup durable: %w", err)
	}
	if err := fault("renamed"); err != nil {
		return BackupInfo{}, err
	}
	return BackupInfo{Path: final, Size: folderSize(final), TakenAt: taken.UnixMilli()}, nil
}

// VerifyBackup checks a backup of this server in place, with its keys. A
// backup folder: its manifest's MAC, then every file it binds (its size and
// SHA-256, its MAC, its decoded database, each base at its entry's
// position), through exclusive copies made beside it (space is asked before
// each 32 MiB of them). A single file from before protocol 2: the MAC
// first, then, for a version 2 backup, the decoder over an exclusive copy,
// whose size and SHA-256 must be the ones signed; for a version 1 backup,
// the database checks of VerifyDatabaseFile. It is the daily backups' check
// at start (backupsched).
func (s *Store) VerifyBackup(ctx context.Context, path string, space func(int64) error) error {
	serverID, err := s.ServerID(ctx)
	if err != nil {
		return err
	}
	keyByID := map[string][]byte{}
	for _, k := range s.receiptKeys {
		keyByID[k.ID] = k.Secret
	}
	if fi, err := os.Lstat(path); err != nil {
		return err
	} else if fi.IsDir() {
		m, err := ReadManifest(path, serverID, keyByID)
		if err != nil {
			return err
		}
		_, err = verifyFolderFiles(ctx, path, filepath.Dir(path), backupTempPrefix, m, keyByID, space, true)
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file", filepath.Base(path))
	}
	switch backupFormat(f, fi.Size()) {
	case 1:
		t, err := readBackupTrailer(f, fi.Size())
		if err != nil {
			return err
		}
		if t.ServerID != serverID {
			return fmt.Errorf("the backup belongs to server %s, not %s", t.ServerID, serverID)
		}
		if err := checkBackupMAC(ctx, f, t, keyByID); err != nil {
			return err
		}
		return VerifyDatabaseFile(ctx, path, -1)
	case 2:
		c, _, err := copyExclusive(ctx, f, filepath.Dir(path), backupTempPrefix+"verify-*", space)
		if err != nil {
			return fmt.Errorf("storage: copying the backup to check it: %w", err)
		}
		defer os.Remove(c.Name())
		defer c.Close()
		ci, err := c.Stat()
		if err != nil {
			return err
		}
		t, err := readTrailerV2(c, ci.Size())
		if err != nil {
			return err
		}
		a, err := authenticate(ctx, c, t, keyByID, serverID)
		if err != nil {
			return err
		}
		return decompress(ctx, a, io.Discard, nil)
	default:
		return errUnsigned
	}
}

// copyInto copies one read snapshot of the live database into path.
func (s *Store) copyInto(ctx context.Context, path string) error {
	db, err := sql.Open("sqlite", filepath.Join(s.dir, databaseName)+"?"+url.Values{"_pragma": {"busy_timeout(5000)", "trusted_schema(0)"}}.Encode())
	if err != nil {
		return fmt.Errorf("storage: opening backup reader: %w", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, "VACUUM INTO ?", path); err != nil {
		return fmt.Errorf("storage: copying database: %w", err)
	}
	return nil
}

// markBackup turns the copy into a self-contained rollback-journal file and
// records that it is a backup, so a copy put back without the restore procedure is
// recognised at startup (PROTOCOL §11).
func markBackup(ctx context.Context, path, incarnation string, taken int64) error {
	db, err := sql.Open("sqlite", path+"?"+url.Values{"_pragma": {"trusted_schema(0)"}}.Encode())
	if err != nil {
		return fmt.Errorf("storage: opening backup copy: %w", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, "PRAGMA journal_mode=DELETE"); err != nil {
		return fmt.Errorf("storage: backup journal mode: %w", err)
	}
	marker, err := json.Marshal(map[string]any{"incarnation": incarnation, "taken_at": taken})
	if err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO server_meta (key, value) VALUES ('backup', ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value", string(marker)); err != nil {
		return fmt.Errorf("storage: marking backup: %w", err)
	}
	return db.Close()
}

// VerifyDatabaseFile opens a database file read-only and checks its integrity,
// its foreign keys, that its schema version is want (or, with want < 0, any
// version this server knows) and that its schema is exactly the one that
// version's migrations create.
func VerifyDatabaseFile(ctx context.Context, path string, want int) error {
	db, err := sql.Open("sqlite", "file:"+path+"?"+url.Values{"mode": {"ro"}, "_pragma": {"trusted_schema(0)", "query_only(1)"}}.Encode())
	if err != nil {
		return fmt.Errorf("storage: opening %s: %w", filepath.Base(path), err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if err := checkIntegrity(ctx, db); err != nil {
		return err
	}
	var version int
	if err := db.QueryRowContext(ctx, "SELECT COALESCE(MAX(version), 0) FROM schema_migrations").Scan(&version); err != nil {
		return fmt.Errorf("%w: reading schema version: %v", ErrIntegrity, err)
	}
	latest := embeddedMigrations[len(embeddedMigrations)-1].version
	switch {
	case version > latest:
		return fmt.Errorf("%w: schema %d", ErrSchemaTooNew, version)
	case want >= 0 && version != want:
		return fmt.Errorf("%w: schema %d, want %d", ErrIntegrity, version, want)
	}
	return checkSchema(ctx, db, embeddedMigrations)
}

// checkIntegrity runs SQLite's full integrity check and its foreign key check.
func checkIntegrity(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, "PRAGMA integrity_check")
	if err != nil {
		return fmt.Errorf("%w: %v", ErrIntegrity, err)
	}
	var problems []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			rows.Close()
			return err
		}
		if line != "ok" {
			problems = append(problems, line)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if len(problems) > 0 {
		return fmt.Errorf("%w: %s", ErrIntegrity, strings.Join(problems, "; "))
	}
	fk, err := db.QueryContext(ctx, "PRAGMA foreign_key_check")
	if err != nil {
		return fmt.Errorf("%w: foreign_key_check: %v", ErrIntegrity, err)
	}
	broken := fk.Next()
	fk.Close()
	if broken {
		return fmt.Errorf("%w: foreign key violations", ErrIntegrity)
	}
	return nil
}

// BackupName picks the folder nottennapod-<UTC time>-<n> in dir, the
// first n used by no backup of either form (a folder, or an earlier
// version's .db or .db.gz file) (PROTOCOL §11.2, §17.15).
func BackupName(dir string, t time.Time) (string, error) {
	stamp := t.UTC().Format("20060102-150405")
	for n := 1; n < 1000; n++ {
		base := filepath.Join(dir, fmt.Sprintf("nottennapod-%s-%d", stamp, n))
		free := true
		for _, p := range []string{base, base + ".db", base + ".db.gz"} {
			if _, err := os.Lstat(p); err == nil {
				free = false
			} else if !errors.Is(err, os.ErrNotExist) {
				return "", err
			}
		}
		if free {
			return base, nil
		}
	}
	return "", fmt.Errorf("storage: too many backups named %s", stamp)
}

// removeStaleBackupTemps deletes temporaries left by interrupted backups and
// backup checks.
func removeStaleBackupTemps(dir string) { removeTemps(dir, backupTempPrefix) }

func syncFile(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Sync(); err != nil {
		return fmt.Errorf("storage: making backup durable: %w", err)
	}
	return nil
}
