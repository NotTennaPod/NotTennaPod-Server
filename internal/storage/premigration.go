package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/private"
)

// The pre-migration backup (PROTOCOL §17.1, "Rollback"): a server's start
// on a database of an earlier schema backs the database up before any
// migration changes its schema or a row, as one file in §11.2's version 2
// format (the format the earlier release restores), into the backup
// directory's pre-migration folder, which nothing prunes. A database with
// replay bases (a protocol-2 release's) is backed up as a backup folder,
// the only form that restores it. A backup that
// fails refuses the start and changes nothing, so the earlier release still
// runs the data directory. The server records the backup and every
// account's head in it (server_meta, in the migrations' transaction) for the
// service page's rollback line.

// PreMigrationDir is the pre-migration backups' folder in the backup
// directory.
const PreMigrationDir = "pre-migration"

// preMigrationMeta is server_meta's key for the latest pre-migration backup.
const preMigrationMeta = "pre_migration_backup"

// ErrPreMigrationBackup refuses a start whose pre-migration backup failed:
// the database is as it was.
var ErrPreMigrationBackup = errors.New("storage: the pre-migration backup failed; nothing was changed, and the previous release still runs this data directory")

// PreMigrationGuard keeps the pre-migration backup's disks safe, as every
// backup's guard does (backupsched): Start is asked before anything is
// written, Space before each 32 MiB written.
type PreMigrationGuard struct {
	Start func() error
	Space func(writing int64) error
}

// WithPreMigrationBackup makes a server start that migrates write its
// pre-migration backup into dir first (PROTOCOL §17.1). Without it a start
// migrates without one (tests, and opens that are no server start).
func WithPreMigrationBackup(dir string, guard PreMigrationGuard) OpenOption {
	return func(c *config) {
		c.preMigration = &preMigrationConfig{dir: dir, guard: guard}
	}
}

type preMigrationConfig struct {
	dir   string
	guard PreMigrationGuard
}

// PreMigrationBackup is the server's record of its latest pre-migration
// backup: the file, its time, the schema it holds and each account's head
// in it.
type PreMigrationBackup struct {
	File      string          `json:"file"`
	TakenAt   int64           `json:"taken_at"`
	Schema    int             `json:"schema"`
	Libraries []BackupLibrary `json:"libraries"`
}

// Library is the backup's head of an account.
func (b PreMigrationBackup) Library(accountID string) (BackupLibrary, bool) {
	return Manifest{Libraries: b.Libraries}.Library(accountID)
}

// PreMigration returns the server's record of its latest pre-migration
// backup (false: none was taken).
func (r *ReadTx) PreMigration() (PreMigrationBackup, bool, error) {
	v, ok, err := getMeta(r.ctx, r.tx, preMigrationMeta)
	if err != nil || !ok {
		return PreMigrationBackup{}, false, err
	}
	var b PreMigrationBackup
	if err := json.Unmarshal([]byte(v), &b); err != nil {
		return PreMigrationBackup{}, false, fmt.Errorf("storage: the pre-migration backup's record: %w", err)
	}
	return b, true, nil
}

// preMigrationBackup writes the pre-migration backup when the database is a
// server's at an earlier schema than migrations' (nil record otherwise).
// It reads the database and changes nothing in it.
func (s *Store) preMigrationBackup(ctx context.Context, cfg *preMigrationConfig, migrations []migration) (*PreMigrationBackup, error) {
	applied, err := appliedVersion(ctx, s.writer)
	if err != nil || applied == 0 || applied >= migrations[len(migrations)-1].version {
		return nil, err // a new database, or nothing to migrate
	}
	rec, err := s.writePreMigrationBackup(ctx, cfg, applied)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrPreMigrationBackup, err)
	}
	return rec, nil
}

func (s *Store) writePreMigrationBackup(ctx context.Context, cfg *preMigrationConfig, schema int) (*PreMigrationBackup, error) {
	serverID, ok, err := getMeta(ctx, s.writer, "server_id")
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errors.New("the database has no server ID")
	}
	key, err := s.backupKey(ctx)
	if err != nil {
		return nil, err
	}
	incarnation, _, err := getMeta(ctx, s.writer, "incarnation")
	if err != nil {
		return nil, err
	}
	if err := private.Dir(filepath.Dir(cfg.dir)); err != nil {
		return nil, fmt.Errorf("backup directory: %w", err)
	}
	if err := private.Dir(cfg.dir); err != nil {
		return nil, fmt.Errorf("backup directory: %w", err)
	}
	// A database with replay bases is restored only as a backup folder with
	// them (§17.15): its backup is one, written as every folder is. One
	// without, as the release before protocol 2 left it, is the one file
	// that release restores.
	if bases, err := recordedBases(ctx, s.writer); err != nil {
		return nil, err
	} else if len(bases) > 0 {
		return s.preMigrationFolder(ctx, cfg, schema, serverID, key)
	}
	removeStaleBackupTemps(cfg.dir)
	if cfg.guard.Start != nil {
		if err := cfg.guard.Start(); err != nil {
			return nil, err
		}
	}
	taken := s.now().UTC()
	work, err := os.MkdirTemp(cfg.dir, backupTempPrefix+"*.tmp")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(work)
	raw := filepath.Join(work, "main.raw")
	if err := s.copyInto(ctx, raw); err != nil {
		return nil, err
	}
	if err := markBackup(ctx, raw, incarnation, taken.UnixMilli()); err != nil {
		return nil, err
	}
	if err := VerifyDatabaseFile(ctx, raw, schema); err != nil {
		return nil, err
	}
	libs, err := librariesOf(ctx, raw)
	if err != nil {
		return nil, err
	}
	base, err := BackupName(cfg.dir, taken)
	if err != nil {
		return nil, err
	}
	name := filepath.Base(base) + ".db.gz"
	if _, err := sealFile(ctx, raw, work, name, serverID, key, cfg.guard.Space, func(string) error { return nil }); err != nil {
		return nil, err
	}
	if err := os.Rename(filepath.Join(work, name), filepath.Join(cfg.dir, name)); err != nil {
		return nil, err
	}
	if err := private.SyncDir(cfg.dir); err != nil {
		return nil, err
	}
	return &PreMigrationBackup{File: name, TakenAt: taken.UnixMilli(), Schema: schema, Libraries: libs}, nil
}

// preMigrationFolder writes the pre-migration backup of a database with
// replay bases as a backup folder (BackupAs), signed with the key the
// start will load.
func (s *Store) preMigrationFolder(ctx context.Context, cfg *preMigrationConfig, schema int, serverID string, key ReceiptKey) (*PreMigrationBackup, error) {
	if len(s.receiptKeys) == 0 {
		s.receiptKeys = []ReceiptKey{key} // the start loads them all once migrated
	}
	info, err := s.BackupAs(ctx, cfg.dir, func(taken time.Time) (string, error) { return BackupName(cfg.dir, taken) },
		BackupOptions{Start: cfg.guard.Start, Space: cfg.guard.Space, Kind: BackupOnDemand})
	if err != nil {
		return nil, err
	}
	m, err := ReadManifest(info.Path, serverID, map[string][]byte{key.ID: key.Secret})
	if err != nil {
		return nil, err
	}
	return &PreMigrationBackup{File: filepath.Base(info.Path), TakenAt: info.TakenAt, Schema: schema, Libraries: m.Libraries}, nil
}

// backupKey is the key a backup of the database is signed with before the
// start loads the keys: receipt.keys's newest, or, for a database from
// before that file, the newest the database holds.
func (s *Store) backupKey(ctx context.Context) (ReceiptKey, error) {
	_, keys, exists, err := readReceiptKeysFile(s.dir)
	if err != nil {
		return ReceiptKey{}, err
	}
	if !exists {
		if keys, err = receiptKeyRows(ctx, s.writer); err != nil {
			return ReceiptKey{}, err
		}
		keys = newestFirst(keys)
	}
	if len(keys) == 0 {
		return ReceiptKey{}, fmt.Errorf("%w: a backup needs the server's receipt keys", ErrKeysMissing)
	}
	return keys[0], nil
}

// appliedVersion is the database's highest applied migration (0: none).
func appliedVersion(ctx context.Context, q rowQuerier) (int, error) {
	if ok, err := hasTable(ctx, q, "schema_migrations"); err != nil || !ok {
		return 0, err
	}
	var v int
	err := q.QueryRowContext(ctx, "SELECT COALESCE(MAX(version), 0) FROM schema_migrations").Scan(&v)
	return v, err
}

// recordPreMigration records the backup in the migrations' transaction.
func recordPreMigration(ctx context.Context, q execQuerier, rec *PreMigrationBackup) error {
	if rec == nil {
		return nil
	}
	v, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return setMeta(ctx, q, preMigrationMeta, string(v))
}
