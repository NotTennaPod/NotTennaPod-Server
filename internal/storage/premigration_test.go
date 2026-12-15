package storage

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// beforeProtocol2 is the release before protocol 2's chain: migrations
// through 0031.
func beforeProtocol2(t *testing.T) []migration {
	t.Helper()
	for i, m := range embeddedMigrations {
		if m.name == "0032_compaction.sql" {
			return embeddedMigrations[:i]
		}
	}
	t.Fatal("no migration 0032_compaction.sql")
	return nil
}

// decodeSingleFile is a version 2 single-file backup's database, written
// to path.
func decodeSingleFile(t *testing.T, s *Store, backup, path string) {
	t.Helper()
	ctx := context.Background()
	data, err := os.ReadFile(backup)
	if err != nil {
		t.Fatal(err)
	}
	if backupFormat(bytes.NewReader(data), int64(len(data))) != 2 {
		t.Fatal("not a version 2 backup")
	}
	tr, err := readTrailerV2(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	keys := map[string][]byte{}
	for _, k := range s.receiptKeys {
		keys[k.ID] = k.Secret
	}
	a, err := authenticate(ctx, bytes.NewReader(data), tr, keys, tr.ServerID)
	if err != nil {
		t.Fatal(err)
	}
	var db bytes.Buffer
	if err := decompress(ctx, a, &db, nil); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, db.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
}

// PreMigrationBackupBeforeSchemaChange (PROTOCOL §17.1): a protocol-2
// server's first start on the release before protocol 2's database writes
// the pre-migration backup before any migration changes the schema or a
// row: the backup holds the database exactly as it was (its schema and
// every row; only the backup marker is added, as in every backup), at its
// earlier schema, in §11.2's version 2 format; the migrations' transaction
// records it with every account's head. A backup that fails for lack of
// space refuses the start and changes nothing; a later start with space
// takes it and migrates.
func TestPreMigrationBackupBeforeSchemaChange(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	old := beforeProtocol2(t)
	s := openTest(t, config{dataDir: dir, migrations: old})
	ids := createAccounts(t, s, 2)
	logID := ""
	if err := s.Read(ctx, func(r *ReadTx) error {
		h, err := r.Account(ids[0]).Head()
		logID = h.LogID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	db := filepath.Join(dir, databaseName)
	before := whole(t, db)
	backups := filepath.Join(t.TempDir(), "backups", PreMigrationDir)

	// No space: refused, nothing changed, no backup.
	full := errors.New("insufficient_space: test")
	refused := config{dataDir: dir, syncDir: noSync, preMigration: &preMigrationConfig{dir: backups, guard: PreMigrationGuard{
		Start: func() error { return NoSpace("%v", full) }}}}
	if _, err := open(ctx, refused); !errors.Is(err, ErrPreMigrationBackup) || !errors.Is(err, ErrNoSpace) {
		t.Fatalf("a start without space for the pre-migration backup: %v", err)
	}
	if after := whole(t, db); !reflect.DeepEqual(before, after) {
		t.Fatalf("a refused start changed the database:\n%s", diffDumps(before, after))
	}
	if entries, _ := os.ReadDir(backups); len(entries) != 0 {
		t.Fatalf("a refused start left %v", entries)
	}

	// With space: the backup is written before the first migration.
	var seen []string
	cfg := config{dataDir: dir, syncDir: noSync, preMigration: &preMigrationConfig{dir: backups}, hooks: hooks{duringMigration: func(v int) error {
		if v == old[len(old)-1].version+1 {
			entries, _ := os.ReadDir(backups)
			for _, e := range entries {
				seen = append(seen, e.Name())
			}
		}
		return nil
	}}}
	s = openTest(t, cfg)
	if len(seen) != 1 || filepath.Ext(seen[0]) != ".gz" {
		t.Fatalf("at the first migration the pre-migration folder holds %v, want the backup", seen)
	}
	if v, err := s.SchemaVersion(ctx); err != nil || v != embeddedMigrations[len(embeddedMigrations)-1].version {
		t.Fatalf("schema %d %v", v, err)
	}
	copyPath := filepath.Join(t.TempDir(), "copy.db")
	decodeSingleFile(t, s, filepath.Join(backups, seen[0]), copyPath)
	got := whole(t, copyPath)
	marker := got["server_meta"]
	got["server_meta"] = nil
	for _, row := range marker {
		if !strings.HasPrefix(row, "key=backup ") {
			got["server_meta"] = append(got["server_meta"], row)
		}
	}
	want := maps.Clone(before)
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("the pre-migration backup is not the database as it was:\n%s", diffDumps(want, got))
	}
	var rec PreMigrationBackup
	var ok bool
	if err := s.Read(ctx, func(r *ReadTx) error {
		var err error
		rec, ok, err = r.PreMigration()
		return err
	}); err != nil || !ok {
		t.Fatalf("no record of the pre-migration backup: %v", err)
	}
	if rec.File != seen[0] || rec.Schema != old[len(old)-1].version || len(rec.Libraries) != 2 {
		t.Fatalf("the record %+v", rec)
	}
	if lib, ok := rec.Library(ids[0]); !ok || lib.LogID != logID || lib.HeadSeq != 0 {
		t.Fatalf("the record's head of the account: %+v", lib)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// A start on the current schema takes none.
	s = openTest(t, config{dataDir: dir, preMigration: &preMigrationConfig{dir: backups}})
	if entries, _ := os.ReadDir(backups); len(entries) != 1 {
		t.Fatalf("a start with nothing to migrate took a backup: %v", entries)
	}
}

// diffDumps names the tables two dumps differ in.
func diffDumps(a, b map[string][]string) string {
	var out []byte
	for k := range a {
		if !reflect.DeepEqual(a[k], b[k]) {
			out = append(out, k+" "...)
		}
	}
	for k := range b {
		if _, ok := a[k]; !ok {
			out = append(out, k+" "...)
		}
	}
	return string(out)
}

// PreMigrationBackupWithBasesRestores (PROTOCOL §17.1, §17.15): a start
// that migrates a database with replay bases (a protocol-2 release's)
// writes its pre-migration backup as a backup folder, with the bases and
// the signed manifest, and the restore puts it back, bases included.
func TestPreMigrationBackupWithBasesRestores(t *testing.T) {
	fx := newRestoreFixture(t) // alice's library has a base (mark 9 live)
	extra := newMigration(nextName("after"), "CREATE TABLE after_protocol2 (x INTEGER) STRICT;")
	back := withMigrations(t, withExtra(extra))
	defer back()
	backups := filepath.Join(t.TempDir(), "backups", PreMigrationDir)
	s := openTest(t, config{dataDir: fx.dir, preMigration: &preMigrationConfig{dir: backups}})
	var rec PreMigrationBackup
	if err := s.Read(context.Background(), func(r *ReadTx) error {
		var err error
		rec, _, err = r.PreMigration()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	folder := filepath.Join(backups, rec.File)
	if !IsBackupFolder(folder) {
		t.Fatalf("the pre-migration backup of a database with bases is %s, not a backup folder", rec.File)
	}
	fx.backup = folder
	if _, err := fx.restore(config{}); err != nil {
		t.Fatalf("the pre-migration backup does not restore: %v", err)
	}
	if got := baseLast(t, filepath.Join(fx.dir, databaseName), fx.ids["alice"]); got != 9 {
		t.Fatalf("the restored main file records the base %d, want the backed-up 9", got)
	}
}
