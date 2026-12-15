package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// putTestBase gives the account an empty replay base at the start of its
// library, in its base file and in the main file's record of it, with last
// as the base's last-run mark (which tells two bases at one position apart).
func putTestBase(t *testing.T, s *Store, account string, last int64) {
	t.Helper()
	ctx := context.Background()
	var st BaseState
	if err := s.Write(ctx, func(w *WriteTx) error {
		a := w.Account(account)
		h, err := a.Head()
		if err != nil {
			return err
		}
		ns, err := a.Namespace()
		st = BaseState{LogID: h.LogID, Namespace: ns, Last: Revision{Seq: last}, Consumed: map[string]Revision{}}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	b, err := s.OpenBase(ctx, account, st.LogID)
	if err != nil {
		t.Fatal(err)
	}
	err = b.Write(ctx, func(w *WriteTx) error {
		a := w.Account(account)
		if err := a.CopyAccountRow(); err != nil {
			return err
		}
		return a.PutBaseState(st)
	})
	if cerr := b.CloseBase(ctx); err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write(ctx, func(w *WriteTx) error { return w.Account(account).PutBaseState(st) }); err != nil {
		t.Fatal(err)
	}
}

// baseLast is the last-run mark a database records for the account's base
// (-1: none).
func baseLast(t *testing.T, path, account string) int64 {
	t.Helper()
	db, err := openReadOnly(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	last := int64(-1)
	db.QueryRow(`SELECT last_seq FROM base_position WHERE account_id = ?`, account).Scan(&last)
	return last
}

// withoutBases is a database's bytes without replay bases (a database from
// before protocol 2 records none).
func withoutBases(t *testing.T, data []byte) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "plain.db")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	db := rawSQLWritable(t, path)
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM base_position`).Scan(&n); err != nil || n == 0 {
		db.Close()
		return data
	}
	for _, table := range []string{"base_position", "base_waiting", "base_reads", "base_consumed", "base_advance"} {
		if _, err := db.Exec(`DELETE FROM ` + table); err != nil {
			t.Fatal(err)
		}
	}
	db.Close()
	out, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// checkRestoredBases checks the replay bases after a restore of the
// fixture: from a folder, the backup's base (mark 1) in its file and the
// main file's record; from a single file, none; either way, the live base
// (mark 9) set aside, never read again.
func checkRestoredBases(t *testing.T, s *Store, account string, folder bool) {
	t.Helper()
	var logID string
	if err := s.reader.QueryRow(`SELECT log_id FROM account_logs WHERE account_id = ?`, account).Scan(&logID); err != nil {
		t.Fatal(err)
	}
	want := int64(-1)
	if folder {
		want = 1
	}
	if got := baseLast(t, s.dbPath, account); got != want {
		t.Errorf("the main file records the base %d, want %d", got, want)
	}
	if _, err := os.Stat(s.BasePath(account, logID)); folder != (err == nil) {
		t.Fatalf("the base file: %v (from a folder: %v)", err, folder)
	}
	if folder {
		if got := baseLast(t, s.BasePath(account, logID), account); got != 1 {
			t.Errorf("the base file is %d, want the backup's 1", got)
		}
	}
	aside, _ := filepath.Glob(filepath.Join(s.dir, basesDir+".pre-restore-*", account, logID+".db"))
	if len(aside) != 1 || baseLast(t, aside[0], account) != 9 {
		t.Errorf("the live base set aside: %v", aside)
	}
}

// rawSQLWritable opens a database file for writing, outside any store.
func rawSQLWritable(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	return db
}

// aliceLog is the account's library in the data directory's database.
func aliceLog(t *testing.T, dir, account string) string {
	t.Helper()
	db, err := openReadOnly(filepath.Join(dir, databaseName))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var logID string
	if err := db.QueryRow(`SELECT log_id FROM account_logs WHERE account_id = ?`, account).Scan(&logID); err != nil {
		t.Fatal(err)
	}
	return logID
}

// A backup is a folder: main.db.gz, a base file per library with a base, and
// a manifest listing every account; VerifyBackup checks it whole.
func TestBackupFolderAndManifest(t *testing.T) {
	ctx := context.Background()
	s := openTest(t, config{dataDir: t.TempDir()})
	ids := createAccounts(t, s, 2)
	for _, id := range ids {
		if _, err := appendWithCallerRow(ctx, s, id); err != nil {
			t.Fatal(err)
		}
	}
	putTestBase(t, s, ids[0], 1)
	info, err := s.Backup(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if !IsBackupFolder(info.Path) {
		t.Fatalf("%s is not a backup folder", info.Path)
	}
	m := readTestManifest(t, s, info.Path)
	if m.Kind != BackupOnDemand || len(m.Libraries) != 2 || m.Main.File != backupMainName {
		t.Fatalf("manifest %+v", m)
	}
	entries, _ := os.ReadDir(info.Path)
	if len(entries) != 3 {
		t.Fatalf("the folder holds %v", entries)
	}
	if err := s.VerifyBackup(ctx, info.Path, nil); err != nil {
		t.Fatal(err)
	}
}

func readTestManifest(t *testing.T, s *Store, folder string) Manifest {
	t.Helper()
	id, err := s.ServerID(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	keyByID := map[string][]byte{}
	for _, k := range s.receiptKeys {
		keyByID[k.ID] = k.Secret
	}
	m, err := ReadManifest(folder, id, keyByID)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// ManifestListsUncompactedAccounts (PROTOCOL §17.15): an account without a
// base is listed with base and base_position null and its head; restoring
// the folder gives it every body.
func TestManifestListsUncompactedAccounts(t *testing.T) {
	ctx := context.Background()
	s := openTest(t, config{dataDir: t.TempDir()})
	ids := createAccounts(t, s, 2)
	for _, id := range ids {
		for range 3 {
			if _, err := appendWithCallerRow(ctx, s, id); err != nil {
				t.Fatal(err)
			}
		}
	}
	putTestBase(t, s, ids[1], 1)
	info, err := s.Backup(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m := readTestManifest(t, s, info.Path)
	var heads map[string]logHead
	if err := s.Read(ctx, func(r *ReadTx) error {
		var err error
		heads, err = readHeads(ctx, r.tx)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		l, ok := m.Library(id)
		h := heads[id]
		if !ok || l.LogID != h.LogID || l.Epoch != h.Epoch || l.HeadSeq != h.Seq || l.HeadDigest != h.Digest {
			t.Fatalf("%s listed as %+v (%v), head %+v", id, l, ok, h)
		}
		if withBase := id == ids[1]; (l.Base != nil) != withBase || (l.BasePosition != nil) != withBase {
			t.Fatalf("%s: base %+v at %v, want a base: %v", id, l.Base, l.BasePosition, withBase)
		}
	}
	// Restored, the account without a base has every commit and body.
	dir := s.dir
	keysBundle := filepath.Join(t.TempDir(), "keys.json")
	if err := s.ExportKeys(ctx, keysBundle, []byte(fixturePass)); err != nil {
		t.Fatal(err)
	}
	bundle, _ := os.ReadFile(keysBundle)
	s.Close()
	if _, err := restore(ctx, config{dataDir: dir, syncDir: noSync}, RestoreOptions{DataDir: dir, Backup: info.Path, Bundle: bundle,
		Passphrase: []byte(fixturePass)}); err != nil {
		t.Fatal(err)
	}
	s3 := openTest(t, config{dataDir: dir})
	if err := s3.Read(ctx, func(r *ReadTx) error {
		h, err := r.Account(ids[0]).Head()
		if err != nil || h.Seq != heads[ids[0]].Seq {
			return fmt.Errorf("head %+v: %v", h, err)
		}
		cs, err := r.Account(ids[0]).Commits(0, h.Seq, 0)
		if err != nil || len(cs) != int(h.Seq) {
			return fmt.Errorf("%d commits: %v", len(cs), err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if baseLast(t, s3.dbPath, ids[0]) != -1 || baseLast(t, s3.dbPath, ids[1]) != 1 {
		t.Fatal("the restored bases are not the backup's")
	}
}

// BackupBaseManifestMismatch (PROTOCOL §17.15): a folder whose base file is
// not at its manifest entry's position (re-signed, so only that check sees
// it), whose manifest was changed, whose file was changed, or that holds a
// file its manifest does not name, does not verify, and its restore is
// refused without changing anything.
func TestBackupBaseManifestMismatch(t *testing.T) {
	fx := newRestoreFixture(t)
	serverID, ks, _, err := readReceiptKeysFile(fx.dir)
	if err != nil {
		t.Fatal(err)
	}
	key := ks[0]
	keyByID := map[string][]byte{key.ID: key.Secret}
	manifest := func(folder string) Manifest {
		m, err := ReadManifest(folder, serverID, keyByID)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	resign := func(folder string, m Manifest) {
		data, err := m.encode(key)
		if err != nil {
			t.Fatal(err)
		}
		os.WriteFile(filepath.Join(folder, backupManifestName), data, 0o600)
	}
	cases := []struct {
		name   string
		mutate func(folder string)
		want   string
	}{
		{"a base at another position", func(folder string) {
			m := manifest(folder)
			for i, l := range m.Libraries {
				if l.Base == nil {
					continue
				}
				path := filepath.Join(folder, l.Base.File)
				db := withBaseAt(t, decodedBackup(t, path), 7)
				writeSigned(t, path, db, serverID, key, 2)
				data, _ := os.ReadFile(path)
				sum := sha256.Sum256(data)
				m.Libraries[i].Base.Size, m.Libraries[i].Base.SHA256 = int64(len(data)), hex.EncodeToString(sum[:])
			}
			resign(folder, m)
		}, "its manifest says"},
		{"a changed manifest", func(folder string) {
			data, _ := os.ReadFile(filepath.Join(folder, backupManifestName))
			os.WriteFile(filepath.Join(folder, backupManifestName), bytes.Replace(data, []byte(`"settled": false`), []byte(`"settled": true `), 1), 0o600)
		}, "MAC does not verify"},
		{"a changed base file", func(folder string) {
			for _, l := range manifest(folder).Libraries {
				if l.Base != nil {
					path := filepath.Join(folder, l.Base.File)
					data, _ := os.ReadFile(path)
					data[len(data)/2] ^= 1
					os.WriteFile(path, data, 0o600)
				}
			}
		}, "not the file the manifest names"},
		{"a file the manifest does not name", func(folder string) {
			os.WriteFile(filepath.Join(folder, "base-extra.db.gz"), []byte("x"), 0o600)
		}, "does not name"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := fx.clone(t)
			tc.mutate(c.backup)
			before := snapshotDir(t, c.dir)
			if _, err := c.restore(config{}); !errors.Is(err, ErrRestoreRefused) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want a refusal mentioning %q", err, tc.want)
			}
			if after := snapshotDir(t, c.dir); !reflect.DeepEqual(after, before) {
				t.Fatalf("the refusal changed the data directory")
			}
		})
	}
}

// withBaseAt is a base file's bytes with its position's seq set to seq.
func withBaseAt(t *testing.T, data []byte, seq int64) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "base.db")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	db := rawSQLWritable(t, path)
	if _, err := db.Exec(`UPDATE base_position SET seq = ?`, seq); err != nil {
		t.Fatal(err)
	}
	db.Close()
	out, _ := os.ReadFile(path)
	return out
}

// RestoreOlderThanImportWarns (PROTOCOL §17.15): restoring a backup older
// than an import the live database published says so before anything runs,
// naming the newer backups beside it.
func TestRestoreOlderThanImportWarns(t *testing.T) {
	fx := newRestoreFixture(t)
	c := fx.clone(t)
	db := rawSQLWritable(t, filepath.Join(c.dir, databaseName))
	if _, err := db.Exec(`INSERT INTO imports (account_id, import_id, kind, fingerprint, size, file_name, status, epoch, incarnation, created_at, updated_at)
		VALUES (?, 'imp-1', 'opml', 'f', 1, 'library.opml', 'published', 1, 'x', ?, ?)`, fx.ids["alice"], int64(1795000000000), int64(1795000000000)); err != nil {
		t.Fatal(err)
	}
	db.Close()
	newer := filepath.Join(filepath.Dir(c.backup), "nottennapod-20991231-000000-1")
	os.Mkdir(newer, 0o700)
	var out bytes.Buffer
	if _, err := restore(context.Background(), config{dataDir: c.dir, syncDir: noSync}, RestoreOptions{DataDir: c.dir, Backup: c.backup,
		Bundle: c.bundle, Passphrase: c.pass, Out: &out}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "This backup is older than the import of 18 November 2026") || !strings.Contains(out.String(),
		"Newer backups: nottennapod-20991231-000000-1.") {
		t.Fatalf("the restore said:\n%s", out.String())
	}
	if strings.Index(out.String(), "older than the import") > strings.Index(out.String(), "Restored the database") {
		t.Fatal("the warning came after the restore")
	}
}
