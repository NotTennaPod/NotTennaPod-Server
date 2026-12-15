package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
)

// appendRawCommits appends n empty commits to an account of a database at
// an earlier schema, as that release's AppendCommit wrote them (the digest
// chain and the head), without the tables later migrations add.
func appendRawCommits(t *testing.T, s *Store, account string, n int) {
	t.Helper()
	if err := s.Write(context.Background(), func(w *WriteTx) error {
		var epoch, seq int64
		var head []byte
		if err := w.tx.QueryRowContext(w.ctx, `SELECT epoch, head_seq, head_digest FROM account_logs WHERE account_id = ?`, account).
			Scan(&epoch, &seq, &head); err != nil {
			return err
		}
		for i := 0; i < n; i++ {
			seq++
			canonical, err := contract.Canonical(map[string]any{"epoch": epoch, "seq": seq, "accepted": []any{}, "decisions": []any{}, "slots": []any{},
				"records": []any{}})
			if err != nil {
				return err
			}
			if head, err = contract.ChainDigest(head, canonical); err != nil {
				return err
			}
			if _, err := w.tx.ExecContext(w.ctx, `INSERT INTO log_commits (account_id, seq, epoch, digest, commit_json, committed_at) VALUES (?, ?, ?, ?, ?, ?)`,
				account, seq, epoch, head, canonical, 1_700_000_000_000+seq); err != nil {
				return err
			}
		}
		_, err := w.tx.ExecContext(w.ctx, `UPDATE account_logs SET head_seq = ?, head_digest = ? WHERE account_id = ?`, seq, head, account)
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// MigrationSetsChangedSeqAndStart (PROTOCOL §17.11, §17.17): protocol 2's
// migrations record each account's head as the start of its change
// positions and give no record a position; the first commit after them
// that writes a record gives it that commit's seq.
func TestMigrationSetsChangedSeqAndStart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s := openTest(t, config{dataDir: dir, migrations: beforeProtocol2(t)})
	ids := createAccounts(t, s, 2)
	appendRawCommits(t, s, ids[0], 3)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openTest(t, config{dataDir: dir})
	var positions int
	starts := map[string]int64{}
	if err := s.Read(ctx, func(r *ReadTx) error {
		if err := r.tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM record_changes`).Scan(&positions); err != nil {
			return err
		}
		for _, id := range ids {
			from, err := r.Account(id).ChangesFrom()
			if err != nil {
				return err
			}
			starts[id] = from
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if positions != 0 || starts[ids[0]] != 3 || starts[ids[1]] != 0 {
		t.Fatalf("after the migrations: %d change positions, starts %v; want none, and each account's head", positions, starts)
	}
	if _, err := appendWithCallerRow(ctx, s, ids[0]); err != nil {
		t.Fatal(err)
	}
	var seq int64
	if err := s.Read(ctx, func(r *ReadTx) error {
		return r.tx.QueryRowContext(ctx, `SELECT seq FROM record_changes WHERE account_id = ? AND entity = 'probe'`, ids[0]).Scan(&seq)
	}); err != nil || seq != 4 {
		t.Fatalf("the first commit after the migrations: position %d %v, want 4", seq, err)
	}
}

// MigrationBodyReadingMigrationsFirst (PROTOCOL §17.3): a migration that
// reads bodies runs before any account is compacted (0010 precedes
// compaction's migration); a later one is refused, with nothing changed,
// on a database where compaction removed a body, and runs on one where
// none was removed.
func TestMigrationBodyReadingMigrationsFirst(t *testing.T) {
	if !bodyReading["0010_place_archived_facts.sql"] {
		t.Fatal("0010 reads facts' bodies")
	}
	for name := range bodyReading {
		if name >= "0032_compaction.sql" {
			t.Fatalf("%s reads bodies after compaction's migration", name)
		}
	}
	dir := t.TempDir()
	s := openTest(t, config{dataDir: dir})
	account := createAccounts(t, s, 1)[0]
	insertDecision(t, s, account, "d-compacted", "discovery.admission")
	compact := func(sql string) {
		t.Helper()
		if err := s.Write(context.Background(), func(w *WriteTx) error {
			_, err := w.tx.ExecContext(w.ctx, sql)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	var body []byte
	if err := s.Read(context.Background(), func(r *ReadTx) error {
		return r.tx.QueryRowContext(context.Background(), `SELECT decision FROM decisions WHERE decision_id = 'd-compacted'`).Scan(&body)
	}); err != nil {
		t.Fatal(err)
	}
	compact(`UPDATE decisions SET decision = NULL WHERE decision_id = 'd-compacted'`)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	extra := newMigration(nextName("reads_bodies"), "CREATE TABLE extra (x INTEGER) STRICT;")
	bodyReading[extra.name] = true
	t.Cleanup(func() { delete(bodyReading, extra.name) })
	db := filepath.Join(dir, databaseName)
	before := whole(t, db)
	if _, err := open(context.Background(), config{dataDir: dir, syncDir: noSync, migrations: withExtra(extra)}); !errors.Is(err, ErrCompactedMigration) {
		t.Fatalf("a body-reading migration on a compacted database: %v", err)
	}
	if after := whole(t, db); !reflect.DeepEqual(before, after) {
		t.Fatalf("the refusal changed the database: %s", diffDumps(before, after))
	}
	s = openTest(t, config{dataDir: dir})
	if err := s.Write(context.Background(), func(w *WriteTx) error {
		_, err := w.tx.ExecContext(w.ctx, `UPDATE decisions SET decision = ? WHERE decision_id = 'd-compacted'`, body)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openTest(t, config{dataDir: dir, migrations: withExtra(extra)})
	if v, err := s.SchemaVersion(context.Background()); err != nil || v != extra.version {
		t.Fatalf("on an uncompacted database the migration ran: schema %d %v", v, err)
	}
}

// CompactFileShrinksAndVerifies (PROTOCOL §17.17, "The file shrink"): on a
// stopped server's data directory the file reaches its live size, the
// shrunk file holds every row the database held and verifies as a backup
// does, the server starts on it with every account's read-view generation
// raised, and a running server's directory is refused.
func TestCompactFileShrinksAndVerifies(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s := openTest(t, config{dataDir: dir})
	ids := createAccounts(t, s, 2)
	for i := 0; i < 5; i++ {
		if _, err := appendWithCallerRow(ctx, s, ids[i%2]); err != nil {
			t.Fatal(err)
		}
	}
	// Free pages: rows written and deleted, as compaction deletes bodies.
	filler := strings.Repeat("x", 4096)
	if err := s.Write(ctx, func(w *WriteTx) error {
		for i := 0; i < 2000; i++ {
			if _, err := w.tx.ExecContext(w.ctx, `INSERT INTO server_meta (key, value) VALUES (?, ?)`, fmt.Sprintf("filler/%d", i), filler); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(ctx, func(w *WriteTx) error {
		_, err := w.tx.ExecContext(w.ctx, `DELETE FROM server_meta WHERE key LIKE 'filler/%'`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	clocks := map[string][2]int64{}
	if err := s.Read(ctx, func(r *ReadTx) error {
		for _, id := range ids {
			c, err := r.ViewClockForTesting(id)
			if err != nil {
				return err
			}
			clocks[id] = c
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := CompactFile(ctx, dir); !errors.Is(err, ErrLocked) {
		t.Fatalf("a running server's directory: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	db := filepath.Join(dir, databaseName)
	before := dump(t, db)
	rep, err := CompactFile(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	if rep.After >= rep.Before || rep.After > rep.Live+4096*4 {
		t.Fatalf("the file went from %d to %d bytes (%d live), want its live size", rep.Before, rep.After, rep.Live)
	}
	if _, err := os.Stat(db + compactingSuffix); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the shrunk copy is left beside the database: %v", err)
	}
	version := embeddedMigrations[len(embeddedMigrations)-1].version
	if err := VerifyDatabaseFile(ctx, db, version); err != nil {
		t.Fatal(err)
	}
	after := dump(t, db)
	for _, table := range []string{"view_clock", "view_changes"} {
		delete(before, table)
		delete(after, table)
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("the shrunk file's rows differ: %s", diffDumps(before, after))
	}
	s = openTest(t, config{dataDir: dir})
	if err := s.Read(ctx, func(r *ReadTx) error {
		for _, id := range ids {
			c, err := r.ViewClockForTesting(id)
			if err != nil {
				return err
			}
			if c[0] <= clocks[id][0] {
				t.Errorf("account %s's read-view generation %d, want above %d", id, c[0], clocks[id][0])
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// CompactFileFailureLeavesNoCopy: a shrink that fails once its copy is
// written (a full disk, a stop) removes the copy, which is up to the
// database's size on what is often a full disk, and leaves the database's
// rows as they were (only the read views' generation was raised).
func TestCompactFileFailureLeavesNoCopy(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s := openTest(t, config{dataDir: dir})
	createAccounts(t, s, 1)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	db := filepath.Join(dir, databaseName)
	before := dump(t, db)
	failed := errors.New("the disk filled up")
	compactFileFault = func() error { return failed }
	t.Cleanup(func() { compactFileFault = nil })
	if _, err := CompactFile(ctx, dir); !errors.Is(err, failed) {
		t.Fatalf("the shrink: %v", err)
	}
	if _, err := os.Stat(db + compactingSuffix); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a failed shrink left its copy: %v", err)
	}
	after := dump(t, db)
	for _, table := range []string{"view_clock", "view_changes"} { // the read views' generation is raised first
		delete(before, table)
		delete(after, table)
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("a failed shrink changed the database: %s", diffDumps(before, after))
	}
}
