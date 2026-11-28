package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// Migration 0030 (PROTOCOL §7.6): the server no longer resolves or replays
// queue.resolved_add decisions. A database that holds one refuses to
// upgrade and keeps its schema and every row; one that holds other decisions
// upgrades.

// beforeMigration0030 is the migrations before 0030.
func beforeMigration0030(t *testing.T) []migration {
	t.Helper()
	for i, m := range embeddedMigrations {
		if m.name == "0030_no_server_resolved_adds.sql" {
			return embeddedMigrations[:i]
		}
	}
	t.Fatal("no migration 0030_no_server_resolved_adds.sql")
	return nil
}

// insertDecision stores a signed decision of a type in the account, with its
// causal node.
func insertDecision(t *testing.T, s *Store, account, id, decisionType string) {
	t.Helper()
	key := s.receiptKeys[0]
	if err := s.Write(context.Background(), func(w *WriteTx) error {
		a := w.Account(account)
		if err := a.InsertNode(id, "decision", 5, nil); err != nil {
			return err
		}
		d := signed(t, key, account, map[string]any{"decision_id": id, "decision_type": decisionType, "subject": "op-start", "epoch": int64(1),
			"seq": int64(2), "index": int64(1), "normalized_time": int64(5)})
		return a.InsertDecision(DecisionRow{DecisionID: id, DecisionType: decisionType, Subject: "op-start", Epoch: 1, Seq: 2, NormalizedTime: 5,
			Decision: d})
	}); err != nil {
		t.Fatal(err)
	}
}

func deleteDecision(t *testing.T, s *Store, id string) {
	t.Helper()
	if err := s.Write(context.Background(), func(w *WriteTx) error {
		_, err := w.tx.ExecContext(w.ctx, `DELETE FROM decisions WHERE decision_id = ?1; DELETE FROM causal_nodes WHERE node_id = ?1`, id)
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// whole is a closed database's schema and every table's contents.
func whole(t *testing.T, path string) map[string][]string {
	t.Helper()
	out := dump(t, path)
	db, err := openReadOnly(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if out["(schema)"], err = queryStrings(context.Background(), db,
		`SELECT type || ' ' || name || ' ' || COALESCE(sql, '') FROM sqlite_master ORDER BY type, name`); err != nil {
		t.Fatal(err)
	}
	return out
}

// The refusal comes before the schema or any row changes, also on a database Open
// would otherwise repair first: one whose read-model capture trigger is
// missing (the capture repair raises every account's view clock).
func TestMigration0030RefusesServerResolvedAdds(t *testing.T) {
	ctx := context.Background()
	before := beforeMigration0030(t)
	dir := t.TempDir()
	s := openTest(t, config{dataDir: dir, migrations: before})
	account := createAccounts(t, s, 1)[0]
	insertDecision(t, s, account, "d-layout", "queue.layout")
	insertDecision(t, s, account, "d-add", "queue.resolved_add")
	s.Close()
	editDatabase(t, dir, "DROP TRIGGER view_capture_episodes_delete")
	path := filepath.Join(dir, databaseName)
	want := whole(t, path)
	if _, err := open(ctx, config{dataDir: dir, syncDir: noSync}); !errors.Is(err, ErrServerResolvedAdds) {
		t.Fatalf("upgrading a database with a server-resolved add: %v", err)
	}
	if got := whole(t, path); !reflect.DeepEqual(got, want) {
		for k := range want {
			if !reflect.DeepEqual(got[k], want[k]) {
				t.Errorf("%s before %v\nafter %v", k, want[k], got[k])
			}
		}
		t.Fatal("the refused upgrade changed the database")
	}
	s = openTest(t, config{dataDir: dir, migrations: before})
	if v, _ := s.SchemaVersion(ctx); v != len(before) {
		t.Fatalf("schema version %d after the refused upgrade, want %d", v, len(before))
	}
	// Without it, the same database upgrades.
	deleteDecision(t, s, "d-add")
	s.Close()
	s = openTest(t, config{dataDir: dir})
	if v, _ := s.SchemaVersion(ctx); v != len(embeddedMigrations) {
		t.Fatalf("schema version %d, want %d", v, len(embeddedMigrations))
	}
}

// A restore of a backup that holds a server-resolved add is refused before
// it records anything, and leaves the data directory as it was, also when
// the data directory's database lacks a capture trigger.
func TestRestoreRefusesServerResolvedAdds(t *testing.T) {
	ctx := context.Background()
	fx := &restoreFixture{dir: t.TempDir(), pass: []byte(fixturePass), ids: map[string]string{}, tokens: map[string][]byte{}}
	s := openTest(t, config{dataDir: fx.dir, migrations: beforeMigration0030(t)})
	account := createAccounts(t, s, 1)[0]
	insertDecision(t, s, account, "d-add", "queue.resolved_add")
	info, err := s.Backup(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	fx.backup = info.Path
	keys := filepath.Join(t.TempDir(), "keys.json")
	if err := s.ExportKeys(ctx, keys, fx.pass); err != nil {
		t.Fatal(err)
	}
	if fx.bundle, err = os.ReadFile(keys); err != nil {
		t.Fatal(err)
	}
	// The server itself never held it: it upgrades.
	deleteDecision(t, s, "d-add")
	s.Close()
	openTest(t, config{dataDir: fx.dir}).Close()
	editDatabase(t, fx.dir, "DROP TRIGGER view_capture_episodes_delete")
	before := snapshotDir(t, fx.dir)
	if _, err := fx.restore(config{}); !errors.Is(err, ErrRestoreRefused) || !errors.Is(err, ErrServerResolvedAdds) {
		t.Fatalf("restoring a backup with a server-resolved add: %v", err)
	}
	if after := snapshotDir(t, fx.dir); !reflect.DeepEqual(after, before) {
		t.Fatalf("the refused restore changed the data directory:\n%v\n%v", before, after)
	}
}

// raw is a closed database's schema and every row of every table, every
// column unmasked.
func raw(t *testing.T, path string) []string {
	t.Helper()
	db, err := openReadOnly(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	out, err := queryStrings(ctx, db, `SELECT 'schema ' || type || ' ' || name || ' ' || COALESCE(sql, '') FROM sqlite_master`)
	if err != nil {
		t.Fatal(err)
	}
	tables, err := queryStrings(ctx, db, `SELECT name FROM sqlite_master WHERE type = 'table'`)
	if err != nil {
		t.Fatal(err)
	}
	for _, table := range tables {
		rows, err := db.Query(`SELECT * FROM "` + table + `"`)
		if err != nil {
			t.Fatal(err)
		}
		cols, _ := rows.Columns()
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			out = append(out, fmt.Sprintf("%s %#v", table, vals))
		}
		rows.Close()
	}
	slices.Sort(out)
	return out
}

// withMigrations makes this package's chain the given migrations until the
// returned function puts the current chain back: what an earlier server ran.
func withMigrations(t *testing.T, ms []migration) func() {
	t.Helper()
	saved := embeddedMigrations
	embeddedMigrations = ms
	return func() { embeddedMigrations = saved }
}

// oldRestoreStopped is a restore an earlier server (migrations through 0029)
// ran from a backup holding a server-resolved add, stopped right after it
// recorded step: the live database has two accounts and no resolved add.
func oldRestoreStopped(t *testing.T, step string) *restoreFixture {
	t.Helper()
	ctx := context.Background()
	back := withMigrations(t, beforeMigration0030(t))
	defer back()
	fx := &restoreFixture{dir: t.TempDir(), pass: []byte(fixturePass), ids: map[string]string{}, tokens: map[string][]byte{}}
	s := openTest(t, config{dataDir: fx.dir})
	account := createAccounts(t, s, 1)[0]
	insertDecision(t, s, account, "d-add", "queue.resolved_add")
	info, err := s.Backup(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	fx.backup = info.Path
	keys := filepath.Join(t.TempDir(), "keys.json")
	if err := s.ExportKeys(ctx, keys, fx.pass); err != nil {
		t.Fatal(err)
	}
	if fx.bundle, err = os.ReadFile(keys); err != nil {
		t.Fatal(err)
	}
	deleteDecision(t, s, "d-add")
	createAccounts(t, s, 1)
	s.Close()
	crash := errors.New("crash")
	stop := func(phase string) error {
		if phase == "restore-"+step {
			return crash
		}
		return nil
	}
	if _, err := fx.restore(config{hooks: hooks{afterStateWrite: stop}}); !errors.Is(err, crash) {
		t.Fatalf("the earlier server's restore: %v", err)
	}
	if st := readState(t, fx.dir); st == nil || st.Restore == nil || st.Restore.Step != step {
		t.Fatalf("the restore is not recorded at step %s: %+v", step, st)
	}
	// Before the swap the live database is the server's own; after it, the
	// backup's.
	want := [2]int{2, 0}
	if step == stepDone {
		want = [2]int{1, 1}
	}
	if got := accountsAndResolvedAdds(t, filepath.Join(fx.dir, databaseName)); got != want {
		t.Fatalf("at step %s the live database has %d accounts and %d resolved adds, want %v", step, got[0], got[1], want)
	}
	return fx
}

func accountsAndResolvedAdds(t *testing.T, path string) [2]int {
	t.Helper()
	db, err := openReadOnly(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n [2]int
	if err := db.QueryRow(`SELECT (SELECT COUNT(*) FROM accounts), (SELECT COUNT(*) FROM decisions WHERE decision_type = 'queue.resolved_add')`).
		Scan(&n[0], &n[1]); err != nil {
		t.Fatal(err)
	}
	return n
}

// What a recorded restore leaves: the live database's schema and rows, the
// staged one's bytes and the restore's state (its progress) file.
type restoreLeft struct {
	live         []string
	staged       string
	state        string
	stagedExists bool
}

func countIn(rows []string, s string) int {
	n := 0
	for _, r := range rows {
		if strings.HasPrefix(r, s) || (s == "queue.resolved_add" && strings.HasPrefix(r, "decisions ") && strings.Contains(r, s)) {
			n++
		}
	}
	return n
}

func leftBy(t *testing.T, fx *restoreFixture) restoreLeft {
	t.Helper()
	l := restoreLeft{live: raw(t, filepath.Join(fx.dir, databaseName))}
	state, err := os.ReadFile(filepath.Join(fx.dir, stateName))
	if err != nil {
		t.Fatal(err)
	}
	l.state = string(state)
	if b, err := os.ReadFile(filepath.Join(fx.dir, stagedName)); err == nil {
		l.staged, l.stagedExists = string(b), true
	}
	return l
}

// An earlier server's restore of a backup holding a server-resolved add,
// stopped at its swap (or after it): this server refuses to finish it, at
// start-up and in the restore command, before any of its steps runs. The
// live data, the staged database and the restore's progress stay as they
// were, so the earlier server can still finish it.
func TestARecordedRestoreOfServerResolvedAddsIsRefused(t *testing.T) {
	for _, step := range []string{stepSwap, stepDone} {
		for _, how := range []string{"start-up", "restore command"} {
			t.Run(step+", "+how, func(t *testing.T) {
				fx := oldRestoreStopped(t, step)
				before := leftBy(t, fx)
				var err error
				if how == "start-up" {
					_, err = open(context.Background(), config{dataDir: fx.dir, syncDir: noSync})
				} else {
					_, err = fx.restore(config{})
				}
				if !errors.Is(err, ErrServerResolvedAdds) {
					t.Fatalf("finishing the restore: %v", err)
				}
				after := leftBy(t, fx)
				if !reflect.DeepEqual(after.live, before.live) {
					t.Errorf("the refusal changed the live database: %d accounts and %d resolved adds before, %d and %d after",
						countIn(before.live, "accounts "), countIn(before.live, "queue.resolved_add"),
						countIn(after.live, "accounts "), countIn(after.live, "queue.resolved_add"))
				}
				if after.state != before.state || after.staged != before.staged || after.stagedExists != before.stagedExists {
					t.Errorf("the refusal changed the restore's progress or its staged database:\nstate before %s\nstate after  %s",
						before.state, after.state)
				}
				if t.Failed() {
					t.FailNow()
				}
				if !errors.Is(err, ErrRestoreRefused) {
					t.Fatalf("not reported as a refused restore: %v", err)
				}
				back := withMigrations(t, beforeMigration0030(t))
				defer back()
				if _, err := fx.restore(config{}); err != nil {
					t.Fatalf("the earlier server finishing its restore: %v", err)
				}
			})
		}
	}
}
