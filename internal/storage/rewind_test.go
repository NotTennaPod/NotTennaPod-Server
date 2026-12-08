package storage

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

// A rewind sets back only its own account's rows (rewind.go): SQLite gives a
// deleted row's rowid to the next row inserted, whatever its account, and
// another account's row there is never changed or removed.

// openRewindForTest opens a rewind window at the start for the accounts.
func openRewindForTest(t *testing.T, s *Store, accounts ...string) {
	t.Helper()
	if err := s.Write(context.Background(), func(w *WriteTx) error {
		if err := w.installRewind(); err != nil {
			return err
		}
		for _, id := range accounts {
			if _, err := w.tx.ExecContext(w.ctx, `INSERT INTO temp.rewind_window VALUES (?, 0, 0, ?)`, id, w.nowMillis()); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// accountRecords lists an account's records with their rowids.
func accountRecords(t *testing.T, s *Store, account string) []string {
	t.Helper()
	var out []string
	if err := s.Read(context.Background(), func(r *ReadTx) error {
		rows, err := r.tx.QueryContext(r.ctx, `SELECT rowid, entity, entity_id, field_group, value, provenance FROM records WHERE account_id = ?
			ORDER BY rowid`, account)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var rid int64
			var e, id, g, v, p string
			if err := rows.Scan(&rid, &e, &id, &g, &v, &p); err != nil {
				return err
			}
			out = append(out, fmt.Sprintf("%d %s/%s/%s=%s %s", rid, e, id, g, v, p))
		}
		return rows.Err()
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func putRecord(t *testing.T, s *Store, account, id, value string) {
	t.Helper()
	if err := s.Write(context.Background(), func(w *WriteTx) error {
		return w.Account(account).PutRecord(RecordRow{Entity: "episode", EntityID: id, FieldGroup: "favorite", Value: value, Provenance: "[]"})
	}); err != nil {
		t.Fatal(err)
	}
}

func deleteRecord(t *testing.T, s *Store, account, id string) {
	t.Helper()
	if err := s.Write(context.Background(), func(w *WriteTx) error {
		_, err := w.Account(account).DeleteRecord("episode", id, "favorite")
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// rewindForTest rewinds the account in a savepoint, rolled back when the
// rewind refuses (as a derivation does), and returns its error.
func rewindForTest(t *testing.T, s *Store, account string) error {
	t.Helper()
	var refused error
	if err := s.Write(context.Background(), func(w *WriteTx) error {
		a := w.Account(account)
		if err := a.Savepoint("rewind"); err != nil {
			return err
		}
		if err := a.RewindToBase(Revision{}); err != nil {
			refused = err
			if err := a.RollbackTo("rewind"); err != nil {
				return err
			}
		} else if err := a.Release("rewind"); err != nil {
			return err
		}
		return a.dropRebuildCopies()
	}); err != nil {
		t.Fatal(err)
	}
	return refused
}

// A's row with the table's highest rowid goes, and B's next row takes that
// rowid: A's rewind neither overwrites B's row with A's old one nor skips
// restoring A's. The place is taken, so it refuses (the account is derived
// from its archive instead), and B's rows are as they were.
func TestRewindLeavesAnotherAccountsRowInARowidItsRowHad(t *testing.T) {
	s := openTest(t, config{dataDir: t.TempDir()})
	ids := createAccounts(t, s, 2)
	a, b := ids[0], ids[1]
	putRecord(t, s, a, "e1", `{"on":true}`)
	putRecord(t, s, a, "e2", `{"on":true}`)
	openRewindForTest(t, s, a, b)
	deleteRecord(t, s, a, "e2")
	putRecord(t, s, b, "e9", `{"on":true}`)
	bBefore := accountRecords(t, s, b)
	aBefore := accountRecords(t, s, a)
	err := rewindForTest(t, s, a)
	if !errors.Is(err, ErrRewindRefused) {
		t.Fatalf("the rewind: %v, want ErrRewindRefused", err)
	}
	if got := accountRecords(t, s, b); !slices.Equal(got, bBefore) {
		t.Fatalf("B's records changed:\n  before %v\n  after  %v", bBefore, got)
	}
	if got := accountRecords(t, s, a); !slices.Equal(got, aBefore) {
		t.Fatalf("a refused rewind changed A's records:\n  before %v\n  after  %v", aBefore, got)
	}
}

// A creates a row and removes it again; B's next row takes its rowid: A's
// rewind removes nothing of B's, and A is back at the base.
func TestRewindRemovesOnlyItsOwnAccountsNewRows(t *testing.T) {
	s := openTest(t, config{dataDir: t.TempDir()})
	ids := createAccounts(t, s, 2)
	a, b := ids[0], ids[1]
	putRecord(t, s, a, "e1", `{"on":true}`)
	putRecord(t, s, b, "e5", `{"on":true}`)
	aBase := accountRecords(t, s, a)
	openRewindForTest(t, s, a, b)
	putRecord(t, s, a, "e2", `{"on":true}`)
	deleteRecord(t, s, a, "e2")
	putRecord(t, s, b, "e9", `{"on":true}`)
	putRecord(t, s, a, "e1", `{"on":false}`)
	bBefore := accountRecords(t, s, b)
	if err := rewindForTest(t, s, a); err != nil {
		t.Fatalf("the rewind: %v", err)
	}
	if got := accountRecords(t, s, b); !slices.Equal(got, bBefore) {
		t.Fatalf("B's records changed:\n  before %v\n  after  %v", bBefore, got)
	}
	if got := accountRecords(t, s, a); !slices.Equal(got, aBase) {
		t.Fatalf("A's records are not the base's:\n  base  %v\n  after %v", aBase, got)
	}
}

// Interleaved writes of two accounts with open windows, in random orders:
// each account's rewind leaves the other's rows byte-identical (rowids
// included), and when it rewinds, its own rows are exactly the base's.
func TestRewindOfOneAccountNeverTouchesAnother(t *testing.T) {
	refused := 0
	for seed := uint64(1); seed <= 40; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 7))
			s := openTest(t, config{dataDir: t.TempDir()})
			ids := createAccounts(t, s, 2)
			keys := []string{"e1", "e2", "e3", "e4", "e5", "e6"}
			for _, id := range ids {
				for _, k := range keys[:3] {
					putRecord(t, s, id, k, `{"base":true}`)
				}
			}
			base := map[string][]string{}
			for _, id := range ids {
				base[id] = accountRecords(t, s, id)
			}
			openRewindForTest(t, s, ids...)
			for i := 0; i < 30; i++ {
				id, k := ids[rng.IntN(2)], keys[rng.IntN(len(keys))]
				if rng.IntN(3) == 0 {
					deleteRecord(t, s, id, k)
				} else {
					putRecord(t, s, id, k, fmt.Sprintf(`{"v":%d}`, i))
				}
			}
			first := rng.IntN(2)
			for _, n := range []int{first, 1 - first} {
				self, other := ids[n], ids[1-n]
				before := accountRecords(t, s, other)
				err := rewindForTest(t, s, self)
				if got := accountRecords(t, s, other); !slices.Equal(got, before) {
					t.Fatalf("rewinding %d changed the other account's records:\n  before %v\n  after  %v", n, before, got)
				}
				switch {
				case errors.Is(err, ErrRewindRefused):
					refused++
				case err != nil:
					t.Fatalf("rewinding %d: %v", n, err)
				default:
					if got := accountRecords(t, s, self); !slices.Equal(got, base[self]) {
						t.Fatalf("account %d is not at its base:\n  base  %v\n  after %v", n, base[self], got)
					}
				}
			}
		})
	}
	t.Logf("%d of 80 rewinds refused (a restored row's rowid taken)", refused)
}

// The scopes a derivation from the base folds again (RewindScopes) are
// scopes with contributions, as the full rebuild's refold: an episode
// registered since the base has its scopes folded with the contributions
// made before it existed, and a scope whose contributions came and went
// since is not folded.
func TestRewindScopesAreScopesWithContributions(t *testing.T) {
	s := openTest(t, config{dataDir: t.TempDir()})
	a := createAccounts(t, s, 1)[0]
	exec := func(stmts ...string) {
		t.Helper()
		if err := s.Write(context.Background(), func(w *WriteTx) error {
			for _, q := range stmts {
				if _, err := w.tx.ExecContext(w.ctx, q, a); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO podcasts (account_id, podcast_id, creating_op) VALUES (?1, 'p1', 'n0')`,
		`INSERT INTO generations (account_id, generation_id, podcast_id, creating_op) VALUES (?1, 'g1:a', 'p1', 'n0')`,
		`INSERT INTO causal_nodes (account_id, node_id, kind, normalized_time) VALUES (?1, 'n1', 'fact', 1)`,
		`INSERT INTO contributions (account_id, scope, node_id, effect) VALUES (?1, 'episode:g1:a:e1:early', 'n1', '{}')`)
	openRewindForTest(t, s, a)
	exec(`INSERT INTO episodes (account_id, episode_id, podcast_id, occurrence) VALUES (?1, 'e1:early', 'p1', '{}')`,
		`INSERT INTO causal_nodes (account_id, node_id, kind, normalized_time) VALUES (?1, 'n2', 'fact', 2)`,
		`INSERT INTO contributions (account_id, scope, node_id, effect) VALUES (?1, 'episode:g1:a:e2:gone', 'n2', '{}')`,
		`DELETE FROM contributions WHERE account_id = ?1 AND scope = 'episode:g1:a:e2:gone'`)
	var scopes []string
	if err := s.Write(context.Background(), func(w *WriteTx) error {
		var err error
		scopes, err = w.Account(a).RewindScopes()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"episode:g1:a:e1:early"}; !slices.Equal(scopes, want) {
		t.Fatalf("scopes folded again: %q; want %q", scopes, want)
	}
}
