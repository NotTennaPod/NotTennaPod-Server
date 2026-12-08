package ops

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// A recovery from the restored state (storage/rewind.go) touches only its
// own account: SQLite gives a row's rowid, once the row is gone, to the next
// row inserted, whatever its account, and the other account's rows stay
// byte for byte as they were. And it folds again everything the entries it
// joins can change, as the full replay does.

// secondAccount is another account on the env's store, with devices of its
// own. Its svc is the env's at creation: set it again after a restore or a
// reopen.
func (e *env) secondAccount(t *testing.T) *env {
	t.Helper()
	o := &env{t: t, svc: e.svc, devices: map[string]*device{}, clock: e.clock}
	if err := e.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		a, err := tx.CreateAccount()
		o.account, o.namespace = a.ID, a.Namespace
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return o
}

// accountRows dumps every row of the account in every account table, with
// its rowid.
func accountRows(t *testing.T, e *env) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		ctx, tx := storage.RawReadForTesting(r)
		tables, err := queryList(ctx, tx, `SELECT name FROM sqlite_master m WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
			AND EXISTS (SELECT 1 FROM pragma_table_info(m.name) WHERE name = 'account_id') ORDER BY name`)
		if err != nil {
			return err
		}
		for _, table := range tables {
			var noRowid int
			if err := tx.QueryRowContext(ctx, `SELECT sql LIKE '%WITHOUT ROWID%' FROM sqlite_master WHERE name = ?`, table).Scan(&noRowid); err != nil {
				return err
			}
			q := `SELECT rowid, * FROM "` + table + `" WHERE account_id = ? ORDER BY rowid`
			if noRowid != 0 {
				q = `SELECT * FROM "` + table + `" WHERE account_id = ?` // ordered by its key
			}
			rows, err := tx.QueryContext(ctx, q, e.account)
			if err != nil {
				return err
			}
			cols, _ := rows.Columns()
			for rows.Next() {
				vals := make([]any, len(cols))
				ptrs := make([]any, len(cols))
				for i := range vals {
					ptrs[i] = &vals[i]
				}
				if err := rows.Scan(ptrs...); err != nil {
					rows.Close()
					return err
				}
				parts := make([]string, len(cols))
				for i, v := range vals {
					if b, ok := v.([]byte); ok {
						v = "x" + hex.EncodeToString(b)
					}
					parts[i] = fmt.Sprintf("%s=%v", cols[i], v)
				}
				out[table] = append(out[table], strings.Join(parts, " "))
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func sameRows(t *testing.T, when string, want, got map[string][]string) {
	t.Helper()
	for table := range want {
		if !slices.Equal(want[table], got[table]) {
			t.Fatalf("%s: the other account's %s rows changed:\n  before %v\n  after  %v", when, table, want[table], got[table])
		}
	}
	for table := range got {
		if _, ok := want[table]; !ok {
			t.Fatalf("%s: the other account has new %s rows: %v", when, table, got[table])
		}
	}
}

// twoAccounts is account A (the env's: a podcast, two episodes favorited)
// and account B on the same server (its own podcast, one favorite), a backup,
// a day of A's the backup lacks, and the restore. A's last write before the
// backup is its episode's record, the records table's last row.
type twoAccounts struct {
	*listenEnv
	b           *env
	a, bd       *device
	bp, bg      string
	lost        []replicaCommit
	refs, bRefs []map[string]any
}

func newTwoAccounts(t *testing.T) *twoAccounts {
	t.Helper()
	l := newListenEnv(t)
	x := &twoAccounts{listenEnv: l, a: l.device("A")}
	x.b = l.secondAccount(t)
	x.bd = x.b.device("B1")
	x.bp, x.bg, _ = subscribeOne(t, x.b, x.bd)
	for _, g := range []string{"one", "two", "three", "four"} {
		x.refs = append(x.refs, l.episodeRef(l.p, l.g, g))
		x.bRefs = append(x.bRefs, x.b.episodeRef(x.bp, x.bg, "b-"+g))
	}
	x.b.pushOK(t, x.bd, x.b.lfact(x.bd, "favorite.set", x.bRefs[0], map[string]any{"on": true}), "applied")
	l.pushOK(t, x.a, l.lfact(x.a, "favorite.set", x.refs[1], map[string]any{"on": true}), "applied")
	l.pushOK(t, x.a, l.lfact(x.a, "favorite.set", x.refs[0], map[string]any{"on": true}), "applied")
	backup := l.backup(t)
	atBackup := l.headSeq(t)
	l.clock += minute
	l.pushOK(t, x.a, l.lfact(x.a, "favorite.set", x.refs[2], map[string]any{"on": true}), "applied")
	l.pushOK(t, x.a, l.lfact(x.a, "episode.mark_played", x.refs[3], map[string]any{"reset_position": true}), "applied")
	x.lost = l.logCommits(t, atBackup)
	l.restore(t, backup)
	x.b.svc = l.svc
	x.a = l.successor(t, x.a)
	t.Cleanup(func() { checkRebuild(t, l.svc, x.b.account) })
	return x
}

// pushB pushes one of B's facts.
func (x *twoAccounts) pushB(t *testing.T, typ string, ref map[string]any, payload map[string]any) {
	t.Helper()
	x.b.clock = x.clock
	x.b.pushOK(t, x.bd, x.b.lfact(x.bd, typ, ref, payload), "applied")
}

// recoverA uploads A's lost day and checks that B's rows are as they were
// and A's state is the full replay's.
func (x *twoAccounts) recoverA(t *testing.T) {
	t.Helper()
	before := accountRows(t, x.b)
	r, _ := x.startRecovery(t, x.a, nil)
	if st := statuses(r.upload(t, entries(x.lost))); st["joined"] == 0 {
		t.Fatalf("A's upload: %v", st)
	}
	sameRows(t, "after A's recovery", before, accountRows(t, x.b))
	x.fullDerivationAgrees(t, "after A's recovery")
}

// After the restore A removes rows: its last records go with an
// unsubscription (present at the base), or a record it made since goes again
// (absent at the base). B's next writes take their rowids. A's recovery
// leaves every row of B's as it was.
func TestRecoveryLeavesAnotherAccountsRowsAsTheyAre(t *testing.T) {
	for _, how := range []string{"a row the base had", "a row made since"} {
		t.Run(how, func(t *testing.T) {
			x := newTwoAccounts(t)
			w := x.device("W")
			x.clock += minute
			if how == "a row made since" {
				x.pushOK(t, w, x.lfact(w, "favorite.set", x.refs[3], map[string]any{"on": true}), "applied")
			}
			x.pushOK(t, w, x.fact(w, "podcast.unsubscribe", nil, podTarget(x.p, x.g), map[string]any{}), "applied")
			x.pushB(t, "favorite.set", x.bRefs[1], map[string]any{"on": true})
			x.pushB(t, "episode.mark_played", x.bRefs[2], map[string]any{"reset_position": true})
			x.recoverA(t)
		})
	}
}

// Interleaved writes of both accounts after the restore, in random orders:
// A's recovery leaves B's rows byte for byte as they were, and A's state is
// the full replay's.
func TestRecoveryAmidAnotherAccountsWritesLeavesThemAsTheyAre(t *testing.T) {
	for seed := uint64(1); seed <= 6; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 11))
			x := newTwoAccounts(t)
			w := x.device("W")
			subscribed := true
			for i := 0; i < 14; i++ {
				x.clock += minute
				n := rng.IntN(len(x.refs))
				on := map[string]any{"on": rng.IntN(2) == 0}
				switch rng.IntN(5) {
				case 0:
					x.pushB(t, "favorite.set", x.bRefs[n], on)
				case 1:
					x.pushB(t, "episode.mark_played", x.bRefs[n], map[string]any{"reset_position": true})
				case 2:
					if subscribed && rng.IntN(3) == 0 {
						x.pushOK(t, w, x.fact(w, "podcast.unsubscribe", nil, podTarget(x.p, x.g), map[string]any{}), "applied")
						subscribed = false
						continue
					}
					fallthrough
				case 3:
					if subscribed {
						x.pushOK(t, w, x.lfact(w, "favorite.set", x.refs[n], on), "applied")
					}
				default:
					if subscribed {
						x.pushOK(t, w, x.lfact(w, "episode.mark_unplayed", x.refs[n], map[string]any{}), "applied")
					}
				}
			}
			x.recoverA(t)
		})
	}
}

// A device re-subscribes (opening a new generation) after another
// unsubscribed, both on the day the backup lacks; only the re-subscription
// is recovered. The earlier generation, still open, is no longer the live
// one: its episodes show the new one's state, as the full replay folds them.
func TestRecoveryOpeningAGenerationFoldsTheEarlierOnesAgain(t *testing.T) {
	l := newListenEnv(t)
	a, b := l.device("A"), l.device("B")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	q := l.lfact(a, "episode.mark_played", l.episodeRef(l.p, l.g, "two"), map[string]any{"reset_position": true})
	l.pushOK(t, a, q, "applied")
	backup := l.backup(t)
	atBackup := l.headSeq(t)
	l.clock += minute
	l.pushOK(t, a, l.fact(a, "podcast.unsubscribe", nil, podTarget(l.p, l.g), map[string]any{}), "applied")
	l.clock += minute
	l.pushOK(t, b, l.fact(b, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://example.com/feed",
		"observed": map[string]any{"podcast_id": l.p, "generation_id": l.g, "state": "removed"}}), "applied")
	lost := l.logCommits(t, atBackup)
	if len(lost) != 2 {
		t.Fatalf("%d lost commits", len(lost))
	}
	l.restore(t, backup)
	b2 := l.successor(t, b)
	_, rewound0 := derivations(t)
	r, _ := l.startRecovery(t, b2, nil)
	if st := statuses(r.upload(t, entries(lost[1:]))); st["joined"] == 0 {
		t.Fatalf("B's upload: %v", st)
	}
	if _, rewound := derivations(t); rewound-rewound0 != 1 {
		t.Fatalf("%d derivations from the restored state; want 1", rewound-rewound0)
	}
	l.fullDerivationAgrees(t, "after the re-subscription without its unsubscription")
}

func queryList(ctx context.Context, tx *sql.Tx, q string, args ...any) ([]string, error) {
	rows, err := tx.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}
