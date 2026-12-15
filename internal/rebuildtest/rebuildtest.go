// Package rebuildtest holds the rebuild invariant (PROTOCOL §6.11) the tests of
// every package that writes account state end with: rebuilding an account
// from its archive reproduces its published records with their provenance
// and its whole derived state, and appends no commit. On a compacted
// account (PROTOCOL §17.17, "Rebuild and the witness") the invariant is two:
// every scope's refold from its kept rows equals its records, and the
// rebuild, from the replay base advanced to the head, reproduces them.
package rebuildtest

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// Check runs the invariant on one account.
func Check(t testing.TB, svc *protocol.Service, account string) {
	t.Helper()
	check(t, svc, account, false)
}

// CheckOlderArchive is Check for a copy of a server's database, which may have
// been written by a server whose fetches did not list all the identity
// evidence they record: an item a fetch wrote no record of (a repeated item,
// for example) left an evidence row, by the podcast's identity node, that no
// archived entry names and a rebuild cannot derive (PROTOCOL §9.7). Such rows,
// present before the rebuild and absent after it, are left out of the
// comparison and counted, and the count is returned and logged; every other
// difference fails as in Check, so a rebuild that adds, changes or loses any
// other row still fails it. Tests use Check, which tolerates none.
func CheckOlderArchive(t testing.TB, svc *protocol.Service, account string) int {
	t.Helper()
	return check(t, svc, account, true)
}

func check(t testing.TB, svc *protocol.Service, account string, older bool) (tolerated int) {
	t.Helper()
	if t.Failed() || t.Skipped() {
		return 0
	}
	ctx := context.Background()
	// A store closed before the check fails it too: the check runs on the
	// store the test ends with, before it closes.
	before, err := svc.Store.DerivedState(ctx, account)
	if err != nil {
		t.Errorf("rebuild invariant: %v", err)
		return 0
	}
	headBefore := head(t, svc.Store, account)
	ranksInCausalOrder(t, svc.Store, account, "before the rebuild")
	refoldEveryScope(t, svc, account)
	report, err := svc.Rebuild(ctx, account)
	after, derr := svc.Store.DerivedState(ctx, account)
	if derr != nil {
		t.Errorf("rebuild invariant: %v", derr)
		return 0
	}
	ranksInCausalOrder(t, svc.Store, account, "after the rebuild")
	switch {
	case err != nil:
		t.Errorf("rebuild invariant: %v\n%s", err, Describe(report))
	case report.Committed || len(report.Changed) > 0:
		t.Errorf("rebuild invariant: the rebuild changed published records\n%s", Describe(report))
	default:
		t.Logf("rebuild invariant: ok (%d facts, %d decisions, %v)", report.Facts, report.Decisions, report.Duration)
	}
	if h := head(t, svc.Store, account); h != headBefore && !report.Committed {
		t.Errorf("rebuild invariant: the head moved from %d to %d without a commit", headBefore, h)
	}
	if !report.Committed {
		if older {
			if tolerated = dropUnarchivedEvidence(before, after); tolerated > 0 {
				t.Logf("rebuild invariant: %d fetch evidence rows no archived entry names (written before fetches listed their evidence)", tolerated)
			}
		}
		if diff := Diff(before, after); diff != "" {
			t.Errorf("rebuild invariant: derived state differs after the rebuild:\n%s", diff)
		}
	}
	if os.Getenv("NTP_BASE_CHECK") != "" {
		CheckBase(t, svc, account)
	}
	return tolerated
}

// refoldEveryScope checks, on a compacted account, that every scope's
// refold from its kept rows (decoded from their compact form) equals its
// records.
func refoldEveryScope(t testing.TB, svc *protocol.Service, account string) {
	t.Helper()
	ctx := context.Background()
	if err := svc.Store.Write(ctx, func(tx *storage.WriteTx) error {
		acct := tx.Account(account)
		if compacted, err := acct.HasCompactedBodies(); err != nil || !compacted {
			return err
		}
		namespace, err := acct.Namespace()
		if err != nil {
			return err
		}
		scopes, err := acct.ScopesWithPrefix("")
		if err != nil {
			return err
		}
		differ, err := protocol.SampleRefold(acct, account, namespace, svc.Now().UnixMilli(), scopes)
		if err != nil {
			return err
		}
		if len(differ) > 0 {
			t.Errorf("rebuild invariant: the refold of %d of %d scopes differs from their records: %v", len(differ), len(scopes), differ)
		}
		return nil
	}); err != nil {
		t.Errorf("rebuild invariant: refolding every scope: %v", err)
	}
}

// ranksInCausalOrder checks that the account's causal nodes in rank order
// are their causal order, the order a snapshot sends them in.
func ranksInCausalOrder(t testing.TB, store *storage.Store, account, when string) {
	t.Helper()
	var differs string
	if err := store.Read(context.Background(), func(r *storage.ReadTx) error {
		var err error
		differs, err = r.Account(account).RankOrderDiffers()
		return err
	}); err != nil {
		t.Errorf("rebuild invariant: causal order %s: %v", when, err)
	} else if differs != "" {
		t.Errorf("rebuild invariant: %s, the nodes in rank order are not their causal order: %s", when, differs)
	}
}

func head(t testing.TB, store *storage.Store, account string) int64 {
	var seq int64
	if err := store.Read(context.Background(), func(r *storage.ReadTx) error {
		h, err := r.Account(account).Head()
		seq = h.Seq
		return err
	}); err != nil {
		t.Errorf("rebuild invariant: head: %v", err)
	}
	return seq
}

// Describe lists a rebuild report's counts, mismatches and changed records.
func Describe(r protocol.RebuildReport) string {
	var b strings.Builder
	fmt.Fprintf(&b, "  %d facts, %d decisions (%d made again, %d admitted), lost rows %d\n", r.Facts, r.Decisions, r.Consumed, r.Admitted, r.LostRows)
	for _, m := range r.Mismatches {
		fmt.Fprintf(&b, "  mismatch: %s\n", m)
	}
	for _, u := range r.Unsupported {
		fmt.Fprintf(&b, "  unsupported: %s\n", u)
	}
	for i, rec := range r.Changed {
		if i == 20 {
			fmt.Fprintf(&b, "  … %d more changed records\n", len(r.Changed)-20)
			break
		}
		c, _ := contract.Canonical(rec.Object())
		fmt.Fprintf(&b, "  changed: %s\n", c)
	}
	return b.String()
}

// dropUnarchivedEvidence removes from before the evidence rows a rebuild
// cannot derive from an older archive: rows of a server fetch (by a podcast's
// identity node) that the rebuild does not have. It returns how many it
// removed.
func dropUnarchivedEvidence(before, after map[string][]string) int {
	creating := map[string]bool{}
	for _, row := range before["podcasts"] {
		if v, ok := field(row, "creating_op"); ok {
			creating[v] = true
		}
	}
	kept := []string{}
	dropped := 0
	for _, row := range before["identity_occurrences"] {
		if _, ok := slices.BinarySearch(after["identity_occurrences"], row); !ok {
			if node, _ := field(row, "node_id"); creating[node] {
				dropped++
				continue
			}
		}
		kept = append(kept, row)
	}
	before["identity_occurrences"] = kept
	return dropped
}

func field(row, name string) (string, bool) {
	for _, f := range strings.Fields(row) {
		if v, ok := strings.CutPrefix(f, name+"="); ok {
			return v, true
		}
	}
	return "", false
}

// Diff lists the rows that differ per table (a few each).
func Diff(before, after map[string][]string) string {
	var tables []string
	for t := range before {
		tables = append(tables, t)
	}
	slices.Sort(tables)
	var out []string
	for _, table := range tables {
		b, a := before[table], after[table]
		if slices.Equal(a, b) {
			continue
		}
		out = append(out, fmt.Sprintf("  %s: %d rows before, %d after", table, len(b), len(a)))
		shown := 0
		for _, x := range b {
			if _, ok := slices.BinarySearch(a, x); !ok && shown < 3 {
				out = append(out, "    - "+x)
				shown++
			}
		}
		shown = 0
		for _, x := range a {
			if _, ok := slices.BinarySearch(b, x); !ok && shown < 3 {
				out = append(out, "    + "+x)
				shown++
			}
		}
	}
	return strings.Join(out, "\n")
}

// CheckBase runs the replay base's equivalence (PROTOCOL §17.13) on one
// account: in a copy of the store, a base built at a commit F of the
// account's log, and one moved forward from an earlier F in a second
// advance, each continued to the head, give the account's derived state
// exactly, and publish nothing. The floors are the log's first commit, its
// middle, its last but one and its head. Building the base runs the
// replay with the archive fenced: a read outside a recording accessor
// fails it.
func CheckBase(t testing.TB, svc *protocol.Service, account string) {
	checkBase(t, svc, account, false)
}

// CheckDirtyEndPass is CheckBase with bases at the first, middle and last
// commits, deriving from each twice, comparing every row with the main
// file's: once with the dirty end pass, once refolding every scope. Neither
// may write anything (the dirty end pass equals refoldAll, the full queue
// publication and the full record comparison, PROTOCOL §17.14).
func CheckDirtyEndPass(t testing.TB, svc *protocol.Service, account string) {
	checkBase(t, svc, account, true)
}

func checkBase(t testing.TB, svc *protocol.Service, account string, both bool) {
	t.Helper()
	if t.Failed() || t.Skipped() {
		return
	}
	ctx := context.Background()
	commits, err := svc.Store.CommitPositions(ctx, account)
	if err != nil {
		t.Errorf("base equivalence: %v", err)
		return
	}
	if len(commits) == 0 {
		return
	}
	pick := map[storage.Revision]bool{}
	var floors []storage.Revision
	for _, i := range []int{0, len(commits) / 2, len(commits) - 2, len(commits) - 1} {
		if i >= 0 && !pick[commits[i]] {
			pick[commits[i]] = true
			floors = append(floors, commits[i])
		}
	}
	type plan struct {
		name string
		at   []storage.Revision
	}
	var plans []plan
	for _, f := range floors {
		plans = append(plans, plan{fmt.Sprintf("F=%d:%d", f.Epoch, f.Seq), []storage.Revision{f}})
	}
	if testing.Short() {
		plans = nil // the short size: the two-advance plan alone, or the head
		if len(floors) < 3 {
			plans = append(plans, plan{fmt.Sprintf("F=%d:%d", floors[len(floors)-1].Epoch, floors[len(floors)-1].Seq), floors[len(floors)-1:]})
		}
	}
	if len(floors) >= 3 {
		plans = append(plans, plan{fmt.Sprintf("F=%d:%d then %d:%d", floors[1].Epoch, floors[1].Seq, floors[2].Epoch, floors[2].Seq),
			[]storage.Revision{floors[1], floors[2]}})
	}
	for _, p := range plans {
		dir := t.TempDir()
		staged, err := svc.Store.StageCopy(ctx, dir)
		if err != nil {
			t.Errorf("base equivalence: copying the store: %v", err)
			return
		}
		cs := &protocol.Service{Store: staged, Registry: svc.Registry, Box: svc.Box, Now: svc.Now, Random: svc.Random, StagingThreshold: -1}
		func() {
			defer staged.Close()
			// The copy's main file records the account's own base, whose
			// file the copy lacks: each plan builds its own.
			if err := staged.Write(ctx, func(tx *storage.WriteTx) error { return tx.Account(account).DropBaseState() }); err != nil {
				t.Errorf("base equivalence %s: %v", p.name, err)
				return
			}
			before, err := staged.DerivedState(ctx, account)
			if err != nil {
				t.Errorf("base equivalence %s: %v", p.name, err)
				return
			}
			for _, f := range p.at {
				rep, err := cs.AdvanceBaseIgnoringFreezeForTest(ctx, account, f)
				if err != nil {
					t.Errorf("base equivalence %s: the base at %d:%d: %v", p.name, f.Epoch, f.Seq, err)
					return
				}
				t.Logf("base equivalence %s: the base at %d:%d holds %d waiting entries, %d read-set rows, %d consumed marks",
					p.name, f.Epoch, f.Seq, rep.Waiting, rep.Reads, rep.Consumed)
			}
			report, err := cs.RebuildFromBaseCheckedForTest(ctx, account, false)
			if err != nil {
				t.Errorf("base equivalence %s: deriving from the base: %v\n%s", p.name, err, Describe(report))
				return
			}
			if both {
				all, err := cs.RebuildFromBaseCheckedForTest(ctx, account, true)
				if err != nil || all.Written > 0 || all.Committed {
					t.Errorf("base equivalence %s: refolding every scope wrote %d rows: %v\n%s", p.name, all.Written, err, Describe(all))
				}
			}
			after, err := staged.DerivedState(ctx, account)
			if err != nil {
				t.Errorf("base equivalence %s: %v", p.name, err)
				return
			}
			if report.Committed || len(report.Changed) > 0 || report.Written > 0 {
				t.Errorf("base equivalence %s: deriving from the base changed %d rows and published records\n%s", p.name, report.Written, Describe(report))
			}
			if diff := Diff(before, after); diff != "" {
				t.Errorf("base equivalence %s: derived state differs from the full replay's:\n%s", p.name, diff)
			}
		}()
	}
}
