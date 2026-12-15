package ops

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/rebuildtest"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// The replay base at F (PROTOCOL §17.13): its floor guard, its advance's
// crash safety, its freeze and its inputs.

// headRevision is the account's head as a revision.
func (e *env) headRevision() storage.Revision {
	h := e.head()
	return storage.Revision{Epoch: h.Epoch, Seq: h.Seq}
}

// advanceBase moves the account's replay base to at.
func (e *env) advanceBase(t *testing.T, at storage.Revision) protocol.BaseReport {
	t.Helper()
	rep, err := e.svc.AdvanceBase(context.Background(), e.account, at)
	if err != nil {
		t.Fatalf("advancing the base to %d:%d: %v", at.Epoch, at.Seq, err)
	}
	return rep
}

// markCompacted makes the account compacted, as its first compaction's run
// record does (PROTOCOL §17.1): the floor guard applies from then on.
func (e *env) markCompacted(t *testing.T) {
	t.Helper()
	if err := e.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		return tx.Account(e.account).MarkCompactedForTesting(e.svc.Now().UnixMilli())
	}); err != nil {
		t.Fatal(err)
	}
}

// baseState is what the main file records of the account's base.
func (e *env) baseState(t *testing.T) (storage.BaseState, bool) {
	t.Helper()
	var st storage.BaseState
	var ok bool
	if err := e.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		var err error
		st, ok, err = tx.Account(e.account).BaseState()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return st, ok
}

func archived(t *testing.T, e *env, op string) bool {
	t.Helper()
	found := false
	if err := e.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		_, err := tx.Account(e.account).Fact(op)
		if errors.Is(err, storage.ErrNotFound) {
			return nil
		}
		found = err == nil
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return found
}

// TestFloorGuardCasesABC: once the base is at F, a recovery join that would
// add an entry at or before F (guard a) or replace the receipt of a fact
// whose receipt is at or before F (guard b) is refused, entry by entry,
// with before_floor and reason "floor": nothing changes, and the account
// equals the twin that never received it. (Guard c, a recorded subject
// read, is TestFloorGuardSubjectReads in internal/protocol.)
func TestFloorGuardCasesABC(t *testing.T) {
	t.Run("a lost entry at or before F", func(t *testing.T) {
		l := newListenEnv(t)
		a, b := l.device("A"), l.device("B")
		two, three := l.episodeRef(l.p, l.g, "two"), l.episodeRef(l.p, l.g, "three")
		l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
		backup := l.backup(t)
		atBackup := l.headSeq(t)
		l.clock += minute
		mark := l.lfact(a, "episode.mark_played", two, map[string]any{"reset_position": true})
		l.pushOK(t, a, mark, "applied")
		lost := l.logCommits(t, atBackup)
		l.restore(t, backup)
		b2 := l.successor(t, b)
		l.clock += minute
		l.pushOK(t, b2, l.lfact(b2, "favorite.set", three, map[string]any{"on": true}), "applied")
		// The lost timeline's entries sort before the restored timeline's
		// commits: with the base at the head, every one is at or before F
		// (the owner ended the recovery, so F moves).
		l.endRecovery(t)
		l.advanceBase(t, l.headRevision())
		l.markCompacted(t) // the floor guard is a compacted account's
		twin, head := l.records(), l.headSeq(t)
		rb, _ := l.startRecovery(t, b2, nil)
		resp := rb.upload(t, entries(lost))
		for _, r := range resp.Results {
			if r.Status != "before_floor" || r.Reason != "floor" {
				t.Errorf("%s %s: %s %q, want before_floor floor", r.Kind, r.ID, r.Status, r.Reason)
			}
		}
		if len(resp.Results) == 0 {
			t.Fatal("nothing uploaded")
		}
		sameRecords(t, twin, l.records())
		if l.headSeq(t) != head {
			t.Errorf("a refused upload appended a commit")
		}
		if archived(t, l.env, mark["op_id"].(string)) {
			t.Errorf("the refused fact is archived")
		}
	})
	t.Run("a receipt replacing one at or before F", func(t *testing.T) {
		l := newListenEnv(t)
		a := l.device("A")
		two := l.episodeRef(l.p, l.g, "two")
		backup := l.backup(t)
		atBackup := l.headSeq(t)
		l.clock += minute
		mark := l.lfact(a, "episode.mark_played", two, map[string]any{"reset_position": true})
		l.pushOK(t, a, mark, "applied")
		lost := l.logCommits(t, atBackup)
		l.restore(t, backup)
		// A pushes the same fact again on the restored timeline: a provisional
		// receipt, which the base then has at or before F.
		a2 := l.successor(t, a)
		a2.seq = 0
		if r := l.push(a2, mark); outcome(r[0]) != "applied" {
			t.Fatalf("the provisional push: %s", outcome(r[0]))
		}
		l.endRecovery(t)
		l.advanceBase(t, l.headRevision())
		l.markCompacted(t) // the floor guard is a compacted account's
		twin, head := l.records(), l.headSeq(t)
		rb, _ := l.startRecovery(t, a2, nil)
		resp := rb.upload(t, own(lost, a))
		if len(resp.Results) != 1 || resp.Results[0].Status != "before_floor" || resp.Results[0].Reason != "floor" {
			t.Fatalf("the original receipt: %+v, want before_floor floor", resp.Results)
		}
		sameRecords(t, twin, l.records())
		if l.headSeq(t) != head {
			t.Errorf("a refused upload appended a commit")
		}
	})
}

// TestGuardSilentInsideGuarantee: a restore of a backup whose head is at or
// after F (inside the restore guarantee, PROTOCOL §17.14) refuses nothing:
// every lost change rejoins at its place and the account equals the run
// that was never restored, whether it derives from the restore checkpoint
// or, once the restored server was written and the checkpoint is gone, from
// the replay base.
func TestGuardSilentInsideGuarantee(t *testing.T) {
	for _, fromBase := range []bool{false, true} {
		name := "from the restore checkpoint"
		if fromBase {
			name = "from the base"
		}
		t.Run(name, func(t *testing.T) {
			l := newListenEnv(t)
			a, b, c := l.device("A"), l.device("B"), l.device("C")
			two, three, four := l.episodeRef(l.p, l.g, "two"), l.episodeRef(l.p, l.g, "three"), l.episodeRef(l.p, l.g, "four")
			l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
			l.advanceBase(t, l.headRevision())
			l.clock += minute
			l.pushOK(t, b, l.lfact(b, "favorite.set", three, map[string]any{"on": true}), "applied")
			backup := l.backup(t)
			atBackup := l.headSeq(t)
			l.clock += minute
			l.pushOK(t, a, l.lfact(a, "episode.mark_played", two, map[string]any{"reset_position": true}), "applied")
			l.clock += minute
			l.pushOK(t, c, l.lfact(c, "favorite.set", l.ref, map[string]any{"on": false}), "applied")
			lost := l.logCommits(t, atBackup)
			want := l.records() // the run without a restore
			l.restore(t, backup)
			if _, ok := l.baseState(t); !ok {
				t.Fatal("the restore lost the replay base")
			}
			b2 := l.successor(t, b)
			if fromBase {
				// A write on the restored timeline, then a restart.
				l.clock += minute
				l.pushOK(t, b2, l.lfact(b2, "favorite.set", four, map[string]any{"on": true}), "applied")
				if err := l.svc.Store.Close(); err != nil {
					t.Fatal(err)
				}
				l.reopen(t)
				// Without the restore checkpoint, it derives from the base.
				if err := l.svc.Store.RemoveRestoreCheckpoint(); err != nil {
					t.Fatal(err)
				}
			}
			based := protocol.RecoveryBaseDerivations()
			rb, _ := l.startRecovery(t, b2, nil)
			resp := rb.upload(t, entries(lost))
			for _, r := range resp.Results {
				if r.Status != "joined" {
					t.Errorf("%s %s: %s %q, want joined", r.Kind, r.ID, r.Status, r.Reason)
				}
			}
			if got := protocol.RecoveryBaseDerivations() - based; fromBase && got != 1 || !fromBase && got != 0 {
				t.Errorf("%d derivations from the base", got)
			}
			// Every record of the run without a restore is back (the restored
			// timeline's own write adds one).
			got := l.records()
			for k, v := range want {
				if got[k] != v {
					t.Errorf("%s: %s, want %s", k, got[k], v)
				}
			}
			report, err := l.svc.Rebuild(context.Background(), l.account)
			if err != nil || report.Committed {
				t.Errorf("the full rebuild after the recovery: %v %s", err, rebuildtest.Describe(report))
			}
		})
	}
}

// TestBaseAdvanceCrashBoundary: a stop after the main file records an
// advance, and one after the base file commits its new position but before
// the main file does; the next start forgets the first (the base file still
// holds the recorded position) and completes the second, and either way the
// base continued to the head equals the full replay.
func TestBaseAdvanceCrashBoundary(t *testing.T) {
	for _, point := range []string{"recorded", "committed"} {
		t.Run(point, func(t *testing.T) {
			l := newListenEnv(t)
			a := l.device("A")
			l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
			first := l.headRevision()
			l.advanceBase(t, first)
			l.clock += minute
			l.pushOK(t, a, l.lfact(a, "episode.mark_played", l.ref, map[string]any{"reset_position": true}), "applied")
			second := l.headRevision()
			stop := errors.New("stopped")
			protocol.SetBaseFaultForTest(func(p string) error {
				if p == point {
					return stop
				}
				return nil
			})
			_, err := l.svc.AdvanceBase(context.Background(), l.account, second)
			protocol.SetBaseFaultForTest(nil)
			if !errors.Is(err, stop) {
				t.Fatalf("the advance: %v", err)
			}
			if err := l.svc.Store.Close(); err != nil {
				t.Fatal(err)
			}
			l.reopen(t)
			st, ok := l.baseState(t)
			want := first
			if point == "committed" {
				want = second
			}
			if !ok || st.At != want {
				t.Fatalf("after the start the main file records the base at %v (%v), want %v", st.At, ok, want)
			}
			if _, _, running := baseAdvance(t, l.env); running {
				t.Errorf("an advance is still recorded as running")
			}
			// Uploads are not held back by a forgotten advance, and the base
			// moves on.
			l.advanceBase(t, second)
			rebuildtest.CheckBase(t, l.svc, l.account)
			if _, err := l.svc.RebuildFromBase(context.Background(), l.account); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func baseAdvance(t *testing.T, e *env) (from, to storage.Revision, ok bool) {
	t.Helper()
	if err := e.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		var err error
		from, to, ok, err = tx.Account(e.account).BaseAdvance()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return from, to, ok
}

// TestBaseFileMissingOrAheadIsDropped: a recorded base whose file is gone,
// and a base file the main file does not record (an advance it never
// recorded), are removed at start; the account then derives from its whole
// archive.
func TestBaseFileMissingOrAheadIsDropped(t *testing.T) {
	l := newListenEnv(t)
	a := l.device("A")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	l.advanceBase(t, l.headRevision())
	path := l.svc.Store.BasePath(l.account, l.head().LogID)
	if err := l.svc.Store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	l.reopen(t)
	if _, ok := l.baseState(t); ok {
		t.Errorf("a base without its file is still recorded")
	}
	// A file nothing records.
	l.advanceBase(t, l.headRevision())
	if err := l.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		return tx.Account(l.account).DropBaseState()
	}); err != nil {
		t.Fatal(err)
	}
	if err := l.svc.Store.Close(); err != nil {
		t.Fatal(err)
	}
	l.reopen(t)
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("an unrecorded base file is kept: %v", err)
	}
}

// TestCompactedAccountWithoutItsBaseCannotGoAhead: a compacted account whose
// replay base file is gone (a partial restore, a removed file) has no
// history before F to derive from (PROTOCOL §17.14, "A derivation that
// cannot go ahead"): a returning device's lost entries are answered
// before_floor by the inventory and the upload, and the account's
// derivation answers ErrDerivationBlocked and changes nothing.
func TestCompactedAccountWithoutItsBaseCannotGoAhead(t *testing.T) {
	ctx := context.Background()
	l := newListenEnv(t)
	l.noRebuild = "it is compacted and has no base: nothing derives it"
	a := l.device("A")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	l.clock += minute
	l.pushOK(t, a, l.lfact(a, "episode.mark_played", l.ref, map[string]any{"reset_position": true}), "applied")
	f := l.headRevision()
	l.advanceBase(t, f)
	if rep := l.compactThrough(t, f, f.Seq); rep.Folded == 0 {
		t.Fatalf("nothing compacted")
	}
	compacted := l.backup(t)
	atBackup := l.headSeq(t)
	l.clock += minute
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": false}), "applied")
	lost := own(l.logCommits(t, atBackup), a)
	l.restore(t, compacted)
	path := l.svc.Store.BasePath(l.account, l.head().LogID)
	if err := l.svc.Store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	l.reopen(t)
	if _, ok := l.baseState(t); ok {
		t.Fatalf("a base without its file is still recorded")
	}
	a2 := l.successor(t, a)
	r, _ := l.startRecovery(t, a2, nil)
	for _, res := range r.inventory(t, []protocol.InventoryEntry{inventoryOf(lost[0])}, protocol.Version2) {
		if res.Status != "before_floor" {
			t.Errorf("the inventory answers the lost entry %s, want before_floor", res.Status)
		}
	}
	if st := statuses(r.uploadV2(t, lost, true)); st["before_floor"] != len(lost) {
		t.Errorf("the upload of the lost entries: %v; want every one before_floor", st)
	}
	want, head := l.records(), l.head()
	if _, err := l.svc.RebuildFromBase(ctx, l.account); !errors.Is(err, protocol.ErrDerivationBlocked) {
		t.Errorf("deriving the account answers %v, want ErrDerivationBlocked", err)
	}
	sameRecords(t, want, l.records())
	if got := l.head(); got.Seq != head.Seq || !bytes.Equal(got.Digest, head.Digest) {
		t.Errorf("the head moved from %d to %d", head.Seq, got.Seq)
	}
}

// TestFloorNeverMovesBack: F never moves back (PROTOCOL §17.6), is a commit
// of the account's chain at or before its head, and the dailies whose
// recorded head is off the current chain are ignored when F is computed.
func TestFloorNeverMovesBack(t *testing.T) {
	l := newListenEnv(t)
	a := l.device("A")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	early := l.headRevision()
	l.clock += minute
	l.pushOK(t, a, l.lfact(a, "episode.mark_played", l.ref, map[string]any{"reset_position": true}), "applied")
	late := l.headRevision()
	l.advanceBase(t, late)
	if _, err := l.svc.AdvanceBase(context.Background(), l.account, early); !errors.Is(err, protocol.ErrFloorBack) {
		t.Errorf("moving F back: %v, want ErrFloorBack", err)
	}
	if _, err := l.svc.AdvanceBase(context.Background(), l.account, storage.Revision{Epoch: late.Epoch, Seq: late.Seq + 5}); !errors.Is(err, protocol.ErrNotACommit) {
		t.Errorf("F past the head: %v, want ErrNotACommit", err)
	}
	if st, _ := l.baseState(t); st.At != late {
		t.Errorf("the base is at %v, want %v", st.At, late)
	}
	// RecoveryFloor: the oldest verified daily within 90 days on the chain;
	// one whose head is off the chain is ignored; never before the base's F.
	// 40 days on (commit times are the store's clock), every commit is older
	// than the log floor's 30 days.
	now := l.svc.Store.Now().Add(40 * 24 * time.Hour)
	var digestEarly []byte
	l.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		c, _, _ := tx.Account(l.account).CommitHeader(early.Seq)
		digestEarly = c.Digest
		return nil
	})
	floor := func(backups []protocol.FloorBackup) storage.Revision {
		var f storage.Revision
		if err := l.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
			var err error
			f, err = protocol.RecoveryFloor(tx.Account(l.account), now, backups)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return f
	}
	off := protocol.FloorBackup{Time: now.Add(-38 * 24 * time.Hour), Daily: true, Verified: true, Head: storage.Revision{Epoch: early.Epoch, Seq: early.Seq - 1},
		Digest: []byte("not the chain's digest at that seq")}
	on := protocol.FloorBackup{Time: now.Add(-37 * 24 * time.Hour), Daily: true, Verified: true, Head: early, Digest: digestEarly}
	if f := floor([]protocol.FloorBackup{off, on}); f != late {
		t.Errorf("F with a daily at the early commit and the base at the late one: %v, want %v (never back)", f, late)
	}
	if err := l.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error { return tx.Account(l.account).DropBaseState() }); err != nil {
		t.Fatal(err)
	}
	if f := floor([]protocol.FloorBackup{off, on}); f != early {
		t.Errorf("F with an off-chain daily and one at the early commit: %v, want %v", f, early)
	}
	if f := floor([]protocol.FloorBackup{off}); f != (storage.Revision{}) {
		t.Errorf("F with only an off-chain daily and no commit 90 days old: %v, want none", f)
	}
}

// TestFreezeFloorOnRecoveryOpen: the base does not move while a recovery of
// the account after a restore is open (PROTOCOL §17.6); once the owner ends
// it, it does.
func TestFreezeFloorOnRecoveryOpen(t *testing.T) {
	l := newListenEnv(t)
	a := l.device("A")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	backed := l.headRevision()
	l.restore(t, l.backup(t)) // the restore opens the account's recovery
	if _, err := l.svc.AdvanceBase(context.Background(), l.account, backed); !errors.Is(err, protocol.ErrBaseFrozen) {
		t.Fatalf("advancing during an open recovery: %v, want ErrBaseFrozen", err)
	}
	if _, ok := l.baseState(t); ok {
		t.Errorf("a frozen advance recorded a base")
	}
	l.endRecovery(t)
	l.advanceBase(t, backed)
}

// TestCloseDuringPendingDerivation: F does not move while an upload's
// derivation is pending (a stored recovery job), so accepted evidence is
// derived before F moves (PROTOCOL §17.14).
func TestCloseDuringPendingDerivation(t *testing.T) {
	l := newListenEnv(t)
	a := l.device("A")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	rec, _ := l.startRecovery(t, a, nil)
	rec.finish(t, true)
	job := storage.RecoveryJob{RecoveryID: rec.id, RequestKey: "k", InstallID: a.inst.InstallID, State: "queued", Request: []byte("x"),
		CredentialHash: []byte("h"), CredentialKind: "device", CreatedAt: l.clock}
	if err := l.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error { return tx.Account(l.account).PutRecoveryJob(job) }); err != nil {
		t.Fatal(err)
	}
	if _, err := l.svc.AdvanceBase(context.Background(), l.account, l.headRevision()); !errors.Is(err, protocol.ErrBaseFrozen) {
		t.Fatalf("advancing with a derivation pending: %v, want ErrBaseFrozen", err)
	}
	if err := l.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		return tx.Account(l.account).DeleteRecoveryJob(rec.id, "k")
	}); err != nil {
		t.Fatal(err)
	}
	l.advanceBase(t, l.headRevision())
}

// TestRebuildAfterInstallationCapabilityChange: a replay honours each
// receipt's outcome, so an installation that declares other capabilities
// later changes nothing derived from the base (PROTOCOL §17.13, "Inputs
// from outside the archive").
func TestRebuildAfterInstallationCapabilityChange(t *testing.T) {
	q := newQueueEnv(t, "E1", "E2", "E3")
	a := q.device("A")
	q.seed(t, a, "E1", "E2", "E3")
	q.advanceBase(t, q.headRevision())
	want := q.records()
	if err := q.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		return tx.Account(q.account).UpdateInstallationDevice(a.inst.InstallID, "A", "2", `[]`)
	}); err != nil {
		t.Fatal(err)
	}
	report, err := q.svc.RebuildFromBase(context.Background(), q.account)
	if err != nil {
		t.Fatal(err)
	}
	if report.Committed || len(report.Changed) > 0 {
		t.Errorf("a capability change altered what the base derives:\n%s", rebuildtest.Describe(report))
	}
	sameRecords(t, want, q.records())
	rebuildtest.CheckBase(t, q.svc, q.account)
}

// TestExternalInputsInventory checks the replay's inputs from outside the
// archive (docs/ARCHITECTURE.md, "Replay base"), each unable to change for
// entries before F: the namespace a base was built for is the account's,
// or deriving from it fails and changes nothing; the base is a replay of
// the library it names; and a base never holds a server choice drawn
// without a recorded one (ErrBaseDrew, checked by every build).
func TestExternalInputsInventory(t *testing.T) {
	l := newListenEnv(t)
	a := l.device("A")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	l.advanceBase(t, l.headRevision())
	want := l.records()
	// The namespace: written once with the account, never changed by any
	// operation; a base built for another is refused.
	if err := l.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		st, _, err := tx.Account(l.account).BaseState()
		if err != nil {
			return err
		}
		st.Namespace = "00000000-0000-4000-8000-0000000000ff"
		return tx.Account(l.account).PutBaseState(st)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := l.svc.RebuildFromBase(context.Background(), l.account); err == nil {
		t.Errorf("a base built for another namespace was derived from")
	}
	sameRecords(t, want, l.records())
	// The library: a base of another log is not on the account's chain.
	if err := l.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		st, _, err := tx.Account(l.account).BaseState()
		if err != nil {
			return err
		}
		st.Namespace, st.LogID = l.namespace, "00000000-0000-4000-8000-0000000000fe"
		return tx.Account(l.account).PutBaseState(st)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := l.svc.RebuildFromBase(context.Background(), l.account); err == nil {
		t.Errorf("a base of another library was derived from")
	}
	sameRecords(t, want, l.records())
	if err := l.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error { return tx.Account(l.account).DropBaseState() }); err != nil {
		t.Fatal(err)
	}
	// Transport provenance: the installation whose slot accepted a fact is
	// written once; a duplicate push from another installation does not
	// change it.
	b := l.device("B")
	f := l.lfact(a, "favorite.set", l.ref, map[string]any{"on": false})
	l.pushOK(t, a, f, "applied")
	if r := l.push(b, f); r[0].Status != "duplicate" {
		t.Fatalf("the duplicate: %+v", r[0])
	}
	if err := l.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		inst, ok, err := tx.Account(l.account).AcceptingInstallation(f["op_id"].(string))
		if err == nil && (!ok || inst.InstallID != a.inst.InstallID) {
			t.Errorf("the accepting installation is %q (%v), want A's", inst.InstallID, ok)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// TestDerivationForcedCompactedBodyRead: with the bodies at or before F gone
// (compaction's, here a test's pruning) a derivation from the base reads
// none of them; one that would read a gone body (a suffix fact's) fails
// and changes nothing (PROTOCOL §17.14).
func TestDerivationForcedCompactedBodyRead(t *testing.T) {
	l := newListenEnv(t)
	l.noRebuild = "its archive has bodies a test removed"
	a, b := l.device("A"), l.device("B")
	two := l.episodeRef(l.p, l.g, "two")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	at := l.headRevision()
	l.advanceBase(t, at)
	l.clock += minute
	mark := l.lfact(b, "episode.mark_played", two, map[string]any{"reset_position": true})
	l.pushOK(t, b, mark, "applied")
	want := l.records()
	rec, _ := l.startRecovery(t, a, nil)
	var pruned int
	if err := l.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		var err error
		pruned, err = tx.Account(l.account).PruneFactBodiesForTest(at, nil)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if pruned == 0 {
		t.Fatal("nothing pruned")
	}
	report, err := l.svc.RebuildFromBase(context.Background(), l.account)
	if err != nil {
		t.Fatalf("deriving from the base with the prefix's bodies gone: %v", err)
	}
	if report.Committed {
		t.Errorf("deriving from the base changed records:\n%s", rebuildtest.Describe(report))
	}
	sameRecords(t, want, l.records())
	// A suffix body gone: the derivation must read it, and fails.
	if err := l.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		_, err := tx.Account(l.account).PruneFactBodiesForTest(l.headRevision(), nil)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	head := l.headSeq(t)
	if _, err := l.svc.RebuildFromBase(context.Background(), l.account); !errors.Is(err, storage.ErrCompacted) {
		t.Fatalf("deriving with a needed body gone: %v, want ErrCompacted", err)
	}
	sameRecords(t, want, l.records())
	if l.headSeq(t) != head {
		t.Errorf("a failed derivation appended a commit")
	}
	_ = rec
}

// TestGuardSilentForAProposalRecoveredWithoutItsAdmission: a proposal a
// recovery joined without the admission its commit made (its phone uploads
// its own pushes, not the server's decisions) reads no decision beyond its
// own commit, so the base moves past it and records no read of the
// episode's admission: a later admission of the same episode, lost in a restore of a
// backup at F (inside the guarantee), joins at its place and nothing is
// refused (PROTOCOL §17.13 guard c). With the server placing a queue
// filing, the replay draws a position for an admission it then does not
// make, and the base still builds.
func TestGuardSilentForAProposalRecoveredWithoutItsAdmission(t *testing.T) {
	for _, action := range []string{"inbox", "queue"} {
		t.Run(action, func(t *testing.T) {
			c := newCatalogEnv(t, "E")
			a, b := c.device("A"), c.device("B")
			if action == "queue" {
				// Without the queue capability the server places the filing.
				for _, d := range []*device{a, b} {
					c.setCapabilities(t, d, `["favorites","history","inbox","statistics"]`)
				}
			}
			day := int64(86_400_000)
			c.pushOK(t, a, c.observe(a, map[string]int64{"E": c.clock - day}, "E"), "applied")
			first := c.backup(t)
			atFirst := c.headSeq(t)
			c.clock += minute
			c.pushOK(t, a, c.propose(a, "E", action, c.clock-day, c.clock-2*day), "applied")
			lost := c.logCommits(t, atFirst)
			c.restore(t, first)
			a2 := c.successor(t, a)
			r, _ := c.startRecovery(t, a2, nil)
			if st := statuses(r.upload(t, own(lost, a))); st["joined"] != 1 || len(st) != 1 {
				t.Fatalf("A's own pushes: %v", st)
			}
			r.finish(t, true)
			c.endRecovery(t)
			at := c.headRevision()
			if rep := c.advanceBase(t, at); rep.To != at || rep.HeldBy != "" || rep.Reads != 0 {
				t.Fatalf("the base is at %v (held by %q) with %d reads, want %v and none", rep.To, rep.HeldBy, rep.Reads, at)
			}
			second := c.backup(t)
			atSecond := c.headSeq(t)
			c.clock += minute
			c.pushOK(t, b, c.propose(b, "E", action, c.clock-day, c.clock-2*day), "applied")
			want := c.records()
			lost = c.logCommits(t, atSecond)
			c.restore(t, second)
			b2 := c.successor(t, b)
			rb, _ := c.startRecovery(t, b2, nil)
			for _, res := range rb.upload(t, entries(lost)).Results {
				if res.Status != "joined" {
					t.Errorf("%s %s: %s %q, want joined", res.Kind, res.ID, res.Status, res.Reason)
				}
			}
			got := c.records()
			for k, v := range want {
				if got[k] != v {
					t.Errorf("%s: %s, want %s", k, got[k], v)
				}
			}
		})
	}
}

// TestFloorGuardOnCompactedPrefix: with the bodies at or before F gone (a
// test's pruning stands for compaction), a recovery upload that meets a
// fact there still answers entry by entry from the archive's metadata: an
// earlier receipt replacing its receipt is before_floor, its own receipt
// known, a decision with its ID a conflict; nothing changes.
func TestFloorGuardOnCompactedPrefix(t *testing.T) {
	l := newListenEnv(t)
	l.noRebuild = "its archive has bodies a test removed"
	a := l.device("A")
	two := l.episodeRef(l.p, l.g, "two")
	var decision map[string]any
	for _, x := range entries(l.logCommits(t, 0)) {
		if x.Decision != nil {
			decision = maps.Clone(x.Decision)
			break
		}
	}
	if decision == nil {
		t.Fatal("no decision to copy")
	}
	backup := l.backup(t)
	atBackup := l.headSeq(t)
	l.clock += minute
	mark := l.lfact(a, "episode.mark_played", two, map[string]any{"reset_position": true})
	l.pushOK(t, a, mark, "applied")
	lost := l.logCommits(t, atBackup)
	l.restore(t, backup)
	// A pushes the same fact again on the restored timeline: a provisional
	// receipt, at or before F once the base is at the head.
	a2 := l.successor(t, a)
	a2.seq = 0
	if r := l.push(a2, mark); outcome(r[0]) != "applied" {
		t.Fatalf("the provisional push: %s", outcome(r[0]))
	}
	provisional := l.logCommits(t, atBackup)
	l.endRecovery(t)
	l.advanceBase(t, l.headRevision())
	l.markCompacted(t)
	rb, _ := l.startRecovery(t, a2, nil)
	if err := l.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		n, err := tx.Account(l.account).PruneFactBodiesForTest(l.headRevision(), nil)
		if err == nil && n == 0 {
			err = errors.New("nothing pruned")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	twin, head := l.records(), l.headSeq(t)
	op := mark["op_id"].(string)
	// A decision with the fact's ID, signed by the server's receipt key.
	keys, err := l.svc.Store.ReceiptKeys(context.Background())
	if err != nil || len(keys) == 0 {
		t.Fatalf("receipt keys: %v", err)
	}
	decision["decision_id"], decision["key_id"] = op, keys[0].ID
	if decision["mac"], err = contract.SignedMAC(keys[0].Secret, l.account, decision); err != nil {
		t.Fatal(err)
	}
	upload := append(own(lost, a), own(provisional, a)...)
	upload = append(upload, protocol.RecoveryEntry{Decision: decision})
	resp := rb.upload(t, upload)
	want := []string{"before_floor", "known", "conflict"}
	if len(resp.Results) != len(want) {
		t.Fatalf("results %+v", resp.Results)
	}
	for i, r := range resp.Results {
		if r.ID != op || r.Status != want[i] {
			t.Errorf("entry %d: %s %s %s, want %s %s", i, r.Kind, r.ID, r.Status, op, want[i])
		}
	}
	sameRecords(t, twin, l.records())
	if l.headSeq(t) != head {
		t.Errorf("the upload appended a commit")
	}
}

// TestRefusedEntryIsNoEvidence: an entry the floor guard refuses changes
// nothing (PROTOCOL §17.13), the restore transition included: after an
// undetected copy of the data directory, the copy's entries at or before F
// at the current epoch are refused and the account keeps its epoch.
func TestRefusedEntryIsNoEvidence(t *testing.T) {
	e := newEnv(t)
	a, b := e.device("A"), e.device("B")
	policy := func(d *device, action string) map[string]any {
		return e.fact(d, "account.set_discovery_policy", nil, []any{map[string]any{"entity": "account", "id": e.account}},
			map[string]any{"new_episodes_action": action})
	}
	e.pushOK(t, a, policy(a, "inbox"), "applied")
	dir := e.svc.Store.Dir()
	other := filepath.Join(t.TempDir(), "copy")
	if err := e.svc.Store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := copyDir(dir, other); err != nil {
		t.Fatal(err)
	}
	e.reopen(t)
	atCopy := e.headSeq(t)
	main := e.svc
	copyStore, err := storage.Open(context.Background(), other)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { copyStore.Close() })
	e.svc = &protocol.Service{Store: copyStore, Registry: main.Registry, Box: main.Box, Now: main.Now}
	e.clock += minute
	e.pushOK(t, a, policy(a, "queue"), "applied")
	lost := e.logCommits(t, atCopy)
	e.svc = main
	// The original, unaware, goes on at the same epoch; the base moves past
	// the positions the copy used.
	e.clock += minute
	e.pushOK(t, b, policy(b, "nothing"), "applied")
	e.clock += minute
	e.pushOK(t, b, policy(b, "inbox"), "applied")
	e.advanceBase(t, e.headRevision())
	e.markCompacted(t)
	before, want := e.head(), e.records()
	a2 := e.successor(t, a)
	r, _ := e.startRecovery(t, a2, nil)
	resp := r.upload(t, entries(lost))
	if len(resp.Results) == 0 {
		t.Fatal("nothing uploaded")
	}
	for _, res := range resp.Results {
		if res.Status != "before_floor" || res.Reason != "floor" {
			t.Errorf("%s %s: %s %q, want before_floor floor", res.Kind, res.ID, res.Status, res.Reason)
		}
	}
	if h := e.head(); h.Epoch != before.Epoch || h.Seq != before.Seq {
		t.Errorf("the head moved from %d:%d to %d:%d for refused entries", before.Epoch, before.Seq, h.Epoch, h.Seq)
	}
	sameRecords(t, want, e.records())
}

// TestBaseFileOfAnotherCommitIsNotUsed: a base file at the position the
// main file records whose commit is another (its digest differs) is never
// derived from, and the next start removes it with the main file's record;
// the account then derives from its whole archive.
func TestBaseFileOfAnotherCommitIsNotUsed(t *testing.T) {
	ctx := context.Background()
	l := newListenEnv(t)
	a := l.device("A")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	l.advanceBase(t, l.headRevision())
	want := l.records()
	logID := l.head().LogID
	b, err := l.svc.Store.OpenBase(ctx, l.account, logID)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Write(ctx, func(tx *storage.WriteTx) error {
		st, _, err := tx.Account(l.account).BaseState()
		if err != nil {
			return err
		}
		st.Digest = []byte("another commit's digest, 32 bytes")
		return tx.Account(l.account).PutBaseState(st)
	}); err != nil {
		t.Fatal(err)
	}
	if err := b.CloseBase(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := l.svc.RebuildFromBase(ctx, l.account); err == nil {
		t.Errorf("a base file of another commit was derived from")
	}
	sameRecords(t, want, l.records())
	if err := l.svc.Store.Close(); err != nil {
		t.Fatal(err)
	}
	l.reopen(t)
	if _, ok := l.baseState(t); ok {
		t.Errorf("the main file still records the base")
	}
	if l.svc.Store.HasBaseFile(l.account, logID) {
		t.Errorf("the base file of another commit is kept")
	}
}

// TestEndStepResolutionKeepsTheBase: a registration a recovery joined
// without its resolution runs unresolved until an end step resolves it
// (provisional). F never moves past it (PROTOCOL §17.13, "Moving the base
// forward"; here the test moves the base while the recovery is open, which
// the freeze otherwise refuses, before finishing would resolve it), so the
// provisional resolution a later request's end makes changes nothing the
// base read: the account derives from the base, keeps it, and equals the
// full replay.
func TestEndStepResolutionKeepsTheBase(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	a, d := e.device("A"), e.device("D")
	e.pushOK(t, d, e.fact(d, "account.set_discovery_policy", nil, []any{map[string]any{"entity": "account", "id": e.account}},
		map[string]any{"new_episodes_action": "inbox"}), "applied")
	backup := e.backup(t)
	atBackup := e.headSeq(t)
	e.clock += minute
	sub := e.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://example.com/feed"})
	e.pushOK(t, a, sub, "applied")
	lost := e.logCommits(t, atBackup)
	e.restore(t, backup)
	a2 := e.successor(t, a)
	r, _ := e.startRecovery(t, a2, nil)
	resp, err := e.svc.RecoveryUpload(ctx, protocol.RecoveryUploadRequest{AccountID: e.account, InstallID: a2.inst.InstallID, RecoveryID: r.id,
		Entries: own(lost, a), Steps: protocol.RecoveryEndSteps{Unify: true}}, r.authorize)
	if err != nil {
		t.Fatal(err)
	}
	if st := statuses(resp); st["joined"] != 1 || len(st) != 1 {
		t.Fatalf("the registration without its resolution: %v", st)
	}
	rep, err := e.svc.AdvanceBaseIgnoringFreezeForTest(ctx, e.account, e.headRevision())
	if err != nil {
		t.Fatal(err)
	}
	op := sub["op_id"].(string)
	if before := (storage.Revision{Epoch: 1, Seq: atBackup}); rep.HeldBy != op || rep.To != before {
		t.Fatalf("the base went to %v (held by %q), want %v, the commit before the registration's (held by %s)", rep.To, rep.HeldBy, before, op)
	}
	// A later request resolves the registration at its end, after a
	// restart: the account derives again with the resolution, from the
	// base.
	if err := e.svc.Store.Close(); err != nil {
		t.Fatal(err)
	}
	e.reopen(t)
	r.upload(t, own(lost, a))
	if st, ok := e.baseState(t); !ok {
		t.Fatalf("the end step's resolution dropped the base")
	} else if st.At != rep.To {
		t.Errorf("the base moved to %v", st.At)
	}
	if e.records()["podcast/"+contract.PodcastID(e.namespace, op)+"/subscription"] == "" {
		t.Errorf("the registration was not resolved")
	}
	r.finish(t, true)
	report, err := e.svc.Rebuild(ctx, e.account)
	if err != nil || report.Committed {
		t.Errorf("the full rebuild after the recovery: %v %s", err, rebuildtest.Describe(report))
	}
	rebuildtest.CheckBase(t, e.svc, e.account)
}

// TestRecoveredRegistrationWithoutItsAliasLetsTheBaseMove: a registration
// that created its podcast, recovered with its resolution but without its
// alias, reads that the alias does not exist. No end step ever makes an
// alias for a resolved registration, so the base moves past it (nothing
// holds F), the read is kept for the floor guard, and the account derived
// from the base equals its full replay.
func TestRecoveredRegistrationWithoutItsAliasLetsTheBaseMove(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	a, d := e.device("A"), e.device("D")
	e.pushOK(t, d, e.fact(d, "account.set_discovery_policy", nil, []any{map[string]any{"entity": "account", "id": e.account}},
		map[string]any{"new_episodes_action": "inbox"}), "applied")
	backup := e.backup(t)
	atBackup := e.headSeq(t)
	e.clock += minute
	sub := e.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://example.com/feed"})
	e.pushOK(t, a, sub, "applied")
	lost := e.logCommits(t, atBackup)
	entries := own(lost, a)
	aliases := 0
	for _, c := range lost {
		for _, x := range c.entries {
			switch {
			case x.Decision == nil:
			case x.Decision["decision_type"] == "podcast.resolution":
				entries = append(entries, x)
			case x.Decision["decision_type"] == "podcast.alias":
				aliases++
			}
		}
	}
	if len(entries) != 2 || aliases != 1 {
		t.Fatalf("the lost commit holds %d entries to upload and %d aliases; want the registration, its resolution and one alias", len(entries), aliases)
	}
	e.restore(t, backup)
	a2 := e.successor(t, a)
	r, _ := e.startRecovery(t, a2, nil)
	if st := statuses(r.upload(t, entries)); st["joined"] != 2 || len(st) != 1 {
		t.Fatalf("the registration and its resolution: %v", st)
	}
	r.finish(t, true)
	head := e.headRevision()
	rep, err := e.svc.AdvanceBaseIgnoringFreezeForTest(ctx, e.account, head)
	if err != nil {
		t.Fatal(err)
	}
	if rep.HeldBy != "" || rep.To != head {
		t.Fatalf("the base went to %v (held by %q), want the head %v", rep.To, rep.HeldBy, head)
	}
	st, ok := e.baseState(t)
	if !ok || st.At != head {
		t.Fatalf("the base is at %v (%v), want %v", st.At, ok, head)
	}
	none := 0
	for _, x := range st.Reads {
		if x.Kind == "subject" && x.Value == "none" && x.Reader == sub["op_id"] {
			none++
		}
	}
	if none != 1 {
		t.Errorf("the base keeps %d reads that the alias does not exist, want 1 (the floor guard's case c): %+v", none, st.Reads)
	}
	if e.records()["podcast/"+contract.PodcastID(e.namespace, sub["op_id"].(string))+"/subscription"] == "" {
		t.Errorf("the registration's podcast has no subscription")
	}
	if rep, err := e.svc.RebuildFromBase(ctx, e.account); err != nil || rep.Committed {
		t.Errorf("deriving from the base: %v %s", err, rebuildtest.Describe(rep))
	}
	rebuildtest.CheckBase(t, e.svc, e.account)
}

// compactThrough runs a compaction of the account through f, keeping the log
// from logFloor on.
func (e *env) compactThrough(t *testing.T, f storage.Revision, logFloor int64) CompactReport {
	t.Helper()
	e.endRecovery(t) // a restore's recovery, ended by its owner: F moves again
	rep, err := Compact(context.Background(), e.svc, e.account, CompactOptions{F: [2]int64{f.Epoch, f.Seq}, LogFloor: logFloor, Horizon: 1})
	if err != nil {
		t.Fatalf("compacting through %v: %v", f, err)
	}
	return rep
}

// factCompacted reports whether a fact's body is gone.
func (e *env) factCompacted(t *testing.T, op string) bool {
	t.Helper()
	gone := false
	if err := e.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		row, err := tx.Account(e.account).Fact(op)
		gone = row.Fact == nil
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return gone
}

// TestCompactedLogKeepsTheBase: compaction deletes the log below the log
// floor, which is later than F on a compacted account (F is a backup's head,
// up to 90 days old; the floor is 30 days). The commit index keeps the
// headers from F on (PROTOCOL §17.3), so the base is still on the chain: the
// account derives from it, the base moves to a commit below the floor, a
// restart keeps it, and a 60-day-old daily backup whose head is below the
// floor is still found on the chain for the next F (§17.6).
func TestCompactedLogKeepsTheBase(t *testing.T) {
	ctx := context.Background()
	l := newListenEnv(t)
	l.noRebuild = "it is compacted"
	a := l.device("A")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	f := l.headRevision()
	l.advanceBase(t, f)
	l.clock += minute
	l.pushOK(t, a, l.lfact(a, "episode.mark_played", l.ref, map[string]any{"reset_position": true}), "applied")
	daily := l.headRevision()
	for i := range 2 {
		l.clock += minute
		l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": i == 0}), "applied")
	}
	var dailyDigest []byte
	if err := l.svc.Store.Write(ctx, func(tx *storage.WriteTx) error {
		c, _, _ := tx.Account(l.account).CommitHeader(daily.Seq)
		dailyDigest = c.Digest
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := l.records()
	floor := l.headSeq(t) // the commits at F and at the daily's head are below the commit before the floor
	if rep := l.compactThrough(t, f, floor); rep.LogDeleted < int(floor-1) || rep.Folded == 0 {
		t.Fatalf("the compaction deleted %d commits and folded %d nodes", rep.LogDeleted, rep.Folded)
	}
	if commits, err := l.svc.Store.CommitPositions(ctx, l.account); err != nil || commits[0].Seq != floor {
		t.Fatalf("the log starts at %v (%v), want %d", commits, err, floor)
	}
	derive := func(when string) {
		t.Helper()
		report, err := l.svc.RebuildFromBase(ctx, l.account)
		if err != nil {
			t.Fatalf("%s: deriving from the base: %v", when, err)
		}
		if report.Committed {
			t.Errorf("%s: deriving from the base changed records:\n%s", when, rebuildtest.Describe(report))
		}
		sameRecords(t, want, l.records())
	}
	derive("after the compaction")
	// The next F: the daily, 60 days old, recorded a head below the log floor.
	now := l.svc.Store.Now().Add(60 * 24 * time.Hour)
	var next storage.Revision
	if err := l.svc.Store.Write(ctx, func(tx *storage.WriteTx) error {
		var err error
		next, err = protocol.RecoveryFloor(tx.Account(l.account), now, []protocol.FloorBackup{{Time: now.Add(-60 * 24 * time.Hour), Daily: true,
			Verified: true, Head: daily, Digest: dailyDigest}})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if next != daily {
		t.Fatalf("F with a 60-day-old daily at %v: %v", daily, next)
	}
	l.advanceBase(t, next)
	derive("after the base moved")
	if err := l.svc.Store.Close(); err != nil {
		t.Fatal(err)
	}
	l.reopen(t)
	if st, ok := l.baseState(t); !ok || st.At != daily {
		t.Fatalf("after a restart the base is at %v (recorded %v), want %v", st.At, ok, daily)
	}
	if !l.svc.Store.HasBaseFile(l.account, l.head().LogID) {
		t.Fatalf("a restart removed the base file")
	}
	derive("after a restart")
}

// TestDerivationOnACompactedQueueStep: a queue step at or before F whose
// body compaction deleted is loaded from its self-contained form (PROTOCOL
// §17.3), which a derivation from the base keeps and the base's advance
// reads: the account derives from the base, the base moves over a later
// queue step, and the account derives from it again.
func TestDerivationOnACompactedQueueStep(t *testing.T) {
	ctx := context.Background()
	l := newListenEnv(t)
	l.noRebuild = "it is compacted"
	a := l.device("A")
	k, id := keyBetween(t, "", "")
	add := queueAdd(l.env, a, l.ref, k, id)
	l.pushOK(t, a, add, "applied")
	f := l.headRevision()
	l.advanceBase(t, f)
	l.compactThrough(t, f, f.Seq)
	if !l.factCompacted(t, add["op_id"].(string)) {
		t.Fatalf("the queue step's body was not compacted")
	}
	l.clock += minute
	k2, id2 := keyBetween(t, k, "")
	l.pushOK(t, a, queueAdd(l.env, a, l.episodeRef(l.p, l.g, "two"), k2, id2), "applied")
	want := l.records()
	derive := func(when string) {
		t.Helper()
		report, err := l.svc.RebuildFromBase(ctx, l.account)
		if err != nil {
			t.Fatalf("%s: deriving from the base: %v", when, err)
		}
		if report.Committed {
			t.Errorf("%s: deriving from the base changed records:\n%s", when, rebuildtest.Describe(report))
		}
		sameRecords(t, want, l.records())
	}
	derive("from the base at the compacted step")
	derive("again")
	l.advanceBase(t, l.headRevision())
	derive("from the base past the later step")
}

// TestProvisionalResolutionOfACompactedAccount: a registration keeps its
// body for life (PROTOCOL §17.3). A recovery that joins a resolution of it
// competing with its effective one, after compaction, admits that
// resolution from the registration's payload: what it created exists, and
// the request's end unifies it with the effective resolution's podcast.
func TestProvisionalResolutionOfACompactedAccount(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.noRebuild = "it is compacted"
	a, b := e.device("A"), e.device("B")
	p1, _, subB := subscribeOne(t, e, b)
	e.clock += minute
	sub := e.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://example.com/feed"})
	e.pushOK(t, a, sub, "applied")
	op := sub["op_id"].(string)
	e.clock += minute
	e.pushOK(t, a, e.lfact(a, "favorite.set", e.episodeRef(p1, contract.GenerationID(e.namespace, p1, subB["op_id"].(string)), "one"),
		map[string]any{"on": true}), "applied")
	f := e.headRevision()
	e.advanceBase(t, f)
	if rep := e.compactThrough(t, f, f.Seq); rep.Folded == 0 {
		t.Fatalf("nothing compacted")
	}
	if e.factCompacted(t, op) {
		t.Fatalf("the registration's body was compacted")
	}
	// A resolution of A's registration from a timeline this server never
	// saw, after F, creating a podcast of its own.
	var effective storage.DecisionRow
	if err := e.svc.Store.Write(ctx, func(tx *storage.WriteTx) error {
		rows, err := tx.Account(e.account).DecisionsBySubject("podcast.resolution", op)
		if err == nil && len(rows) != 1 {
			err = fmt.Errorf("%d resolutions", len(rows))
		}
		if err == nil {
			effective = rows[0]
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	v, err := contract.DecodeJSON(effective.Decision)
	if err != nil {
		t.Fatal(err)
	}
	d := v.(map[string]any)
	if res := d["result"].(map[string]any); res["podcast_id"] != p1 || res["mode"] != "joined" {
		t.Fatalf("A's registration resolved to %v", res)
	}
	p2 := contract.PodcastID(e.namespace, op)
	delete(d, "mac")
	d["decision_id"], d["epoch"], d["seq"], d["index"] = newID(), f.Epoch, f.Seq+1, int64(0)
	d["result"] = map[string]any{"podcast_id": p2, "mode": "created", "generation_id": contract.GenerationID(e.namespace, p2, op)}
	keys, err := e.svc.Store.ReceiptKeys(ctx)
	if err != nil {
		t.Fatal(err)
	}
	d["key_id"] = keys[0].ID
	d = normalizeJSON(d).(map[string]any)
	if d["mac"], err = contract.SignedMAC(keys[0].Secret, e.account, d); err != nil {
		t.Fatal(err)
	}
	r, _ := e.startRecovery(t, a, nil)
	resp := r.upload(t, []protocol.RecoveryEntry{{Decision: d}})
	if st := statuses(resp); st["joined"] != 1 || len(st) != 1 {
		t.Fatalf("the competing resolution: %v %+v", st, resp.Results)
	}
	r.finish(t, true)
	if got := e.records()["podcast/"+p1+"/subscription"]; got == "" {
		t.Errorf("the effective resolution's subscription is gone")
	}
	if st, ok := e.baseState(t); !ok || st.At != f {
		t.Errorf("the base is at %v (recorded %v), want %v", st.At, ok, f)
	}
}

// TestBaseStoreReadsTheArchivesEvidence: a replay base reads the no-media
// evidence compaction keeps in the main file (PROTOCOL §17.3) through its
// archive (the gained-media check's path for a compacted observation).
func TestBaseStoreReadsTheArchivesEvidence(t *testing.T) {
	ctx := context.Background()
	l := newListenEnv(t)
	a := l.device("A")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	l.advanceBase(t, l.headRevision())
	node := newID()
	if err := l.svc.Store.Write(ctx, func(tx *storage.WriteTx) error {
		return tx.Account(l.account).PutNoMediaEvidence(node, []string{l.ep})
	}); err != nil {
		t.Fatal(err)
	}
	b, err := l.svc.Store.OpenBase(ctx, l.account, l.head().LogID)
	if err != nil {
		t.Fatal(err)
	}
	defer b.CloseBase(ctx)
	if err := b.Write(ctx, func(tx *storage.WriteTx) error {
		got, err := tx.Account(l.account).NoMediaEvidence(node)
		if err != nil {
			return err
		}
		if !slices.Equal(got, []string{l.ep}) {
			t.Errorf("the base store read the evidence %v, want [%s]", got, l.ep)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestBaseAdvanceOverACompactedQueueStep: the base's advance over a queue
// filing the server places, after a queue step whose body compaction
// deleted, replays the filing as its admission recorded it and loads no
// step at or before F: the base moves, and the account derives from it as
// it is.
func TestBaseAdvanceOverACompactedQueueStep(t *testing.T) {
	ctx := context.Background()
	c := newCatalogEnv(t, "E", "F")
	c.noRebuild = "it is compacted"
	a, b := c.device("A"), c.device("B")
	// Without the queue capability the server places A's filings.
	c.setCapabilities(t, a, `["favorites","history","inbox","statistics"]`)
	day := int64(86_400_000)
	c.pushOK(t, a, c.observe(a, map[string]int64{"E": c.clock - day, "F": c.clock - day}, "E", "F"), "applied")
	c.clock += minute
	k, id := keyBetween(t, "", "")
	add := queueAdd(c.env, b, c.refs["E"], k, id)
	c.pushOK(t, b, add, "applied")
	f := c.headRevision()
	c.advanceBase(t, f)
	c.compactThrough(t, f, f.Seq)
	if !c.factCompacted(t, add["op_id"].(string)) {
		t.Fatalf("the queue step's body was not compacted")
	}
	c.clock += minute
	c.pushOK(t, a, c.propose(a, "F", "queue", c.clock-day, c.clock-2*day), "applied")
	want := c.records()
	if rep := c.advanceBase(t, c.headRevision()); rep.To != c.headRevision() {
		t.Fatalf("the base moved to %v (held by %q)", rep.To, rep.HeldBy)
	}
	report, err := c.svc.RebuildFromBase(ctx, c.account)
	if err != nil {
		t.Fatalf("deriving from the base: %v", err)
	}
	if report.Committed {
		t.Errorf("deriving from the base changed records:\n%s", rebuildtest.Describe(report))
	}
	sameRecords(t, want, c.records())
}

// recoverOwnAfterRestore restores backup and has d, under a successor,
// recover its own entries of lost (by an upload job when job): every entry
// joins and the recovery finishes.
func (e *env) recoverOwnAfterRestore(t *testing.T, backup string, d *device, lost []replicaCommit, job bool) {
	t.Helper()
	ctx := context.Background()
	e.restore(t, backup)
	d2 := e.successor(t, d)
	r, _ := e.startRecovery(t, d2, nil)
	req := protocol.RecoveryUploadRequest{AccountID: e.account, InstallID: d2.inst.InstallID, RecoveryID: r.id, Entries: own(lost, d),
		Steps: protocol.AllRecoveryEndSteps}
	var resp *protocol.RecoveryUploadResponse
	var err error
	if job {
		stop, serr := e.svc.StartRecoveryJobs(ctx)
		if serr != nil {
			t.Fatal(serr)
		}
		defer stop()
		hash := bytes.Repeat([]byte{0x5a}, 32)
		if err := e.svc.Store.Write(ctx, func(tx *storage.WriteTx) error {
			return tx.Account(e.account).InsertCredential(hash, "device", d2.inst.InstallID, nil)
		}); err != nil {
			t.Fatal(err)
		}
		cred := protocol.StoredCredential{Hash: hash, Kind: "device"}
		resp, err = e.svc.SubmitRecoveryUpload(ctx, req, protocol.AuthorizeStoredCredential(e.svc.Now, cred), cred)
	} else {
		resp, err = e.svc.RecoveryUpload(ctx, req, r.authorize)
	}
	if err != nil {
		t.Fatalf("the upload of the lost entries: %v", err)
	}
	if st := statuses(resp); st["joined"] != len(req.Entries) || len(st) != 1 {
		t.Fatalf("the lost entries: %v %+v", st, resp.Results)
	}
	if job {
		waitFor(t, func() bool { return e.jobRows(t) == 0 })
	}
	r.finish(t, true)
}

// derivesUnchanged derives the account from its replay base and checks
// that nothing changes.
func (e *env) derivesUnchanged(t *testing.T) {
	t.Helper()
	want := e.records()
	report, err := e.svc.RebuildFromBase(context.Background(), e.account)
	if err != nil {
		t.Fatalf("deriving from the base: %v", err)
	}
	if report.Committed {
		t.Errorf("deriving from the base changed records:\n%s", rebuildtest.Describe(report))
	}
	sameRecords(t, want, e.records())
}

// TestRestoredCompactedAccountDerivesFromItsBase: a backup of a compacted
// account with its replay base, restored: a device's lost entry derives
// staged (from the restore checkpoint, the backup being
// settled), uploaded directly and by an
// upload job, and the account equals the full replay of its uncompacted
// twin (the backup before the compaction, restored, recovering the same
// entry).
func TestRestoredCompactedAccountDerivesFromItsBase(t *testing.T) {
	for _, job := range []bool{false, true} {
		t.Run(map[bool]string{false: "upload", true: "job"}[job], func(t *testing.T) {
			l := newListenEnv(t)
			l.noRebuild = "it checks the full replay of its uncompacted twin itself"
			a := l.device("A")
			l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
			l.clock += minute
			l.pushOK(t, a, l.lfact(a, "episode.mark_played", l.ref, map[string]any{"reset_position": true}), "applied")
			f := l.headRevision()
			l.advanceBase(t, f)
			uncompacted := l.backup(t)
			if rep := l.compactThrough(t, f, f.Seq); rep.Folded == 0 {
				t.Fatalf("nothing compacted")
			}
			compacted := l.backup(t)
			atBackup := l.headSeq(t)
			l.clock += minute
			l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": false}), "applied")
			lost := l.logCommits(t, atBackup)
			base, checkpoint, _ := protocol.StagedDerivations()
			l.recoverOwnAfterRestore(t, compacted, a, lost, job)
			// The backup is settled: the upload derives from the restore
			// checkpoint (PROTOCOL §17.14), staged, never in place.
			if b, c, _ := protocol.StagedDerivations(); b+c == base+checkpoint {
				t.Errorf("the upload was not derived from the replay base or the restore checkpoint")
			}
			if st, ok := l.baseState(t); !ok || st.At != f {
				t.Errorf("the base is at %v (recorded %v), want %v", st.At, ok, f)
			}
			l.derivesUnchanged(t)
			got := l.records()
			l.recoverOwnAfterRestore(t, uncompacted, a, lost, false)
			checkRebuild(t, l.svc, l.account)
			sameRecords(t, l.records(), got)
		})
	}
}

// TestBaseAdvanceOverARecoveredServerPlacedProposal: a queue step at F
// whose body compaction deleted, and a backup; a device without the queue
// capability proposes an episode for the queue, which the server places,
// and the proposal is lost and recovered without its admission. The base's
// advance over it places the filing again, reading the queue from the start
// in the base store, whose steps at or before F take their self-contained
// forms from the archive's: the base moves to the head, and the account
// equals the full replay of its uncompacted twin.
func TestBaseAdvanceOverARecoveredServerPlacedProposal(t *testing.T) {
	c := newCatalogEnv(t, "E", "F")
	c.noRebuild = "it checks the full replay of its uncompacted twin itself"
	a, b := c.device("A"), c.device("B")
	// Without the queue capability the server places A's filings.
	c.setCapabilities(t, a, `["favorites","history","inbox","statistics"]`)
	day := int64(86_400_000)
	c.pushOK(t, a, c.observe(a, map[string]int64{"E": c.clock - day, "F": c.clock - day}, "E", "F"), "applied")
	c.clock += minute
	k, id := keyBetween(t, "", "")
	add := queueAdd(c.env, b, c.refs["E"], k, id)
	c.pushOK(t, b, add, "applied")
	f := c.headRevision()
	c.advanceBase(t, f)
	uncompacted := c.backup(t)
	c.compactThrough(t, f, f.Seq)
	if !c.factCompacted(t, add["op_id"].(string)) {
		t.Fatalf("the queue step's body was not compacted")
	}
	compacted := c.backup(t)
	atBackup := c.headSeq(t)
	c.clock += minute
	c.pushOK(t, a, c.propose(a, "F", "queue", c.clock-day, c.clock-2*day), "applied")
	lost := c.logCommits(t, atBackup)
	c.recoverOwnAfterRestore(t, compacted, a, lost, false)
	c.endRecovery(t)
	head := c.headRevision()
	if rep := c.advanceBase(t, head); rep.To != head || rep.HeldBy != "" {
		t.Fatalf("the base moved to %v (held by %q), want %v", rep.To, rep.HeldBy, head)
	}
	c.derivesUnchanged(t)
	got := c.records()
	c.recoverOwnAfterRestore(t, uncompacted, a, lost, false)
	checkRebuild(t, c.svc, c.account)
	sameRecords(t, c.records(), got)
}
