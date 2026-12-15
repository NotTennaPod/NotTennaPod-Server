package ops

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// OnDemandBackupDuringBaseAdvance (PROTOCOL §17.15): a backup that starts
// while an advance has committed its base file but not yet the main file's
// record of it waits for the advance and records the matching pair.
func TestOnDemandBackupDuringBaseAdvance(t *testing.T) {
	ctx := context.Background()
	l := newListenEnv(t)
	a := l.device("A")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	l.advanceBase(t, l.headRevision())
	l.clock += minute
	l.pushOK(t, a, l.lfact(a, "episode.mark_played", l.ref, map[string]any{"reset_position": true}), "applied")
	second := l.headRevision()
	entered, release := make(chan struct{}), make(chan struct{})
	protocol.SetBaseFaultForTest(func(p string) error {
		if p == "committed" {
			close(entered)
			<-release
		}
		return nil
	})
	t.Cleanup(func() { protocol.SetBaseFaultForTest(nil) })
	advanced := make(chan error, 1)
	go func() {
		_, err := l.svc.AdvanceBase(ctx, l.account, second)
		advanced <- err
	}()
	<-entered
	type result struct {
		info storage.BackupInfo
		err  error
	}
	backedUp := make(chan result, 1)
	go func() {
		info, err := l.svc.Store.Backup(ctx, filepath.Join(t.TempDir(), "backups"))
		backedUp <- result{info, err}
	}()
	select {
	case r := <-backedUp:
		t.Fatalf("the backup did not wait for the advance's commit: %+v %v", r.info, r.err)
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	if err := <-advanced; err != nil {
		t.Fatal(err)
	}
	r := <-backedUp
	if r.err != nil {
		t.Fatal(r.err)
	}
	if err := l.svc.Store.VerifyBackup(ctx, r.info.Path, nil); err != nil {
		t.Fatal(err)
	}
	m := manifestOf(t, l.svc.Store, r.info.Path)
	lib, _ := m.Library(l.account)
	if at, ok := lib.BaseAt(); !ok || at != second {
		t.Fatalf("the backup's base is at %v (%v), want the advance's %v", at, ok, second)
	}
}

// manifestOf is the backup folder's manifest (the only backup in its
// folder).
func manifestOf(t *testing.T, s *storage.Store, folder string) storage.Manifest {
	t.Helper()
	ms := s.BackupManifests(context.Background(), filepath.Dir(folder))
	if len(ms) != 1 {
		t.Fatalf("%d manifests beside %s", len(ms), folder)
	}
	return ms[0]
}

// RestoreCheckpointKeptAndRemoved (PROTOCOL §17.14, §17.15): the restore of
// a settled library's backup keeps the restore checkpoint with its heads; a
// device's lost entries, all after the backup's head, derive from it and
// equal the full replay; the checkpoint goes once every recovery has closed.
func TestRestoreCheckpointKeptAndRemoved(t *testing.T) {
	ctx := context.Background()
	l := newListenEnv(t)
	a := l.device("A")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	l.advanceBase(t, l.headRevision())
	backup := l.backup(t)
	if lib, _ := manifestOf(t, l.svc.Store, backup).Library(l.account); !lib.Settled {
		t.Fatalf("a quiet library with a base is not settled: %+v", lib)
	}
	atBackup := l.headSeq(t)
	l.clock += minute
	l.pushOK(t, a, l.lfact(a, "episode.mark_played", l.ref, map[string]any{"reset_position": true}), "applied")
	want := l.records()
	lost := l.logCommits(t, atBackup)
	l.restore(t, backup)
	epoch := l.head().Epoch
	if _, err := os.Stat(filepath.Join(l.svc.Store.Dir(), "checkpoints", strconv.FormatInt(epoch, 10)+".db")); err != nil {
		t.Fatalf("no restore checkpoint: %v", err)
	}
	_, fromCheckpoint, _ := protocol.StagedDerivations()
	a2 := l.successor(t, a)
	r, _ := l.startRecovery(t, a2, nil)
	if st := statuses(r.upload(t, own(lost, a))); st["joined"] == 0 {
		t.Fatalf("the lost entries: %v", st)
	}
	if _, now, _ := protocol.StagedDerivations(); now == fromCheckpoint {
		t.Error("the upload was not derived from the restore checkpoint")
	}
	r.finish(t, true)
	sameRecords(t, want, l.records())
	checkRebuild(t, l.svc, l.account)
	// The last recovery ended: the checkpoint goes.
	if _, err := l.svc.Store.EndRecovery(ctx, l.account); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(l.svc.Store.Dir(), "checkpoints")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the checkpoint outlived the recoveries: %v", err)
	}
}

// DailyHistoryMovesTheBase: after a daily backup the daily step moves the
// replay base to F computed from the retained backups' heads and records it
// for the service page (an account without a base gets its first there:
// TestFirstCompactionInTheDailyJob).
func TestDailyHistoryMovesTheBase(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	// The store's commit times follow the test's clock.
	e.storeOpts = []storage.OpenOption{storage.WithClock(func() time.Time { return time.UnixMilli(e.clock) })}
	if err := e.svc.Store.Close(); err != nil {
		t.Fatal(err)
	}
	e.reopen(t)
	d := e.device("D")
	policy := func(action string) {
		e.pushOK(t, d, e.fact(d, "account.set_discovery_policy", nil, []any{map[string]any{"entity": "account", "id": e.account}},
			map[string]any{"new_episodes_action": action}), "applied")
	}
	policy("inbox")
	e.advanceBase(t, e.headRevision())
	e.clock += 40 * 24 * 3600 * 1000 // the first commits are older than the detailed window
	policy("nothing")
	daily := e.headRevision()
	dir := filepath.Join(t.TempDir(), "daily")
	if _, err := e.svc.Store.BackupAs(ctx, dir, func(time.Time) (string, error) { return filepath.Join(dir, "nottennapod-daily-000001-x"), nil },
		storage.BackupOptions{Kind: storage.BackupDaily}); err != nil {
		t.Fatal(err)
	}
	e.clock += 31 * 24 * 3600 * 1000
	policy("inbox")
	reports, err := e.svc.DailyHistory(ctx, e.svc.Store.BackupManifests(ctx, dir))
	if err != nil || len(reports) != 1 || reports[0].Err != nil {
		t.Fatalf("the daily step: %+v %v", reports, err)
	}
	if st, ok := e.baseState(t); !ok || st.At != daily {
		t.Fatalf("the base is at %v, want the daily's head %v", st.At, daily)
	}
	page, err := HistoryReport(ctx, e.svc.Store, time.UnixMilli(e.clock))
	if err != nil {
		t.Fatal(err)
	}
	if accts := page["accounts"].([]any); len(accts) != 1 || accts[0].(map[string]any)["floor"] == nil {
		t.Fatalf("the service page's history: %+v", page)
	}
}

// lostSeals are the seals (with members) of the account's commits after
// seq, as a device that pulled them holds them.
func (e *env) lostSeals(t *testing.T, after int64) []storage.LostSeal {
	t.Helper()
	var out []storage.LostSeal
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		h, err := r.Account(e.account).Head()
		if err != nil {
			return err
		}
		for seq := after + 1; seq <= h.Seq; seq++ {
			s, ms, ok, err := r.Account(e.account).SealOf(seq)
			if err != nil || !ok {
				t.Fatalf("no seal of commit %d: %v", seq, err)
			}
			out = append(out, storage.LostSeal{Seal: s, Members: ms})
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// ClosureProofOffersOnly (PROTOCOL §17.14, "Closure"): once the seals a
// returned device uploads prove everything the lost server held, the
// service page offers to end the recovery, and the recovery stays open
// until the owner does.
func TestClosureProofOffersOnly(t *testing.T) {
	ctx := context.Background()
	l := newListenEnv(t)
	a := l.device("A")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	backup := l.backup(t)
	atBackup := l.headSeq(t)
	l.clock += minute
	l.pushOK(t, a, l.lfact(a, "episode.mark_played", l.ref, map[string]any{"reset_position": true}), "applied")
	lost := l.logCommits(t, atBackup)
	seals := l.lostSeals(t, atBackup)
	l.restore(t, backup)
	offer := func() any {
		page, err := HistoryReport(ctx, l.svc.Store, time.UnixMilli(l.clock))
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range page["accounts"].([]any) {
			if rec, ok := line.(map[string]any)["recovery"].(map[string]any); ok && rec["open"] == true {
				return rec["offer"]
			}
		}
		t.Fatal("no open recovery on the service page")
		return nil
	}
	if o := offer(); o != nil {
		t.Fatalf("an offer before anything returned: %v", o)
	}
	a2 := l.successor(t, a)
	r, _ := l.startRecovery(t, a2, nil)
	r.upload(t, own(lost, a))
	if err := l.svc.Store.Write(ctx, func(tx *storage.WriteTx) error {
		for _, s := range seals {
			if st, err := tx.Account(l.account).StoreSeal(s.Seal, s.Members); err != nil || st != "joined" {
				t.Fatalf("the lost seal: %q %v", st, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	r.finish(t, true)
	if o := offer(); o != OfferLine {
		t.Fatalf("the offer once proved: %v", o)
	}
	if err := l.svc.Store.Read(ctx, func(rt *storage.ReadTx) error {
		p, ok, err := rt.RecoveryPeriod(l.account, l.clock)
		if !ok || p.ClosedAt != 0 {
			t.Errorf("the proof closed the recovery: %+v", p)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// endRecovery ends the account's recovery after a restore, as the owner
// does on the service page: F moves again (PROTOCOL §17.14, "Closure").
func (e *env) endRecovery(t *testing.T) {
	t.Helper()
	if _, err := e.svc.Store.EndRecovery(context.Background(), e.account); err != nil {
		t.Fatal(err)
	}
}
