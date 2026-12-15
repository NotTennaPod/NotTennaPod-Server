package ops

import (
	"context"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// One rule says a recovery is open: the recovery period (PROTOCOL §17.14).
// A device's recovery session it never finished (a phone reinstalled or
// wiped) does not freeze F once the period has ended.
func TestAbandonedRecoverySessionDoesNotFreezeF(t *testing.T) {
	l := newListenEnv(t)
	a := l.device("A")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	backup := l.backup(t)
	l.restore(t, backup)
	a2 := l.successor(t, a)
	l.startRecovery(t, a2, nil) // never finished
	l.clock += minute
	l.pushOK(t, a2, l.lfact(a2, "favorite.set", l.ref, map[string]any{"on": false}), "applied")
	l.endRecovery(t)
	l.advanceBase(t, l.headRevision())
}

// The seal report traces only this restore's lost timeline (PROTOCOL
// §17.14): after a second restore, the seals an earlier recovery uploaded
// are no target, so before any device returns nothing is offered.
func TestSecondRestoreOffersNothingFromEarlierSeals(t *testing.T) {
	ctx := context.Background()
	l := newListenEnv(t)
	a := l.device("A")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	first := l.backup(t)
	atFirst := l.headSeq(t)
	l.clock += minute
	l.pushOK(t, a, l.lfact(a, "episode.mark_played", l.ref, map[string]any{"reset_position": true}), "applied")
	lost := l.logCommits(t, atFirst)
	seals := l.lostSeals(t, atFirst)
	l.restore(t, first)
	a2 := l.successor(t, a)
	r, _ := l.startRecovery(t, a2, nil)
	r.upload(t, own(lost, a))
	if err := l.svc.Store.Write(ctx, func(tx *storage.WriteTx) error {
		for _, s := range seals {
			if _, err := tx.Account(l.account).StoreSeal(s.Seal, s.Members); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	r.finish(t, true)
	l.endRecovery(t)
	l.clock += minute
	l.pushOK(t, a2, l.lfact(a2, "favorite.set", l.ref, map[string]any{"on": false}), "applied")
	second := l.backup(t)
	l.clock += minute
	l.pushOK(t, a2, l.lfact(a2, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	l.restore(t, second)
	page, err := HistoryReport(ctx, l.svc.Store, time.UnixMilli(l.clock))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range page["accounts"].([]any) {
		rec, ok := line.(map[string]any)["recovery"].(map[string]any)
		if !ok || rec["open"] != true {
			t.Fatalf("no open recovery after the second restore: %+v", line)
		}
		if rec["offer"] != nil {
			t.Fatalf("an offer before any device returned: %+v", rec)
		}
		if rep := rec["report"].(storage.SealReport); rep.Traced {
			t.Fatalf("the report traced an earlier recovery's seals: %+v", rep)
		}
	}
}
