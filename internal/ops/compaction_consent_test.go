package ops

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// pushCursor pushes facts from d at the next install_seqs, with the given
// cursor and consent.
func pushCursor(e *env, d *device, cursor contract.Cursor, stale *protocol.StaleConsent, facts ...map[string]any) ([]protocol.PushResult, error) {
	var ops []protocol.PushOp
	acked := d.seq
	seq := d.seq
	for _, f := range facts {
		a, err := protocol.ParseFact(f)
		if err != nil {
			return nil, err
		}
		seq++
		ops = append(ops, protocol.PushOp{InstallSeq: seq, Fact: a})
	}
	if stale != nil {
		stale = &protocol.StaleConsent{Decision: stale.Decision, Through: seq}
	}
	inst := d.inst
	resp, err := e.svc.Push(context.Background(), protocol.PushRequest{AccountID: e.account, Cursor: cursor, InstallID: inst.InstallID,
		AckedInstallSeq: acked, Operations: ops, Stale: stale}, func(tx *storage.WriteTx) (*storage.Installation, error) {
		i, err := tx.Account(e.account).Installation(inst.InstallID)
		return &i, err
	})
	if err != nil {
		return nil, err
	}
	d.seq = resp.InstallWatermark
	return resp.Results, nil
}

// A discard (Use the server's library, PROTOCOL §17.7) on an account never
// compacted: the discarded change and the one after it depending on it are
// replayed by a rebuild from the archive as they were admitted (the
// discarded one rejected again), so the rebuild invariant and the
// acceptance witness hold.
func TestDiscardRebuilds(t *testing.T) {
	l := newListenEnv(t)
	a := l.device("A")
	l.pushOK(t, a, l.lfact(a, "favorite.set", copyRef(l.ref), map[string]any{"on": true}), "applied")
	l.clock += minute
	discarded := l.lfact(a, "favorite.set", copyRef(l.ref), map[string]any{"on": false})
	other := l.episodeRef(l.p, l.g, "two")
	later := l.lfact(a, "episode.mark_played", other, map[string]any{"reset_position": false})
	r, err := pushCursor(l.env, a, l.head(), &protocol.StaleConsent{Decision: "discard"}, discarded)
	if err != nil || r[0].Status != "accepted" || outcome(r[0]) != "rejected/discarded" {
		t.Fatalf("the discarded change: %+v, %v", r, err)
	}
	l.pushOK(t, a, later, "applied")
	if got := l.record("favorite"); !strings.Contains(got, `"on":true`) {
		t.Fatalf("the discarded change applied: favorite %s", got)
	}
	checkRebuild(t, l.svc, l.account)
}

// A device reconnecting below a compacted account's log floor pushes its
// unsent changes with stale consent before it takes what changed (PROTOCOL
// §17.9): that push is never refused as history_expired, and merges as the
// twin's; the same push without consent is refused, and so is a cursor of
// another log or epoch, consent or not.
func TestStalePushBelowLogFloor(t *testing.T) {
	tw := newHousehold(t, 21)
	tw.day(20)
	old := tw.comp.head()
	oldBase := tw.base.head()
	tw.day(20)
	tw.compact(CompactOptions{Horizon: 1})
	if old.Seq >= headPosition(t, tw.comp)[1]-1 {
		t.Fatalf("the old cursor %d is not below the log floor", old.Seq)
	}
	a, c := tw.devs["A"][0], tw.devs["A"][1]
	fav := tw.lfact("A", "favorite.set", "E3", map[string]any{"on": true})
	c.author, c.last = a.author, a.last
	_, err := pushCursor(tw.comp, c, old, nil, fav)
	var perr *protocol.Error
	if !errors.As(err, &perr) || perr.Status != 410 || perr.Code != "history_expired" {
		t.Fatalf("a push below the log floor without consent: %v", err)
	}
	wrong := old
	wrong.Epoch++
	if _, err := pushCursor(tw.comp, c, wrong, &protocol.StaleConsent{Decision: "merge"}, fav); !errors.As(err, &perr) || perr.Code != "lineage_mismatch" {
		t.Fatalf("a cursor of another epoch with consent: %v", err)
	}
	got, err := pushCursor(tw.comp, c, old, &protocol.StaleConsent{Decision: "merge"}, fav)
	if err != nil {
		t.Fatalf("a push below the log floor with consent: %v", err)
	}
	want, err := pushCursor(tw.base, a, oldBase, nil, fav)
	if err != nil {
		t.Fatal(err)
	}
	if answers(got) != answers(want) {
		t.Fatalf("the merge below the floor: %s, the twin: %s", answers(got), answers(want))
	}
	tw.compare("after the push below the log floor")
}

// A device the server holds fewer of its operations for than it
// acknowledged (an undetected rollback of the server, the same epoch) is
// told lineage_mismatch, so it recovers, before anything answers
// history_expired (PROTOCOL §17.9): its pull with nothing to send, its push,
// with consent or not, below a compacted account's log floor. Commit 0's
// digest is fixed, and checked below the floor too.
func TestAckedAboveConsumedBelowLogFloor(t *testing.T) {
	tw := newHousehold(t, 23)
	tw.day(20)
	old := tw.comp.head()
	tw.day(20)
	tw.compact(CompactOptions{Horizon: 1})
	if old.Seq >= headPosition(t, tw.comp)[1]-1 {
		t.Fatalf("the old cursor %d is not below the log floor", old.Seq)
	}
	c := tw.devs["A"][1]
	code := func(err error) string {
		var perr *protocol.Error
		if errors.As(err, &perr) {
			return perr.Code
		}
		return fmt.Sprint(err)
	}
	pull := func(cursor contract.Cursor, acked int64) string {
		_, err := tw.comp.svc.Pull(context.Background(), protocol.PullRequest{AccountID: tw.comp.account, Cursor: cursor, InstallID: c.inst.InstallID,
			AckedInstallSeq: acked})
		return code(err)
	}
	if got := pull(old, c.seq); got != "history_expired" {
		t.Fatalf("a pull below the log floor: %s; want history_expired", got)
	}
	if got := pull(old, c.seq+5); got != "lineage_mismatch" {
		t.Fatalf("a pull below the log floor acknowledging operations the server lacks: %s; want lineage_mismatch", got)
	}
	fav := tw.lfact("A", "favorite.set", "E3", map[string]any{"on": true})
	c.author, c.last = tw.devs["A"][0].author, tw.devs["A"][0].last
	for _, stale := range []*protocol.StaleConsent{nil, {Decision: "merge"}} {
		ahead := *c
		ahead.seq = c.seq + 5 // acked is the device's seq
		if _, err := pushCursor(tw.comp, &ahead, old, stale, fav); code(err) != "lineage_mismatch" {
			t.Fatalf("a push (consent %v) below the log floor acknowledging operations the server lacks: %s; want lineage_mismatch", stale != nil, code(err))
		}
	}
	zero := contract.Cursor{LogID: old.LogID, Epoch: old.Epoch, Seq: 0, Digest: make([]byte, 32)}
	if zero.Epoch != tw.comp.head().Epoch {
		t.Fatal("the account has more than one epoch")
	}
	if got := pull(zero, c.seq); got != "history_expired" {
		t.Fatalf("a pull from commit 0 below the log floor: %s; want history_expired", got)
	}
	zero.Digest = append([]byte{1}, make([]byte, 31)...)
	if got := pull(zero, c.seq); got != "lineage_mismatch" {
		t.Fatalf("a pull from commit 0 with another digest: %s; want lineage_mismatch", got)
	}
	if _, err := pushCursor(tw.comp, c, zero, &protocol.StaleConsent{Decision: "merge"}, fav); code(err) != "lineage_mismatch" {
		t.Fatalf("a push with consent from commit 0 with another digest: %s; want lineage_mismatch", code(err))
	}
}

// On an account never compacted there is no horizon: a fact whose client
// clock is before 1970, from a phone with nothing before it (so nothing
// raises its normalized time), is admitted, never answered late.
func TestNoLateWithoutHorizon(t *testing.T) {
	l := newListenEnv(t)
	c := l.device("C")
	f := l.lfact(c, "favorite.set", copyRef(l.ref), map[string]any{"on": true})
	f["client_time"] = int64(-5_000)
	r := l.push(c, f)
	if r[0].Status != "accepted" || outcome(r[0]) != "applied" {
		t.Fatalf("a fact from before 1970 on an uncompacted account: %+v", r[0])
	}
}

// CompactionSamePositionReceiptReupload (PROTOCOL §17.3): a recovery that
// uploads a compacted fact's receipt at its own position is answered as the
// uncompacted twin answers it, from receipt_hash: the receipt as signed is
// known, another receipt signed for the same position is a conflict.
func TestCompactionSamePositionReceiptReupload(t *testing.T) {
	tw := newHousehold(t, 22)
	tw.day(10)
	fav := tw.lfact("A", "favorite.set", "E2", map[string]any{"on": true})
	d := tw.devs["A"]
	d[1].author, d[1].last = d[0].author, d[0].last
	rb := tw.pushTo(tw.base, d[0], nil, fav)
	rc := tw.pushTo(tw.comp, d[1], nil, fav)
	tw.day(10)
	tw.compact(CompactOptions{})
	tw.compare("compacted")
	parsed, err := protocol.ParseFact(fav)
	if err != nil {
		t.Fatal(err)
	}
	answer := func(e *env, receipt map[string]any, change bool) string {
		if change {
			r := map[string]any{}
			for k, v := range receipt {
				if k != "mac" {
					r[k] = v
				}
			}
			n, _ := integer(receipt["normalized_time"])
			r["normalized_time"] = n + 1
			keys, err := e.svc.Store.ReceiptKeys(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			r = normalizeJSON(r).(map[string]any)
			if r["mac"], err = contract.SignedMAC(keys[0].Secret, e.account, r); err != nil {
				t.Fatal(err)
			}
			receipt = r
		}
		rec, _ := e.startRecovery(t, e.successor(t, e.devices["B"]), nil)
		resp := rec.upload(t, []protocol.RecoveryEntry{{Fact: parsed, Receipt: receipt}})
		if len(resp.Results) != 1 {
			t.Fatalf("upload: %+v", resp.Results)
		}
		rec.finish(t, true)
		return resp.Results[0].Status
	}
	for _, change := range []bool{false, true} {
		want := map[bool]string{false: "known", true: "conflict"}[change]
		base, comp := answer(tw.base, rb[0].Receipt, change), answer(tw.comp, rc[0].Receipt, change)
		if base != want || comp != want {
			t.Fatalf("another receipt %v: the twin answers %s, the compacted account %s, want %s", change, base, comp, want)
		}
	}
	tw.compare("after the uploads")
}
