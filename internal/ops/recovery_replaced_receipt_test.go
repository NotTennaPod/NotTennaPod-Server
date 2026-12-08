package ops

import (
	"context"
	"strings"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// twoTimelines is a fact (Y's favorite) admitted on a day the backup lacks,
// depending on X's earlier favorite of the same episode; on a second
// timeline, lost as well, neither device declared favorites and both were
// rejected. Y holds both of its receipts; nobody recovers X's.
type twoTimelines struct {
	*listenEnv
	x, y, c       *device
	dep, f        map[string]any
	first, second []replicaCommit
	ry            *recovery
	backup        string
}

func newTwoTimelines(t *testing.T) *twoTimelines {
	t.Helper()
	const without, with = `["history","inbox","queue","statistics"]`, `["favorites","history","inbox","queue","statistics"]`
	l := newListenEnv(t)
	tt := &twoTimelines{listenEnv: l, x: l.device("X"), y: l.device("Y"), c: l.device("C")}
	l.setCapabilities(t, tt.x, with)
	l.setCapabilities(t, tt.y, with)
	tt.backup = l.backup(t)
	atBackup := l.headSeq(t)
	l.clock += minute
	tt.dep = l.lfact(tt.x, "favorite.set", l.ref, map[string]any{"on": false})
	l.pushOK(t, tt.x, tt.dep, "applied")
	l.clock += minute
	tt.f = l.lfact(tt.y, "favorite.set", l.ref, map[string]any{"on": true}, tt.dep["op_id"].(string))
	l.pushOK(t, tt.y, tt.f, "applied")
	tt.first = l.logCommits(t, atBackup)
	l.restore(t, tt.backup)
	tt.x, tt.y, tt.c = l.successor(t, tt.x), l.successor(t, tt.y), l.successor(t, tt.c)
	l.setCapabilities(t, tt.x, without)
	l.setCapabilities(t, tt.y, without)
	atRestore := l.headSeq(t)
	l.clock += minute
	l.pushOK(t, tt.x, tt.dep, "rejected/capability_not_declared")
	l.pushOK(t, tt.y, tt.f, "rejected/capability_not_declared")
	tt.second = l.logCommits(t, atRestore)
	l.restore(t, tt.backup) // the second timeline is lost too
	tt.x, tt.y, tt.c = l.successor(t, tt.x), l.successor(t, tt.y), l.successor(t, tt.c)
	l.setCapabilities(t, tt.x, with)
	l.setCapabilities(t, tt.y, with)
	tt.ry, _ = l.startRecovery(t, tt.y, nil)
	return tt
}

func (tt *twoTimelines) op() string { return tt.f["op_id"].(string) }

// The original receipt that admits a fact the archive rejects replaces it
// while the fact's dependency is missing: Y's upload of its later
// (rejecting) receipt and then its original joins the one and replaces it
// with the other, and Y's favorite is held back. X's push of its favorite
// then makes it take effect after X's, as in the whole archive's replay,
// without Y uploading anything again; a backup taken before that push is
// not settled.
func TestOriginalReceiptAdmittingARejectedFactWaitsForItsDependency(t *testing.T) {
	dependencyArrives(t, func(t *testing.T) *twoTimelines {
		tt := newTwoTimelines(t)
		resp := tt.ry.upload(t, append(factEntries(tt.second, tt.op()), factEntries(tt.first, tt.op())...))
		if st := statuses(resp); st["joined"] != 1 || st["replaced"] != 1 || len(st) != 2 {
			t.Fatalf("Y's upload: %v", st)
		}
		tt.fullDerivationAgrees(t, "after Y's upload")
		if got := tt.record("favorite"); got != "" {
			t.Fatalf("favorite = %s before its dependency", got)
		}
		return tt
	})
}

// A device that uploads its original receipt once and never again (its own
// archive then holds the server's rejecting receipt, which it uploads and
// finishes with) needs nothing more: Y's favorite takes effect when X
// pushes the dependency.
func TestAnOriginalReceiptUploadedOnceTakesEffectWithItsDependency(t *testing.T) {
	tt := newTwoTimelines(t)
	if st := statuses(tt.ry.upload(t, factEntries(tt.second, tt.op()))); st["joined"] != 1 || len(st) != 1 {
		t.Fatalf("the rejecting receipt: %v", st)
	}
	if st := statuses(tt.ry.upload(t, factEntries(tt.first, tt.op()))); st["replaced"] != 1 || len(st) != 1 {
		t.Fatalf("Y's original: %v", st)
	}
	if st := statuses(tt.ry.upload(t, factEntries(tt.second, tt.op()))); st["known"] != 1 || len(st) != 1 {
		t.Fatalf("Y's rejecting receipt again: %v", st)
	}
	tt.ry.finish(t, true)
	tt.fullDerivationAgrees(t, "after Y's finish")
	tt.clock += minute
	tt.pushOK(t, tt.x, tt.dep, "applied")
	tt.fullDerivationAgrees(t, "after X's push")
	tt.expect(t, "favorite", favoriteValue(tt, true))
}

func favoriteValue(tt *twoTimelines, on bool) string {
	if on {
		return `{"generation_id":"` + tt.g + `","on":true}`
	}
	return `{"generation_id":"` + tt.g + `","on":false}`
}

// An archive that holds such an original in place of the rejecting
// receipt, read again at a restart, holds the fact back for its dependency
// just as the replacement's own derivation does.
func TestArchivedReplacementWithoutItsDependency(t *testing.T) {
	dependencyArrives(t, func(t *testing.T) *twoTimelines {
		tt := newTwoTimelines(t)
		if st := statuses(tt.ry.upload(t, factEntries(tt.second, tt.op()))); st["joined"] != 1 || len(st) != 1 {
			t.Fatalf("Y's upload: %v", st)
		}
		tt.replaceDirectly(t, factEntries(tt.first, tt.op())[0])
		if _, err := tt.svc.Rebuild(context.Background(), tt.account); err != nil {
			t.Fatal(err)
		}
		tt.restart(t)
		tt.fullDerivationAgrees(t, "after the restart")
		if got := tt.record("favorite"); got != "" {
			t.Fatalf("favorite = %s before its dependency", got)
		}
		return tt
	})
}

// dependencyArrives checks a state in which Y's admitted favorite is held
// back for X's: X's push of the dependency derives the account, and a
// backup taken before it is not settled, so a recovery of that push after
// the backup's restore derives the whole archive. Either way Y's favorite
// takes effect after X's, as in the whole archive's replay.
func dependencyArrives(t *testing.T, setup func(t *testing.T) *twoTimelines) {
	t.Run("the dependency's push", func(t *testing.T) {
		tt := setup(t)
		before := protocol.PushDerivations()
		tt.clock += minute
		tt.pushOK(t, tt.x, tt.dep, "applied")
		tt.fullDerivationAgrees(t, "after X's push")
		tt.expect(t, "favorite", favoriteValue(tt, true))
		if n := protocol.PushDerivations() - before; n != 1 {
			t.Fatalf("%d push derivations; want 1", n)
		}
	})
	t.Run("a backup before it", func(t *testing.T) {
		tt := setup(t)
		backup := tt.backup2(t)
		atBackup := tt.headSeq(t)
		tt.clock += minute
		tt.pushOK(t, tt.x, tt.dep, "applied")
		lost := tt.logCommits(t, atBackup)
		tt.restore(t, backup)
		tt.x = tt.successor(t, tt.x)
		all0, rewound0 := derivations(t)
		rx, _ := tt.startRecovery(t, tt.x, nil)
		if st := statuses(rx.upload(t, own(lost, tt.x))); st["joined"] != 1 || len(st) != 1 {
			t.Fatalf("X's upload: %v", st)
		}
		if all, rewound := derivations(t); all-all0 != 1 || rewound-rewound0 != 0 {
			t.Fatalf("%d derivations, %d from the restored state; want 1 and 0", all-all0, rewound-rewound0)
		}
		tt.fullDerivationAgrees(t, "after X's upload")
		tt.expect(t, "favorite", favoriteValue(tt, true))
	})
}

func (tt *twoTimelines) backup2(t *testing.T) string { return tt.env.backup(t) }

// replaceDirectly writes the original receipt in place of the archived one
// in the archive alone, as ReplaceReceipt does in a recovery upload.
func (tt *twoTimelines) replaceDirectly(t *testing.T, orig protocol.RecoveryEntry) {
	t.Helper()
	receipt, err := contract.Canonical(orig.Receipt)
	if err != nil {
		t.Fatal(err)
	}
	epoch, _ := integer(orig.Receipt["epoch"])
	seq, _ := integer(orig.Receipt["seq"])
	index, _ := integer(orig.Receipt["index"])
	outcome, _ := orig.Receipt["outcome"].(string)
	if outcome == "rejected" {
		t.Fatalf("the original receipt rejects: %v", orig.Receipt)
	}
	if err := tt.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		acct := tx.Account(tt.account)
		row, err := acct.Fact(tt.op())
		if err != nil {
			return err
		}
		head, err := acct.Head()
		if err != nil {
			return err
		}
		row.Receipt, row.Outcome, row.Frontier, row.Epoch, row.Seq, row.ReceiptIndex = receipt, outcome, "[]", epoch, seq, index
		row.NodePubEpoch, row.NodePubSeq = head.Epoch, head.Seq
		return acct.ReplaceReceipt(row, tt.clock)
	}); err != nil {
		t.Fatal(err)
	}
}

// End-of-request steps run on their own (a direct caller's upload without
// them, then RecoveryFinish) resolve a registration whose podcast another
// registration, held back for it, joined: the account is derived again, and
// the held-back registration takes effect as in the whole archive's replay.
func TestRecoveryEndOnItsOwnDerivesWhatItResolves(t *testing.T) {
	const feed = "https://example.com/held"
	h := newHeldBackDay(t, feed, func(e *env, b *device) []map[string]any {
		return []map[string]any{e.fact(b, "podcast.register_preview", nil, []any{}, map[string]any{"feed_url": feed})}
	}, nil, nil)
	rb, _ := h.startRecovery(t, h.b, nil)
	resp, err := h.svc.RecoveryUpload(context.Background(), protocol.RecoveryUploadRequest{AccountID: h.account, InstallID: h.b.inst.InstallID,
		RecoveryID: rb.id, Entries: own(h.lost, h.b)}, rb.authorize)
	if err != nil {
		t.Fatal(err)
	}
	if st := statuses(resp); st["joined"] != 1 || len(st) != 1 {
		t.Fatalf("B's upload: %v", st)
	}
	rb.finish(t, true)
	h.fullDerivationAgrees(t, "after B's finish")
	if s := h.subscription(); !strings.Contains(s, `"state":"subscribed"`) {
		t.Fatalf("subscription = %s; want subscribed", s)
	}
}
