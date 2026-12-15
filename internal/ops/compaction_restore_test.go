package ops

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// A compacted account without a replay base, restored (PROTOCOL §17.14, "A
// derivation that cannot go ahead"): every upload entry is refused
// before_floor, nothing changes, and the device sends its own changes again
// as late ones.

// compactedRestore is a library whose podcast the server fetched, compacted
// (before the backup, or after the restore), a backup, a day the backup
// lacks (C's favourite, and the same refresh of the podcast applied again,
// whose decision competes with the compacted one: the same type and
// subject), and the restore. B pulled everything before the loss.
type compactedRestore struct {
	*queueEnv
	b, c *device
	lost []replicaCommit
}

func newCompactedRestore(t *testing.T, compactAfterRestore bool) *compactedRestore {
	t.Helper()
	q := newQueueEnv(t, "one", "two", "three")
	q.replayCheck = false
	q.noRebuild = "it is compacted"
	s := &compactedRestore{queueEnv: q}
	a := q.device("A")
	s.b, s.c = q.device("B"), q.device("C")
	q.pushOK(t, a, q.lfact(a, "favorite.set", q.refs["one"], map[string]any{"on": true}), "applied")
	q.pushOK(t, a, q.add(t, a, atEnd(), "", "one", "two"), "applied")
	refresh := newID()
	s.fetch(t, refresh, idItem{"guid-F1", "F1", "https://cdn.example.com/F1.mp3", q.clock - day})
	if !compactAfterRestore {
		s.compact(t)
	}
	backup := q.backup(t)
	atBackup := q.headSeq(t)
	q.clock += day
	q.pushOK(t, s.c, q.lfact(s.c, "favorite.set", q.refs["three"], map[string]any{"on": true}), "applied")
	s.fetch(t, refresh, idItem{"guid-F1", "F1", "https://cdn.example.com/F1.mp3", q.clock - 2*day},
		idItem{"guid-F2", "F2", "https://cdn.example.com/F2.mp3", q.clock - day})
	s.lost = q.logCommits(t, atBackup)
	q.restore(t, backup)
	if compactAfterRestore {
		s.compact(t)
	}
	s.b, s.c = q.successor(t, s.b), q.successor(t, s.c)
	return s
}

// fetch applies a server fetch of the podcast as refresh.
func (s *compactedRestore) fetch(t *testing.T, refresh string, items ...idItem) {
	t.Helper()
	ctx := context.Background()
	x := ServerFetch{PodcastID: s.p, GenerationID: s.g, RefreshID: refresh, FetchTime: s.clock, Feed: idFeed(t, s.clock, items...),
		Namespace: s.namespace, Bases: map[string]string{}}
	if err := s.svc.ServerCommit(ctx, s.account, func(c *protocol.ApplyContext) error {
		rc, err := CaptureRefresh(c, s.p)
		x.RefreshBy, x.Bases = rc.RefreshBy, rc.Bases
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.svc.ServerCommit(ctx, s.account, func(c *protocol.ApplyContext) error { return ApplyServerFetch(c, x) }); err != nil {
		t.Fatal(err)
	}
}

// compact compacts the account through its head.
func (s *compactedRestore) compact(t *testing.T) {
	t.Helper()
	f := headPosition(t, s.env)
	s.endRecovery(t) // a restore's recovery, ended by its owner: F moves again
	rep, err := Compact(context.Background(), s.svc, s.account, CompactOptions{F: f, LogFloor: f[1], Horizon: 1})
	if err != nil || rep.Held != "" || rep.Folded == 0 {
		t.Fatalf("compaction: %+v, %v", rep, err)
	}
}

// refused uploads list from d and checks the answer of a compacted account
// that has no replay base (PROTOCOL §17.14, "A derivation that cannot go
// ahead"): every entry is before_floor ("floor"), as if F were at the head,
// nothing changes and nothing is derived. The device then merges its own
// changes by itself, as late arrivals at the head.
func (s *compactedRestore) refused(t *testing.T, d *device, list []protocol.RecoveryEntry) {
	t.Helper()
	r, _ := s.startRecovery(t, d, nil)
	head := s.head()
	all0 := protocol.RecoveryDerivations()
	resp, err := s.svc.RecoveryUpload(context.Background(), protocol.RecoveryUploadRequest{AccountID: s.account, InstallID: d.inst.InstallID,
		RecoveryID: r.id, Entries: list, Steps: protocol.AllRecoveryEndSteps}, r.authorize)
	if err != nil {
		t.Fatalf("the upload on a compacted account without a replay base: %v; want an answer per entry", err)
	}
	for _, x := range resp.Results {
		if x.Status != "before_floor" || x.Reason != "floor" {
			t.Fatalf("entry %s: %s (%s); want before_floor (floor)", x.ID, x.Status, x.Reason)
		}
	}
	if after := s.head(); after.Seq != head.Seq || after.Epoch != head.Epoch {
		t.Fatalf("the refused upload committed: head %d/%d, was %d/%d", after.Epoch, after.Seq, head.Epoch, head.Seq)
	}
	if all := protocol.RecoveryDerivations(); all != all0 {
		t.Fatalf("the refused upload derived the account: %d derivations, were %d", all, all0)
	}
	if pending, err := s.svc.DerivationPending(context.Background(), s.account); err != nil || pending {
		t.Fatalf("the refused upload left a derivation pending: %v %v", pending, err)
	}
}

// mergeOwn is a device sending its own refused changes again as late
// arrivals (PROTOCOL §17.14, "Merging after a restore": the same fact in a
// new slot of its installation, admitted at the head).
func (s *compactedRestore) mergeOwn(t *testing.T, d *device, list []protocol.RecoveryEntry) {
	t.Helper()
	var ops []protocol.PushOp
	acked := d.seq
	for _, x := range list {
		if x.Fact == nil {
			continue
		}
		d.seq++
		ops = append(ops, protocol.PushOp{InstallSeq: d.seq, Fact: x.Fact})
	}
	inst := d.inst
	resp, err := s.svc.Push(context.Background(), protocol.PushRequest{AccountID: s.account, Cursor: s.head(), InstallID: inst.InstallID,
		AckedInstallSeq: acked, Operations: ops}, func(tx *storage.WriteTx) (*storage.Installation, error) {
		i, err := tx.Account(s.account).Installation(inst.InstallID)
		return &i, err
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range resp.Results {
		if x.Status != "accepted" {
			t.Fatalf("the merged change: %+v", x)
		}
	}
}

// A compacted account restored from its backup, without a replay base: C's
// upload of its lost favourite is refused before_floor rather than failing,
// and C's phone then sends it again, admitted at the head.
func TestUploadRefusedOnACompactedAccountWithoutABase(t *testing.T) {
	s := newCompactedRestore(t, false)
	mine := own(s.lost, s.c)
	s.refused(t, s.c, mine)
	s.mergeOwn(t, s.c, mine)
	if got := s.records()["episode/"+s.refs["three"]["episode_id"].(string)+"/favorite"]; !strings.Contains(got, `"on":true`) {
		t.Errorf("the merged favourite: %s", got)
	}
}

// B uploads the lost fetch, whose decision competes with the compacted
// fetch's: refused before_floor, entry by entry (not a server error, which a
// job would try again).
func TestCompetingDecisionRefusedOnACompactedAccountWithoutABase(t *testing.T) {
	s := newCompactedRestore(t, false)
	s.refused(t, s.b, entries(s.lost))
}

// Compaction after a restore, once the owner ended the recovery: the
// upload is then refused before_floor.
func TestUploadRefusedAfterARestoredAccountIsCompacted(t *testing.T) {
	s := newCompactedRestore(t, true)
	s.refused(t, s.c, own(s.lost, s.c))
}

// An upload on a compacted account without a replay base is answered at
// once (it joins nothing), every entry before_floor: nothing is tried
// again.
func TestRecoveryJobEndsOnACompactedAccount(t *testing.T) {
	s := newCompactedRestore(t, false)
	ctx := context.Background()
	var attempts atomic.Int32
	s.svc.SetRecoveryJobHooksForTest(func(point string) error {
		if point == "attempt" {
			attempts.Add(1)
		}
		return nil
	}, 5*time.Minute, time.Millisecond)
	stop, err := s.svc.StartRecoveryJobs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	sw := &restoreScenario{queueEnv: s.queueEnv}
	var resp *protocol.RecoveryUploadResponse
	var upErr error
	sw.submitter(t, s.c, 31, own(s.lost, s.c), &resp, &upErr)()
	if upErr != nil || resp == nil || len(resp.Results) == 0 {
		t.Fatalf("the job's answer: %+v, %v; want before_floor answers", resp, upErr)
	}
	for _, x := range resp.Results {
		if x.Status != "before_floor" {
			t.Fatalf("the job's answer for %s: %s; want before_floor", x.ID, x.Status)
		}
	}
	if n := attempts.Load(); n > 1 {
		t.Fatalf("the job ran %d attempts; want at most 1", n)
	}
	waitFor(t, func() bool { return s.jobRows(t) == 0 })
}
