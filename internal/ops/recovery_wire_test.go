package ops

// Recovery's protocol-2 wire against the real operations (PROTOCOL §17.14):
// the inventory and its preview per entry, superseded receipt uploads, the
// fork's delta, and when the account's derivation starts.

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// inventoryOf is an entry's inventory line: a fact's receipt position, or
// a decision's rank.
func inventoryOf(e protocol.RecoveryEntry) protocol.InventoryEntry {
	if e.Decision != nil {
		ep, _ := integer(e.Decision["epoch"])
		sq, _ := integer(e.Decision["seq"])
		return protocol.InventoryEntry{Kind: "decision", ID: e.Decision["decision_id"].(string), Rank: [2]int64{ep, sq}}
	}
	ep, _ := integer(e.Receipt["epoch"])
	sq, _ := integer(e.Receipt["seq"])
	ix, _ := integer(e.Receipt["index"])
	return protocol.InventoryEntry{Kind: "fact", ID: e.Fact.OpID, ContentHash: e.Fact.ContentHash, Position: [3]int64{ep, sq, ix}}
}

func (r *recovery) preview(t *testing.T, list []protocol.InventoryEntry) []protocol.PreviewResult {
	t.Helper()
	out, err := r.e.svc.RecoveryPreview(context.Background(), r.e.account, r.d.inst.InstallID, list, r.authorize)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func (r *recovery) inventory(t *testing.T, list []protocol.InventoryEntry, version int) []protocol.InventoryResult {
	t.Helper()
	out, err := r.e.svc.RecoveryInventory(context.Background(), r.e.account, r.d.inst.InstallID, r.id, list, r.authorize, version)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// uploadV2 is a protocol-2 upload request, final or not.
func (r *recovery) uploadV2(t *testing.T, list []protocol.RecoveryEntry, final bool) *protocol.RecoveryUploadResponse {
	t.Helper()
	resp, err := r.e.svc.RecoveryUpload(context.Background(), protocol.RecoveryUploadRequest{AccountID: r.e.account, InstallID: r.d.inst.InstallID,
		RecoveryID: r.id, Entries: list, Steps: protocol.AllRecoveryEndSteps, Protocol: protocol.Version2, Final: final}, r.authorize)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

// signed is a receipt this server's key signs (as a device holds one).
func (e *env) signed(t *testing.T, receipt map[string]any) map[string]any {
	t.Helper()
	keys, err := e.svc.Store.ReceiptKeys(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	r := normalizeJSON(receipt).(map[string]any)
	r["key_id"] = keys[0].ID
	if r["mac"], err = contract.SignedMAC(keys[0].Secret, e.account, r); err != nil {
		t.Fatal(err)
	}
	return r
}

// TestInventoryPreviewAnswers: the preview answers each entry with what the
// archive holds under its ID (unknown, admitted, rejected, conflict, held)
// and, apart, whether the floor guard would refuse its upload, with no
// recovery at all; the inventory answers have, need, conflict and, in
// protocol 2, before_floor (protocol 1 keeps need). Before the replay base
// passes them nothing is before_floor; once F is past them (the owner
// ended the recovery and the base moved) the lost fact and an unknown
// decision ranked before F are. (prefix_read is the upload's answer: an
// inventory entry names no decision's subject; TestFloorGuardSubjectReads.)
func TestInventoryPreviewAnswers(t *testing.T) {
	l := newListenEnv(t)
	a, b := l.device("A"), l.device("B")
	two := l.episodeRef(l.p, l.g, "two")
	fav := l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true})
	l.pushOK(t, a, fav, "applied")
	bad := l.lfact(a, "favorite.set", two, map[string]any{"on": "yes"})
	l.pushOK(t, a, bad, "rejected/invalid_payload")
	held := entries(l.logCommits(t, 0))
	backup := l.backup(t)
	atBackup := l.headSeq(t)
	l.clock += minute
	l.pushOK(t, a, l.lfact(a, "episode.mark_played", two, map[string]any{"reset_position": true}), "applied")
	lost := entries(l.logCommits(t, atBackup))
	l.restore(t, backup)
	b2 := l.successor(t, b)
	// The restored server commits on: F can be its head.
	l.clock += minute
	l.pushOK(t, b2, l.lfact(b2, "favorite.set", l.episodeRef(l.p, l.g, "three"), map[string]any{"on": true}), "applied")

	var list []protocol.InventoryEntry
	var decision protocol.RecoveryEntry
	for _, e := range held {
		if e.Decision != nil && decision.Decision == nil {
			decision = e
		}
	}
	find := func(es []protocol.RecoveryEntry, op string) protocol.InventoryEntry {
		for _, e := range es {
			if e.Fact != nil && e.Fact.OpID == op {
				return inventoryOf(e)
			}
		}
		t.Fatalf("%s not held", op)
		return protocol.InventoryEntry{}
	}
	conflict := find(held, fav["op_id"].(string))
	conflict.ContentHash = strings.Repeat("c", 64)
	list = append(list, find(held, fav["op_id"].(string)), find(held, bad["op_id"].(string)), inventoryOf(lost[0]), conflict,
		inventoryOf(decision), protocol.InventoryEntry{Kind: "decision", ID: newID(), Rank: [2]int64{1, 1}})
	want := []string{"admitted", "rejected", "unknown", "conflict", "held", "unknown"}

	check := func(stage string, results []protocol.PreviewResult, floored map[int]bool) {
		t.Helper()
		for i, r := range results {
			if r.Kind != list[i].Kind || r.ID != list[i].ID || r.Archive != want[i] || r.BeforeFloor != floored[i] ||
				(r.Reason == "floor") != floored[i] {
				t.Errorf("%s: entry %d: %+v, want %s before_floor %v", stage, i, r, want[i], floored[i])
			}
		}
	}
	// No recovery opened: the preview needs none.
	none := &recovery{e: l.env, d: b2}
	check("before F", none.preview(t, list), nil)

	// F past every entry: the owner ends the recovery, the base moves to the head.
	l.endRecovery(t)
	l.advanceBase(t, l.headRevision())
	l.markCompacted(t) // the floor guard is a compacted account's
	check("after closure, F at the head", none.preview(t, list), map[int]bool{2: true, 5: true})
	r, _ := l.startRecovery(t, b2, nil)
	statusOf := func(res []protocol.InventoryResult) []string {
		var out []string
		for _, x := range res {
			out = append(out, x.Status+"/"+x.Reason)
		}
		return out
	}
	if got := strings.Join(statusOf(r.inventory(t, list, protocol.Version2)), " "); got != "have/ have/ before_floor/floor conflict/ have/ before_floor/floor" {
		t.Errorf("the protocol-2 inventory: %s", got)
	}
	if got := strings.Join(statusOf(r.inventory(t, list, protocol.Version1)), " "); got != "have/ have/ need/ conflict/ have/ need/" {
		t.Errorf("the protocol-1 inventory: %s", got)
	}
}

// TestInventoryAfterClosureAnswersPerEntry: after the recovery closed, a
// three-batch inventory whose first batch holds only entries at or before
// F is answered per entry (before_floor each), and the later batches' need
// entries are uploaded and joined at their place: nothing is refused for
// the whole request, and evidence after F in a later batch is never
// skipped.
func TestInventoryAfterClosureAnswersPerEntry(t *testing.T) {
	l := newListenEnv(t)
	a, b := l.device("A"), l.device("B")
	two, three := l.episodeRef(l.p, l.g, "two"), l.episodeRef(l.p, l.g, "three")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	backup := l.backup(t)
	hB := l.headRevision()
	l.clock += minute
	l.pushOK(t, a, l.lfact(a, "episode.mark_played", two, map[string]any{"reset_position": true}), "applied")
	l.clock += minute
	l.pushOK(t, a, l.lfact(a, "favorite.set", three, map[string]any{"on": true}), "applied")
	lost := l.logCommits(t, hB.Seq)
	l.restore(t, backup)
	b2 := l.successor(t, b)
	l.endRecovery(t)
	l.advanceBase(t, hB) // F at the backup's head: the lost entries are after it
	l.markCompacted(t)
	r, _ := l.startRecovery(t, b2, nil)
	// Batch 1: entries the restored server lacks at or before F.
	early := []protocol.InventoryEntry{
		{Kind: "fact", ID: newID(), ContentHash: strings.Repeat("a", 64), Position: [3]int64{hB.Epoch, 1, 5}},
		{Kind: "fact", ID: newID(), ContentHash: strings.Repeat("b", 64), Position: [3]int64{hB.Epoch, hB.Seq, 9}},
	}
	for i, res := range r.inventory(t, early, protocol.Version2) {
		if res.Status != "before_floor" || res.Reason != "floor" {
			t.Errorf("batch 1, entry %d: %+v", i, res)
		}
	}
	twin := l.records()
	for n, c := range lost {
		var list []protocol.InventoryEntry
		for _, e := range c.entries {
			list = append(list, inventoryOf(e))
		}
		for i, res := range r.inventory(t, list, protocol.Version2) {
			if res.Status != "need" {
				t.Fatalf("batch %d, entry %d: %+v", n+2, i, res)
			}
		}
		if st := statuses(r.uploadV2(t, c.entries, n == len(lost)-1)); st["joined"] != len(c.entries) {
			t.Fatalf("batch %d's upload: %v", n+2, st)
		}
	}
	waitDerived(t, l.env)
	key := "episode/" + three["episode_id"].(string) + "/favorite"
	if !strings.Contains(l.records()[key], `"on":true`) || strings.Contains(twin[key], `"on":true`) {
		t.Errorf("the lost favorite did not rejoin: %s (was %s)", l.records()[key], twin[key])
	}
}

// waitDerived waits until the account has no pending derivation and its
// runner has let go of the account (a finish meanwhile is answered busy).
func waitDerived(t *testing.T, e *env) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		pending, err := e.svc.DerivationPending(context.Background(), e.account)
		if err != nil {
			t.Fatal(err)
		}
		if !pending && !e.svc.Rebuilding(e.account) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the derivation is still pending (pending %v, the account claimed %v; the last derivation %+v)", pending,
				e.svc.Rebuilding(e.account), protocol.LastDerivationForTest())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestSupersededUploadAnswers: an uploaded superseded receipt version
// (PROTOCOL §17.14) is joined, known when held (also the fact's own current
// receipt, which inserts nothing), invalid_receipt when its MAC fails,
// dependency_missing until its fact is archived (then joined, in a later
// request or later in the same one), and before_floor (guard b) once its
// fact's receipt is at or before F. A version that only completes seal
// membership changes nothing derived and appends no commit; an admitting
// version of a fact whose receipt rejects it is derived.
func TestSupersededUploadAnswers(t *testing.T) {
	l := newListenEnv(t)
	a, b := l.device("A"), l.device("B")
	two := l.episodeRef(l.p, l.g, "two")
	fav := l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true})
	l.pushOK(t, a, fav, "applied")
	bad := l.lfact(a, "favorite.set", two, map[string]any{"on": "yes"})
	l.pushOK(t, a, bad, "rejected/invalid_payload")
	held := entries(l.logCommits(t, 0))
	backup := l.backup(t)
	atBackup := l.headSeq(t)
	l.clock += minute
	mark := l.lfact(a, "episode.mark_played", two, map[string]any{"reset_position": true})
	l.pushOK(t, a, mark, "applied")
	lost := own(l.logCommits(t, atBackup), a)
	l.restore(t, backup)
	b2 := l.successor(t, b)
	r, _ := l.startRecovery(t, b2, nil)

	receiptOf := func(es []protocol.RecoveryEntry, op string) map[string]any {
		for _, e := range es {
			if e.Fact != nil && e.Fact.OpID == op {
				return e.Receipt
			}
		}
		t.Fatalf("%s not held", op)
		return nil
	}
	version := func(op string, from map[string]any, seq int64, outcome string) map[string]any {
		v := map[string]any{"op_id": op, "content_hash": from["content_hash"], "outcome": outcome, "normalized_time": from["normalized_time"],
			"epoch": int64(1), "seq": seq, "index": int64(0)}
		if outcome == "rejected" {
			v["frontier"] = []any{}
		}
		return l.signed(t, v)
	}
	count := func() int {
		n := 0
		if err := l.svc.Store.Read(context.Background(), func(rt *storage.ReadTx) error {
			sup, err := rt.Account(l.account).SupersededByFact()
			for _, list := range sup {
				n += len(list)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return n
	}
	one := func(e protocol.RecoveryEntry) protocol.RecoveryResult {
		t.Helper()
		resp := r.uploadV2(t, []protocol.RecoveryEntry{e}, false)
		return resp.Results[0]
	}
	favRcpt := receiptOf(held, fav["op_id"].(string))
	kept := version(fav["op_id"].(string), favRcpt, 90, "applied")
	head, records, before := l.headSeq(t), l.records(), count()
	if res := one(protocol.RecoveryEntry{Superseded: kept}); res.Kind != "superseded" || res.ID != fav["op_id"] || res.Status != "joined" {
		t.Fatalf("a new version: %+v", res)
	}
	if count() != before+1 || l.headSeq(t) != head {
		t.Fatalf("a version that completes seal membership: %d kept (was %d), head %d (was %d)", count(), before, l.headSeq(t), head)
	}
	sameRecords(t, records, l.records())
	if res := one(protocol.RecoveryEntry{Superseded: kept}); res.Status != "known" {
		t.Fatalf("the same version again: %+v", res)
	}
	if res := one(protocol.RecoveryEntry{Superseded: favRcpt}); res.Status != "known" || count() != before+1 {
		t.Fatalf("the fact's own receipt as superseded: %+v, %d kept", res, count())
	}
	tampered := map[string]any{}
	for k, v := range kept {
		tampered[k] = v
	}
	tampered["seq"] = json.Number("91")
	if res := one(protocol.RecoveryEntry{Superseded: tampered}); res.Status != "invalid_receipt" {
		t.Fatalf("a tampered version: %+v", res)
	}
	// A version of the lost mark before the mark itself: missing until it
	// is archived, then joined, in a later request or later in the same one.
	markRcpt := receiptOf(lost, mark["op_id"].(string))
	early := version(mark["op_id"].(string), markRcpt, 1, "applied")
	if res := one(protocol.RecoveryEntry{Superseded: early}); res.Status != "dependency_missing" || len(res.Missing) != 1 || res.Missing[0] != mark["op_id"] {
		t.Fatalf("a version of a fact not archived: %+v", res)
	}
	resp := r.uploadV2(t, append([]protocol.RecoveryEntry{{Superseded: early}}, lost...), true)
	if st := statuses(resp); st["joined"] != len(lost)+1 {
		t.Fatalf("the version with its fact: %+v", resp.Results)
	}
	waitDerived(t, l.env)
	// An admitting version of the rejected fact: it becomes a node (derived).
	head = l.headSeq(t)
	if res := one(protocol.RecoveryEntry{Superseded: version(bad["op_id"].(string), receiptOf(held, bad["op_id"].(string)), 95, "applied")}); res.Status != "joined" {
		t.Fatalf("an admitting version of a rejected fact: %+v", res)
	}
	waitDerived(t, l.env)
	if l.headSeq(t) == head {
		t.Errorf("an admitting version of a rejected fact was not derived")
	}
	// Guard (b): once the fact's receipt is at or before F.
	l.clock += minute
	l.pushOK(t, b2, l.lfact(b2, "favorite.set", l.episodeRef(l.p, l.g, "three"), map[string]any{"on": true}), "applied")
	l.endRecovery(t)
	l.advanceBase(t, l.headRevision())
	l.markCompacted(t)
	if res := one(protocol.RecoveryEntry{Superseded: version(fav["op_id"].(string), favRcpt, 97, "applied")}); res.Status != "before_floor" || res.Reason != "floor" {
		t.Fatalf("a version of a fact at or before F: %+v", res)
	}
	// What the server holds is known before the guard: no problem recorded.
	for _, held := range []map[string]any{kept, favRcpt} {
		if res := one(protocol.RecoveryEntry{Superseded: held}); res.Status != "known" {
			t.Errorf("a held version of a fact at or before F: %+v, want known", res)
		}
	}
	// The uploaded version's own position counts: a rejected fact after F,
	// with an admitting version at or before F.
	l.clock += minute
	late := l.lfact(b2, "favorite.set", l.episodeRef(l.p, l.g, "four"), map[string]any{"on": "yes"})
	pushed := l.push(b2, late)
	if outcome(pushed[0]) != "rejected/invalid_payload" {
		t.Fatalf("the late fact: %s", outcome(pushed[0]))
	}
	if res := one(protocol.RecoveryEntry{Superseded: version(late["op_id"].(string), pushed[0].Receipt, 1, "applied")}); res.Status != "before_floor" ||
		res.Reason != "floor" {
		t.Errorf("a version at or before F of a fact after it: %+v, want before_floor", res)
	}
}

// TestDerivationStartsOnFinal: a protocol-2 upload without final joins and
// leaves the account's derivation pending (its answer comes at once), and
// the recovering device's catch-up pull is answered server_busy with the
// derivation's state, pending and then running, while another device's is
// served; the derivation starts at once on an upload with final, or, when
// none comes, by itself after the fallback.
func TestDerivationStartsOnFinal(t *testing.T) {
	for _, final := range []bool{true, false} {
		name := "final"
		if !final {
			name = "the fallback"
		}
		t.Run(name, func(t *testing.T) {
			l := newListenEnv(t)
			l.svc.StagingThreshold = 1
			a, b := l.device("A"), l.device("B")
			two := l.episodeRef(l.p, l.g, "two")
			backup := l.backup(t)
			atBackup := l.headSeq(t)
			l.clock += minute
			l.pushOK(t, a, l.lfact(a, "episode.mark_played", two, map[string]any{"reset_position": true}), "applied")
			l.clock += minute
			l.pushOK(t, a, l.lfact(a, "favorite.set", two, map[string]any{"on": true}), "applied")
			lost := l.logCommits(t, atBackup)
			l.restore(t, backup)
			// Written and started again, the restored state is no longer a
			// place to derive from: the derivation is staged.
			c := l.device("C")
			l.pushOK(t, c, l.lfact(c, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
			l.svc.Store.Close()
			l.reopen(t)
			l.svc.StagingThreshold = 1
			fallback := time.Hour
			if !final {
				fallback = 300 * time.Millisecond
			}
			l.svc.SetDerivationFallbackForTest(fallback)
			a2, b2 := l.successor(t, a), l.successor(t, b)
			r, _ := l.startRecovery(t, a2, nil)
			began := time.Now()
			if st := statuses(r.uploadV2(t, entries(lost[:1]), false)); st["joined"] == 0 {
				t.Fatalf("the first upload: %v", st)
			}
			if took := time.Since(began); took > 2*time.Second {
				t.Errorf("an upload without final waited %v", took)
			}
			pull := func(d *device) error {
				_, err := l.svc.Pull(context.Background(), protocol.PullRequest{AccountID: l.account, Cursor: l.head(), InstallID: d.inst.InstallID,
					Protocol: protocol.Version2})
				return err
			}
			busy := func(state string) {
				t.Helper()
				var pe *protocol.Error
				if err := pull(a2); !errors.As(err, &pe) || pe.Code != "server_busy" || pe.Extra["derivation"].(map[string]any)["state"] != state {
					t.Fatalf("the recovering device's catch-up: %v, want server_busy %s", err, state)
				}
			}
			busy("pending")
			if err := pull(b2); err != nil {
				t.Fatalf("another device's pull: %v", err)
			}
			if final {
				// The second upload carries final: the derivation starts at once;
				// held before its publication, it is running.
				hold, release := make(chan struct{}, 1), make(chan struct{})
				protocol.SetDerivationHooksForTest(&protocol.DerivationHooks{BeforePublish: func(int) error {
					select {
					case hold <- struct{}{}:
					default:
					}
					<-release
					return nil
				}})
				defer protocol.SetDerivationHooksForTest(nil)
				r.uploadV2(t, entries(lost[1:]), true)
				select {
				case <-hold:
				case <-time.After(10 * time.Second):
					pending, _ := l.svc.DerivationPending(context.Background(), l.account)
					t.Fatalf("no derivation started on final (pending %v, the account claimed %v)", pending, l.svc.Rebuilding(l.account))
				}
				busy("running")
				close(release)
			}
			waitDerived(t, l.env)
			if err := pull(a2); err != nil {
				t.Fatalf("the catch-up after the derivation: %v", err)
			}
		})
	}
}

// TestRecoveryForkDelta: after the restore of yesterday's daily a phone 5
// commits ahead lists its chain; the fork is the backup's head; once its
// lost changes are derived, a delta state snapshot from the fork with the
// keys its own commits carried, applied over its records, equals the full
// state snapshot, and costs the changed records, not the library. A phone
// whose chain lists nothing of the restored chain gets {prefix: false}.
func TestRecoveryForkDelta(t *testing.T) {
	l := newListenEnv(t)
	l.svc.StagingThreshold = 1
	a, c := l.device("A"), l.device("C")
	for i := range 20 {
		l.pushOK(t, c, l.lfact(c, "favorite.set", l.episodeRef(l.p, l.g, "library-"+itoa(i)), map[string]any{"on": true}), "applied")
	}
	backup := l.backup(t)
	atBackup := l.head()
	chain := []protocol.ChainCommit{{Seq: atBackup.Seq, Digest: atBackup.Digest}}
	for i := range 5 {
		l.clock += minute
		l.pushOK(t, a, l.lfact(a, "favorite.set", l.episodeRef(l.p, l.g, "ahead-"+itoa(i)), map[string]any{"on": true}), "applied")
		h := l.head()
		chain = append([]protocol.ChainCommit{{Seq: h.Seq, Digest: h.Digest}}, chain...)
	}
	cursor := l.head()
	phone := l.records() // the phone's records at its cursor
	lost := l.logCommits(t, atBackup.Seq)
	var keys []storage.RecordKey
	if err := l.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		commits, err := r.Account(l.account).Commits(atBackup.Seq, cursor.Seq, 10)
		for _, cm := range commits {
			var body struct {
				Records []struct {
					Entity     string `json:"entity"`
					ID         string `json:"id"`
					FieldGroup string `json:"field_group"`
				} `json:"records"`
			}
			if err := json.Unmarshal(cm.Canonical, &body); err != nil {
				return err
			}
			for _, x := range body.Records {
				keys = append(keys, storage.RecordKey{Entity: x.Entity, EntityID: x.ID, FieldGroup: x.FieldGroup})
			}
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	l.restore(t, backup)
	l.pushOK(t, c, l.lfact(c, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	l.svc.Store.Close()
	l.reopen(t)
	l.svc.StagingThreshold = 1
	a2, b2 := l.successor(t, a), l.successor(t, l.device("B"))
	open := func(d *device, chain []protocol.ChainCommit) *protocol.SnapshotResponse {
		resp, err := l.svc.Snapshot(context.Background(), protocol.SnapshotRequest{AccountID: l.account, Mode: "recovery", RecoveryID: newID(),
			InstallID: d.inst.InstallID, Cursor: &cursor, Limit: 1, Protocol: protocol.Version2, Chain: chain})
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	resp := open(a2, chain)
	if !resp.Prefix || resp.Fork == nil || resp.Fork["seq"] != atBackup.Seq {
		t.Fatalf("the fork: %+v", resp)
	}
	if other := open(b2, chain[:5]); !other.NoPrefix || other.Prefix {
		t.Fatalf("a phone on the lost branch only: %+v", other)
	}
	// The phone's last lost change can't rejoin (it is not uploaded): its
	// keys bring that record back to the server's.
	r, _ := l.startRecovery(t, a2, nil)
	r.uploadV2(t, entries(lost[:len(lost)-1]), true)
	waitDerived(t, l.env)

	state := func(since *protocol.Since, keys []storage.RecordKey, delta bool) (map[string]string, int) {
		t.Helper()
		req := protocol.SnapshotRequest{AccountID: l.account, Mode: "state", InstallID: a2.inst.InstallID, Protocol: protocol.Version2, Since: since, Keys: keys}
		out, size := map[string]string{}, 0
		for {
			page, err := l.svc.Snapshot(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			if page.Building != nil {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			// Every page says the form the server chose (PROTOCOL §17.11).
			if page.Delta == nil || *page.Delta != delta {
				t.Fatalf("a state snapshot page's delta %v, want %v", page.Delta, delta)
			}
			for _, it := range page.Items {
				raw, _ := json.Marshal(it)
				size += len(raw)
				var item struct {
					Record *struct {
						Entity     string          `json:"entity"`
						ID         string          `json:"id"`
						FieldGroup string          `json:"field_group"`
						Value      json.RawMessage `json:"value"`
					} `json:"record"`
					Removed *struct {
						Entity     string `json:"entity"`
						ID         string `json:"id"`
						FieldGroup string `json:"field_group"`
					} `json:"record_removed"`
				}
				json.Unmarshal(raw, &item)
				switch {
				case item.Record != nil:
					v, _ := contract.DecodeJSON(item.Record.Value)
					c, _ := contract.Canonical(v)
					out[item.Record.Entity+"/"+item.Record.ID+"/"+item.Record.FieldGroup] = string(c)
				case item.Removed != nil:
					out[item.Removed.Entity+"/"+item.Removed.ID+"/"+item.Removed.FieldGroup] = "<removed>"
				}
			}
			if !page.HasMore {
				return out, size
			}
			req.Page = page.Next
		}
	}
	full, fullBytes := state(nil, nil, false)
	delta, deltaBytes := state(&protocol.Since{Epoch: atBackup.Epoch, Seq: atBackup.Seq, Digest: atBackup.Digest}, keys, true)
	// A since the server can't verify (off its chain) is answered in full,
	// and says so.
	if off, _ := state(&protocol.Since{Epoch: atBackup.Epoch, Seq: atBackup.Seq, Digest: make([]byte, 32)}, keys, false); len(off) != len(full) {
		t.Errorf("a since off the chain: %d records, want the full snapshot's %d", len(off), len(full))
	}
	applied := map[string]string{}
	for k, v := range phone {
		applied[k] = v
	}
	for k, v := range delta {
		if v == "<removed>" {
			delete(applied, k)
		} else {
			applied[k] = v
		}
	}
	sameRecords(t, full, applied)
	if len(delta) >= len(full) {
		t.Errorf("the delta carries %d records, the full snapshot %d", len(delta), len(full))
	}
	t.Logf("the fork's catch-up: %d records, %d bytes; the full state snapshot: %d records, %d bytes", len(delta), deltaBytes, len(full), fullBytes)
}

// TestRecoveryDrillReattach: a phone that re-attaches by a full state
// snapshot is a complete recovery source (PROTOCOL §17.11). Daily backups
// fail after the oldest retained one (B, at F); a phone re-attaches by a
// state snapshot; the phone that made the changes is lost; B is restored.
// The re-attached phone's chain lists nothing below its snapshot, so it is
// answered {prefix: false}; it uploads the evidence after F its snapshot
// carried (entries, decisions and seals), and the account equals the lost
// server's, with the report proving the lost head.
func TestRecoveryDrillReattach(t *testing.T) {
	ctx := context.Background()
	l := newListenEnv(t)
	l.svc.StagingThreshold = 1
	a := l.device("A")
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	l.advanceBase(t, l.headRevision())
	backup := l.backup(t)
	for i := range 20 { // 20 days of A's changes; the dailies fail
		l.clock += 24 * 60 * minute
		l.pushOK(t, a, l.lfact(a, "favorite.set", l.episodeRef(l.p, l.g, "day-"+itoa(i)), map[string]any{"on": i%2 == 0}), "applied")
	}
	twin, head := l.records(), l.head()
	r := l.device("R")
	var holdings []protocol.RecoveryEntry
	req := protocol.SnapshotRequest{AccountID: l.account, Mode: "state", InstallID: r.inst.InstallID, Protocol: protocol.Version2}
	for {
		page, err := l.svc.Snapshot(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if page.Building != nil {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		for _, it := range page.Items {
			raw, _ := json.Marshal(it)
			v, _ := contract.DecodeJSON(raw)
			m := v.(map[string]any)
			switch {
			case m["accepted"] != nil:
				acc := m["accepted"].(map[string]any)
				fact, err := protocol.ParseFact(acc["fact"].(map[string]any))
				if err != nil {
					t.Fatal(err)
				}
				holdings = append(holdings, protocol.RecoveryEntry{Fact: fact, Receipt: acc["receipt"].(map[string]any)})
			case m["decision"] != nil:
				holdings = append(holdings, protocol.RecoveryEntry{Decision: m["decision"].(map[string]any)})
			case m["seal"] != nil:
				holdings = append(holdings, protocol.RecoveryEntry{Seal: m["seal"].(map[string]any)})
			}
		}
		if !page.HasMore {
			break
		}
		req.Page = page.Next
	}
	l.restore(t, backup)
	l.svc.StagingThreshold = 1
	r2 := l.successor(t, r)
	resp, err := l.svc.Snapshot(ctx, protocol.SnapshotRequest{AccountID: l.account, Mode: "recovery", RecoveryID: newID(), InstallID: r2.inst.InstallID,
		Cursor: &head, Limit: 1, Protocol: protocol.Version2, Chain: []protocol.ChainCommit{{Seq: head.Seq, Digest: head.Digest}}})
	if err != nil || !resp.NoPrefix {
		t.Fatalf("the re-attached phone's first answer: %+v (%v)", resp, err)
	}
	rec, _ := l.startRecovery(t, r2, nil)
	if st := statuses(rec.uploadV2(t, holdings, true)); st["invalid"] != 0 || st["invalid_receipt"] != 0 || st["conflict"] != 0 || st["before_floor"] != 0 {
		t.Fatalf("the snapshot's evidence uploaded: %v", st)
	}
	waitDerived(t, l.env)
	sameRecords(t, twin, l.records())
	sum, err := l.svc.RecoveryFinish(ctx, l.account, r2.inst.InstallID, rec.id, true, rec.authorize, protocol.Version2)
	if err != nil {
		t.Fatal(err)
	}
	p, _ := sum.Report["proved"].(map[string]any)
	if seq, _ := integer(p["seq"]); seq != head.Seq {
		t.Errorf("the report %v does not prove the lost head %d", sum.Report, head.Seq)
	}
}

// A cut that applied nowhere (a removal of an episode of an unknown
// podcast: not_applied) has no answer (PROTOCOL §17.12): protocol-2 pulls
// and a state snapshot past its commit are served, carrying no coverage for
// it, while an applied removal's answer is still served.
func TestCutThatAppliedNowhereIsServedNothing(t *testing.T) {
	ctx := context.Background()
	l := newListenEnv(t)
	a := l.device("A")
	from := l.head()
	p := contract.PodcastID(l.namespace, newID())
	g := contract.GenerationID(l.namespace, p, newID())
	nowhere := l.lfact(a, "history.remove", l.episodeRef(p, g, "gone"), map[string]any{})
	l.pushOK(t, a, nowhere, "not_applied/unknown_podcast")
	l.pushOK(t, a, l.lfact(a, "session.start", l.ref, start(newID(), 0, true)), "applied")
	applied := l.lfact(a, "history.remove", l.ref, map[string]any{})
	l.pushOK(t, a, applied, "applied")
	answered := func(items []any) []string {
		var cuts []string
		for _, it := range items {
			raw, _ := json.Marshal(it)
			var m struct {
				Cut *struct {
					Cut string `json:"cut"`
				} `json:"cut_coverage"`
			}
			json.Unmarshal(raw, &m)
			if m.Cut != nil {
				cuts = append(cuts, m.Cut.Cut)
			}
		}
		return cuts
	}
	page, err := l.svc.Pull(ctx, protocol.PullRequest{AccountID: l.account, Cursor: from, InstallID: a.inst.InstallID, Protocol: protocol.Version2})
	if err != nil {
		t.Fatalf("a protocol-2 pull past a removal that applied nowhere: %v", err)
	}
	if got := answered(page.Items); len(got) != 1 || got[0] != applied["op_id"] {
		t.Errorf("the pull's cut answers %v, want only the applied removal's", got)
	}
	req := protocol.SnapshotRequest{AccountID: l.account, Mode: "state", InstallID: a.inst.InstallID, Protocol: protocol.Version2}
	var items []any
	for {
		page, err := l.svc.Snapshot(ctx, req)
		if err != nil {
			t.Fatalf("a state snapshot: %v", err)
		}
		if page.Building != nil {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		items = append(items, page.Items...)
		if !page.HasMore {
			break
		}
		req.Page = page.Next
	}
	if got := answered(items); len(got) != 1 || got[0] != applied["op_id"] {
		t.Errorf("the snapshot's cut answers %v, want only the applied removal's", got)
	}
}

// stagedRecovery is an account restored from a backup that lacks phone A's
// two commits, written and restarted since (so its derivation is staged),
// with A's successor recovering: what A holds after the backup, and A's
// recovery opened.
type stagedRecovery struct {
	*listenEnv
	held held
	a2   *device
	r    *recovery
}

func newStagedRecovery(t *testing.T) *stagedRecovery {
	l := newListenEnv(t)
	a, c := l.device("A"), l.device("C")
	backup := l.backup(t)
	atBackup := l.headSeq(t)
	two := l.episodeRef(l.p, l.g, "two")
	l.clock += minute
	l.pushOK(t, a, l.lfact(a, "episode.mark_played", two, map[string]any{"reset_position": true}), "applied")
	l.clock += minute
	l.pushOK(t, a, l.lfact(a, "favorite.set", two, map[string]any{"on": true}), "applied")
	h := l.holdings(t, atBackup)
	l.restore(t, backup)
	l.pushOK(t, c, l.lfact(c, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	l.svc.Store.Close()
	l.reopen(t)
	l.svc.StagingThreshold = 1
	l.svc.SetDerivationFallbackForTest(time.Hour)
	s := &stagedRecovery{listenEnv: l, held: h, a2: l.successor(t, a)}
	s.r, _ = l.startRecovery(t, s.a2, nil)
	return s
}

// finish's report (PROTOCOL §17.14) counts what recovery has joined, also
// while it is held for the pending derivation: finished with no upload
// carrying final (the finish starts the derivation), or right after the
// upload with final (the web's order), it proves the lost head and reports
// nothing missing.
func TestFinishReportCountsHeldEntries(t *testing.T) {
	for _, final := range []bool{false, true} {
		name := "no final"
		if final {
			name = "right after final"
		}
		t.Run(name, func(t *testing.T) {
			s := newStagedRecovery(t)
			uploads := append(entries(s.held.commits), s.held.seals...)
			if st := statuses(s.r.uploadV2(t, uploads, final)); st["joined"] == 0 {
				t.Fatalf("the upload: %v", st)
			}
			var sum protocol.RecoverySummary
			for {
				var err error
				sum, err = s.svc.RecoveryFinish(context.Background(), s.account, s.a2.inst.InstallID, s.r.id, true, s.r.authorize, protocol.Version2)
				var pe *protocol.Error
				if errors.As(err, &pe) && pe.Code == "server_busy" {
					time.Sleep(10 * time.Millisecond) // the derivation holds the account: a phone repeats
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				break
			}
			rep := sum.Report
			p, _ := rep["proved"].(map[string]any)
			if seq, _ := integer(p["seq"]); seq != s.held.cursor.Seq || rep["missing_after"] != nil {
				t.Errorf("the report %v: want the lost head %d proved and nothing missing", rep, s.held.cursor.Seq)
			}
			if n, _ := integer(rep["lost_other_devices"]); n != 0 {
				t.Errorf("the report counts %d changes lost", n)
			}
			waitDerived(t, s.env)
		})
	}
}

// A protocol-1 upload batched with a protocol-2 one (one joint derivation,
// as the job runner batches uploads arriving together) is answered as
// protocol 1 defines: derived, with the derived head.
func TestMixedVersionUploadsDeriveForProtocol1(t *testing.T) {
	ctx := context.Background()
	s := newStagedRecovery(t)
	c2 := s.successor(t, s.device("C"))
	rc, _ := s.startRecovery(t, c2, nil)
	list := entries(s.held.commits)
	reqs := []protocol.RecoveryUploadRequest{
		{AccountID: s.account, InstallID: s.a2.inst.InstallID, RecoveryID: s.r.id, Entries: list[:1], Steps: protocol.AllRecoveryEndSteps,
			Protocol: protocol.Version1},
		{AccountID: s.account, InstallID: c2.inst.InstallID, RecoveryID: rc.id, Entries: list[1:], Steps: protocol.AllRecoveryEndSteps,
			Protocol: protocol.Version2},
	}
	resps, errs := s.svc.RecoveryUploadsTogetherForTest(ctx, reqs, []protocol.Authorize{s.r.authorize, rc.authorize})
	for i, err := range errs {
		if err != nil {
			t.Fatalf("upload %d: %v", i, err)
		}
	}
	if pending, err := s.svc.DerivationPending(ctx, s.account); err != nil || pending {
		t.Fatalf("a batch with a protocol-1 upload answered before its derivation published (pending %v, %v)", pending, err)
	}
	head := s.head()
	if c, err := contract.DecodeCursor(resps[0].Head); err != nil || c.Seq != head.Seq {
		t.Errorf("the protocol-1 caller's head %v (%v), want the derived head %d", c, err, head.Seq)
	}
}
