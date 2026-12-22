package protocol

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// v2 is a protocol-2 device of the harness's account: it pushes test.set
// facts in order.
type v2 struct {
	h       *harness
	install string
	seq     int64
	prev    string
}

func newV2(h *harness) *v2 {
	return &v2{h: h, install: h.addInstall()}
}

func (d *v2) send(typ string, payload map[string]any) {
	d.h.t.Helper()
	d.seq++
	op := randomID()
	obj := fs{op: op, author: d.h.author, seq: d.seq, prev: d.prev, typ: typ, payload: payload, ct: d.h.clock.millis() - 1000}.object()
	d.prev = op
	resp, err := d.h.svc.Push(d.h.ctx, PushRequest{AccountID: d.h.account, Cursor: d.h.head(), InstallID: d.install, AckedInstallSeq: d.seq - 1,
		Operations: []PushOp{fop(d.seq, obj)}, Protocol: Version2}, authorizer(d.h.account, d.install))
	if err != nil || resp.Results[0].Status != "accepted" {
		d.h.t.Fatalf("push %s: %v %+v", typ, err, resp)
	}
}

func (d *v2) set(key, text string) { d.send("test.set", map[string]any{"key": key, "text": text}) }

// compact makes the harness's account compacted (its first compaction's
// run recorded) with its log floor at floor and F at seq f, the commits
// below the floor kept in the commit index from keep.
func (h *harness) compact(floor, keep, f int64) {
	h.t.Helper()
	if _, err := h.db().ExecContext(h.ctx, `INSERT INTO compaction_state (account_id, first_at) VALUES (?, ?) ON CONFLICT DO NOTHING`,
		h.account, h.clock.millis()); err != nil {
		h.t.Fatal(err)
	}
	if floor > 0 {
		if err := h.store.Write(h.ctx, func(tx *storage.WriteTx) error {
			acct := tx.Account(h.account)
			if err := acct.SetLogFloor(floor); err != nil {
				return err
			}
			_, _, _, err := acct.DeleteLogBelowBudget(floor, keep, f, 1<<20, 1<<40)
			return err
		}); err != nil {
			h.t.Fatal(err)
		}
	}
	if _, err := h.db().ExecContext(h.ctx, `UPDATE compaction_state SET f_epoch = 1, f_seq = ? WHERE account_id = ?`, f, h.account); err != nil {
		h.t.Fatal(err)
	}
}

func (d *v2) pull(from contract.Cursor, stamp map[string]any, reconnect bool) (*PullResponse, error) {
	return d.h.svc.Pull(d.h.ctx, PullRequest{AccountID: d.h.account, Cursor: from, InstallID: d.install, AckedInstallSeq: d.seq,
		Protocol: Version2, SyncStamp: stamp, Reconnect: reconnect})
}

func (h *harness) installation(id string) storage.Installation {
	h.t.Helper()
	var inst storage.Installation
	if err := h.store.Read(h.ctx, func(r *storage.ReadTx) error {
		var err error
		inst, err = r.Account(h.account).Installation(id)
		return err
	}); err != nil {
		h.t.Fatal(err)
	}
	return inst
}

// TestAppliedStampAcknowledgementLostResponse: last synchronized moves to a
// stamp's time only when the installation presents a cursor at or after
// that stamp's head, on its library and epoch; a stamp whose response was
// lost never counts (PROTOCOL §17.8).
func TestAppliedStampAcknowledgementLostResponse(t *testing.T) {
	h := newHarness(t)
	d := newV2(h)
	d.set("a", "1")
	first, err := d.pull(h.genesis(), nil, false)
	if err != nil || first.SyncStamp == nil {
		t.Fatalf("the pull to the head issued no stamp: %v", err)
	}
	if inst := h.installation(d.install); inst.LastSyncedAt != nil {
		t.Fatal("last synchronized moved before the stamp's cursor was presented")
	}
	// The next exchange presents the pulled head: the stamp counts.
	stampTime, _ := integer(first.SyncStamp["time"])
	h.clock.Advance(time.Minute)
	d.set("b", "1")
	if inst := h.installation(d.install); inst.LastSyncedAt == nil || *inst.LastSyncedAt != stampTime {
		t.Fatalf("last synchronized %v after a push from the stamp's head, want %d", inst.LastSyncedAt, stampTime)
	}
	// A pull whose answer is lost: its stamp is recorded, but the device
	// never presents its head.
	behind := h.head()
	h.clock.Advance(time.Minute)
	d.set("c", "1")
	if _, err := d.pull(behind, nil, false); err != nil {
		t.Fatal(err)
	}
	if _, err := d.pull(behind, nil, false); err != nil {
		t.Fatal(err)
	}
	if inst := h.installation(d.install); *inst.LastSyncedAt != stampTime {
		t.Fatalf("a lost response's stamp counted: last synchronized %d, want %d", *inst.LastSyncedAt, stampTime)
	}
	// Another epoch (a restore) never acknowledges the old one's stamp.
	h.bumpEpoch(h.account)
	h.noRebuild = "the epoch was moved by hand"
	if _, err := d.pull(h.head(), nil, false); err != nil {
		t.Fatal(err)
	}
	if inst := h.installation(d.install); *inst.LastSyncedAt != stampTime {
		t.Fatalf("a cursor of another epoch acknowledged a stamp: %d, want %d", *inst.LastSyncedAt, stampTime)
	}
}

// TestHistoryChecksOnACompactedAccount: a checked request whose stamp is
// older than 30 days answers 410 history_expired with the reconnection's
// body; a stamp that fails verification counts as absent; a reconnect pull
// is not checked for absence and pulls nothing but the stamp and floor at
// the head; a cursor below the log floor answers floor even to a reconnect
// pull (PROTOCOL §17.8, §17.9, §17.10).
func TestHistoryChecksOnACompactedAccount(t *testing.T) {
	h := newHarness(t)
	h.noRebuild = "the log is cut by hand"
	d := newV2(h)
	for _, k := range []string{"a", "b", "c", "d"} {
		d.set(k, "1")
	}
	at := h.head()
	pulled, err := d.pull(h.genesis(), nil, false)
	if err != nil {
		t.Fatal(err)
	}
	stamp := pulled.SyncStamp
	h.compact(0, 0, 0)
	h.clock.Advance(40 * 24 * time.Hour)
	// The server ran the whole time: the device was away.
	stampTime, _ := integer(stamp["time"])
	if _, err := h.db().ExecContext(h.ctx, `INSERT INTO server_alive (start, end) VALUES (?, ?)`, stampTime, h.clock.millis()); err != nil {
		t.Fatal(err)
	}

	_, err = d.pull(at, stamp, false)
	var pe *Error
	if !errors.As(err, &pe) || pe.Status != 410 || pe.Extra["reason"] != "away" {
		t.Fatalf("a 40-day-old stamp: %v, want 410 away", err)
	}
	for k, want := range map[string]int64{"days": 40, "away_days": 40, "unavailable_days": 0, "floor_seq": 0, "window_days": 30, "install_watermark": 4} {
		if got, _ := integer(pe.Extra[k]); got != want {
			t.Errorf("the 410's %s is %v, want %d", k, pe.Extra[k], want)
		}
	}
	forged := map[string]any{}
	for k, v := range stamp {
		forged[k] = v
	}
	mac := []byte(stamp["mac"].(string))
	if mac[0] == '0' {
		mac[0] = '1'
	} else {
		mac[0] = '0'
	}
	forged["mac"] = string(mac)
	if _, err := d.pull(at, forged, false); err != nil {
		t.Errorf("a stamp that fails verification was not counted as absent: %v", err)
	}
	re, err := d.pull(at, stamp, true)
	if err != nil {
		t.Fatalf("a reconnect pull was checked for absence: %v", err)
	}
	if len(re.Items) != 0 || re.SyncStamp == nil || re.Floor == nil {
		t.Errorf("a reconnect pull at the head: %d items, stamp %v, floor %v; want only the stamp and floor", len(re.Items), re.SyncStamp, re.Floor)
	}
	// A push is a checked request too; with stale consent it is not.
	_, err = d.h.svc.Push(h.ctx, PushRequest{AccountID: h.account, Cursor: at, InstallID: d.install, AckedInstallSeq: d.seq, Protocol: Version2,
		SyncStamp: stamp}, authorizer(h.account, d.install))
	if !errors.As(err, &pe) || pe.Status != 410 {
		t.Errorf("a push with a 40-day-old stamp: %v, want 410", err)
	}

	// The log floor passes the cursor: floor, also to a reconnect pull.
	d.set("e", "1")
	d.set("f", "1")
	h.compact(h.head().Seq, 1, 1)
	for _, reconnect := range []bool{false, true} {
		_, err := d.pull(at, nil, reconnect)
		if !errors.As(err, &pe) || pe.Status != 410 || pe.Extra["reason"] != "floor" || pe.Extra["days"] != nil {
			t.Errorf("a cursor below the log floor (reconnect %v): %v, want 410 floor without day counts", reconnect, err)
		}
	}
}

// TestStaleCursorDigestCheckedAgainstCommitIndex: below the log floor a
// cursor whose digest the commit index keeps is compared with it, so a
// rolled-back copy that kept the epoch is a lineage mismatch, not a
// reconnection (PROTOCOL §17.5).
func TestStaleCursorDigestCheckedAgainstCommitIndex(t *testing.T) {
	h := newHarness(t)
	h.noRebuild = "the log is cut by hand"
	d := newV2(h)
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		d.set(k, "1")
	}
	at := h.head()
	at.Seq = 2
	at.Digest = h.commitDigest(2)
	d.set("f", "1")
	h.compact(h.head().Seq, 1, 1)
	other := at
	other.Digest = make([]byte, 32)
	other.Digest[0] = 1
	var pe *Error
	if _, err := d.pull(other, nil, true); !errors.As(err, &pe) || pe.Code != "lineage_mismatch" {
		t.Errorf("a cursor off the chain below the log floor: %v, want lineage_mismatch", err)
	}
	if _, err := d.pull(at, nil, true); !errors.As(err, &pe) || pe.Extra["reason"] != "floor" {
		t.Errorf("the cursor on the chain: %v, want 410 floor", err)
	}
	// Pushing with stale consent compares it too.
	_, err := h.svc.Push(h.ctx, PushRequest{AccountID: h.account, Cursor: other, InstallID: d.install, AckedInstallSeq: d.seq, Protocol: Version2,
		Stale: &StaleConsent{Decision: "merge", Through: d.seq}}, authorizer(h.account, d.install))
	if !errors.As(err, &pe) || pe.Code != "lineage_mismatch" {
		t.Errorf("a stale push from a cursor off the chain: %v, want lineage_mismatch", err)
	}
}

func (h *harness) commitDigest(seq int64) []byte {
	h.t.Helper()
	var d []byte
	if err := h.store.Read(h.ctx, func(r *storage.ReadTx) error {
		var err error
		d, err = r.Account(h.account).CommitDigest(seq)
		return err
	}); err != nil {
		h.t.Fatal(err)
	}
	return d
}

// TestLineageUnknownNamesLibrary: a protocol-2 lineage_unknown names the
// account's current library; a protocol-1 one is as it was (PROTOCOL
// §17.16).
func TestLineageUnknownNamesLibrary(t *testing.T) {
	h := newHarness(t)
	d := newV2(h)
	other := h.head()
	other.LogID = randomID()
	var pe *Error
	if _, err := d.pull(other, nil, false); !errors.As(err, &pe) || pe.Code != "lineage_unknown" {
		t.Fatalf("%v, want lineage_unknown", err)
	}
	lib, _ := pe.Extra["library"].(map[string]any)
	if lib == nil || lib["log_id"] != h.head().LogID {
		t.Errorf("the lineage_unknown names %v, want the account's library %s", pe.Extra, h.head().LogID)
	}
	_, err := h.svc.Pull(h.ctx, PullRequest{AccountID: h.account, Cursor: other, InstallID: d.install})
	var p1 *Error
	if !errors.As(err, &p1) || p1.Code != "lineage_unknown" || p1.Extra != nil {
		t.Errorf("a protocol-1 lineage_unknown: %v %v", err, p1)
	}
}

// TestProtocol1PullUnchanged: a protocol-1 pull to the head carries no
// stamp and no floor, and records none (PROTOCOL §17.1).
func TestProtocol1PullUnchanged(t *testing.T) {
	h := newHarness(t)
	d := newV2(h)
	d.set("a", "1")
	resp, err := h.svc.Pull(h.ctx, PullRequest{AccountID: h.account, Cursor: h.genesis(), InstallID: d.install, AckedInstallSeq: d.seq})
	if err != nil {
		t.Fatal(err)
	}
	body, _ := resp.Body()
	var m map[string]any
	_ = json.Unmarshal(body, &m)
	if _, ok := m["sync_stamp"]; ok {
		t.Error("a protocol-1 pull got a sync stamp")
	}
	if inst := h.installation(d.install); inst.StampTime != 0 {
		t.Error("a protocol-1 pull recorded a stamp")
	}
}

// TestSealsServedWithCommits: a protocol-2 pull page carries each commit's
// seal after it, and a state snapshot carries the seal of every commit
// after F after that commit's entries, the commits below the log floor
// included; a protocol-1 pull carries none (PROTOCOL §17.10, §17.11, §17.12).
func TestSealsServedWithCommits(t *testing.T) {
	h := newHarness(t)
	h.noRebuild = "the log is cut by hand"
	d := newV2(h)
	for _, k := range []string{"a", "b", "c", "d"} {
		d.set(k, "1")
	}
	kinds := func(items []any) (out []string) {
		for _, it := range items {
			var m map[string]json.RawMessage
			raw, _ := json.Marshal(it)
			json.Unmarshal(raw, &m)
			for k, v := range m {
				if k == "seal" {
					var s struct{ Seq int64 }
					json.Unmarshal(v, &s)
					k = "seal" + strconv.FormatInt(s.Seq, 10)
				}
				out = append(out, k)
			}
		}
		return out
	}
	page, err := d.pull(h.genesis(), nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(kinds(page.Items), " "); got != "commit seal1 commit seal2 commit seal3 commit seal4" {
		t.Errorf("a protocol-2 pull: %s", got)
	}
	var sealed map[string]any
	raw, _ := json.Marshal(page.Items[1])
	json.Unmarshal(raw, &sealed)
	seal := sealed["seal"].(map[string]any)
	if seal["digest"] != hex.EncodeToString(h.commitDigest(1)) || seal["members"] == nil || seal["mac"] == "" {
		t.Errorf("the seal of commit 1: %v", seal)
	}
	old, err := h.svc.Pull(h.ctx, PullRequest{AccountID: h.account, Cursor: h.genesis(), InstallID: d.install, AckedInstallSeq: d.seq})
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(kinds(old.Items), " "); got != "commit commit commit commit" {
		t.Errorf("a protocol-1 pull: %s", got)
	}

	// A compacted account: F at 1, the log floor at 4. The state snapshot's
	// evidence is each commit after F's entries and then its seal, also for
	// commits 2 and 3 below the floor.
	h.compact(4, 1, 1)
	req := SnapshotRequest{AccountID: h.account, Mode: "state", InstallID: d.install, AckedInstallSeq: d.seq, Protocol: Version2}
	s, err := h.snapshotAll(req)
	if err != nil {
		t.Fatal(err)
	}
	var evidence []any
	for _, item := range s.items {
		var m map[string]any
		json.Unmarshal(item, &m)
		if _, ok := m["accepted"]; ok {
			evidence = append(evidence, m)
		}
		if _, ok := m["seal"]; ok {
			evidence = append(evidence, m)
		}
	}
	if got := strings.Join(kinds(evidence), " "); got != "accepted seal2 accepted seal3 accepted seal4" {
		t.Errorf("the state snapshot's evidence after F: %s", got)
	}
}

// stateItems fetches a whole protocol-2 state snapshot.
func (d *v2) stateItems(since *Since) []map[string]any {
	h := d.h
	h.t.Helper()
	req := SnapshotRequest{AccountID: h.account, Mode: "state", InstallID: d.install, AckedInstallSeq: d.seq, Protocol: Version2, Since: since}
	s, err := h.snapshotAll(req)
	if err != nil {
		h.t.Fatal(err)
	}
	var out []map[string]any
	for _, raw := range s.items {
		var m map[string]any
		json.Unmarshal(raw, &m)
		out = append(out, m)
	}
	return out
}

func count(items []map[string]any, kind string) int {
	n := 0
	for _, it := range items {
		if _, ok := it[kind]; ok {
			n++
		}
	}
	return n
}

// TestDeltaAfterRestoreStartsWhereTheCursorIs: since names a commit by its
// own epoch, verified the same way at every position (the log, the commit
// before its floor, the commit index, genesis), so after a restore moved
// the account's epoch a since carrying the new epoch for an older commit,
// or genesis, is served in full, with every entry published after F; the
// commit's own epoch gets a delta from it (PROTOCOL §17.11).
func TestDeltaAfterRestoreStartsWhereTheCursorIs(t *testing.T) {
	h := newHarness(t)
	h.noRebuild = "the log is cut by hand"
	d := newV2(h)
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		d.set(k, "1")
	}
	h.compact(4, 1, 2) // the log floor at 4, F at 2
	floorDigest := h.commitDigest(3)
	h.bumpEpoch(h.account)
	for _, c := range []struct {
		name     string
		since    Since
		accepted int
	}{
		{"the commit before the floor, named with the restore's epoch", Since{Epoch: 2, Seq: 3, Digest: floorDigest}, 3},
		{"genesis", Since{Epoch: 2, Seq: 0, Digest: make([]byte, 32)}, 3},
		{"the commit before the floor, by its own epoch", Since{Epoch: 1, Seq: 3, Digest: floorDigest}, 2},
	} {
		items := d.stateItems(&c.since)
		if got := count(items, "accepted"); got != c.accepted {
			t.Errorf("%s: %d entries after it, want %d (%d seals)", c.name, got, c.accepted, count(items, "seal"))
		}
	}
}

// TestFailedSnapshotJobIsAnswered: a protocol-2 snapshot whose job fails
// gives its error to the request that comes back for it; it is not
// started again behind another 202 (PROTOCOL §17.11, §17.20).
func TestFailedSnapshotJobIsAnswered(t *testing.T) {
	h := newHarness(t)
	d := newV2(h)
	d.set("a", "1")
	var low atomic.Bool
	var builds atomic.Int32
	v := h.svc.Views
	v.Headroom = func() int64 { return 1 }
	v.FreeBytes = func(string) (int64, error) {
		if low.Load() {
			return 0, nil
		}
		return 1 << 40, nil
	}
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	v.SetViewWaitForTest(0, func() { builds.Add(1); <-release; low.Store(true) }) // the disk fills after the 202
	t.Cleanup(func() { v.SetViewWaitForTest(0, nil) })
	req := SnapshotRequest{AccountID: h.account, Mode: "state", InstallID: d.install, AckedInstallSeq: d.seq, Protocol: Version2}
	if resp, err := h.svc.Snapshot(h.ctx, req); err != nil || resp.Building == nil {
		t.Fatalf("%v %v", resp, err)
	}
	unblock()
	v.Wait()
	low.Store(false)
	resp, err := h.svc.Snapshot(h.ctx, req)
	var pe *Error
	if !errors.As(err, &pe) || pe.Code != "server_busy" {
		t.Errorf("the repeat after the job failed: %v %v, want its error", resp, err)
	}
	v.Wait()
	if n := builds.Load(); n != 1 {
		t.Errorf("%d builds, want the one", n)
	}
}

// TestSnapshotJobJoinedAcrossCommits: a repeat joins the running job
// although commits moved the head, and gets the view it built (PROTOCOL
// §17.11).
func TestSnapshotJobJoinedAcrossCommits(t *testing.T) {
	h := newHarness(t)
	d := newV2(h)
	d.set("a", "1")
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	var builds atomic.Int32
	v := h.svc.Views
	v.SetViewWaitForTest(0, func() { builds.Add(1); <-release })
	t.Cleanup(func() { v.SetViewWaitForTest(0, nil) })
	req := SnapshotRequest{AccountID: h.account, Mode: "state", InstallID: d.install, AckedInstallSeq: d.seq, Protocol: Version2}
	for range 2 {
		if resp, err := h.svc.Snapshot(h.ctx, req); err != nil || resp.Building == nil {
			t.Fatalf("%v %v", resp, err)
		}
		d.set(randomID(), "1") // the head moves while it builds
		req.AckedInstallSeq = d.seq
	}
	once.Do(func() { close(release) })
	v.Wait()
	resp, err := h.svc.Snapshot(h.ctx, req)
	if err != nil || resp.Building != nil || resp.Manifest == nil && !resp.HasMore {
		t.Fatalf("the repeat after the job ended: %+v %v, want its view", resp, err)
	}
	if n := builds.Load(); n != 1 {
		t.Errorf("%d builds, want the one the repeats joined", n)
	}
}

// TestStampsFollowOneRule: a state snapshot's stamp is recorded when its
// last page is served, and the head it delivered acknowledges it; an
// upgrade snapshot names its cursor; a successor carries its predecessor's
// stamp (PROTOCOL §17.8).
func TestStampsFollowOneRule(t *testing.T) {
	h := newHarness(t)
	d := newV2(h)
	d.set("a", "1")
	d.stateItems(nil)
	inst := h.installation(d.install)
	if inst.StampTime == 0 {
		t.Fatal("the state snapshot's stamp was not recorded")
	}
	d.set("b", "1") // presents the snapshot's head
	if inst = h.installation(d.install); inst.LastSyncedAt == nil || *inst.LastSyncedAt != inst.StampTime {
		t.Fatalf("the snapshot's head did not acknowledge its stamp: %v", inst.LastSyncedAt)
	}

	h.clock.Advance(time.Minute)
	pulled, err := d.pull(h.genesis(), nil, false)
	if err != nil {
		t.Fatal(err)
	}
	stampTime, _ := integer(pulled.SyncStamp["time"])
	head := h.head()
	if _, err := h.svc.Snapshot(h.ctx, SnapshotRequest{AccountID: h.account, Mode: "upgrade", Cursor: &head, InstallID: d.install,
		AckedInstallSeq: d.seq, FieldGroups: []string{"value"}, Protocol: Version2}); err != nil {
		t.Fatal(err)
	}
	h.svc.Views.Wait()
	if inst = h.installation(d.install); *inst.LastSyncedAt != stampTime {
		t.Errorf("the upgrade's cursor did not acknowledge the pull's stamp: %d, want %d", *inst.LastSyncedAt, stampTime)
	}

	h.clock.Advance(time.Minute)
	if pulled, err = d.pull(h.genesis(), nil, false); err != nil {
		t.Fatal(err)
	}
	stampTime, _ = integer(pulled.SyncStamp["time"])
	successor := h.addInstall()
	if err := h.store.Write(h.ctx, func(tx *storage.WriteTx) error { return tx.Account(h.account).Supersede(d.install, successor) }); err != nil {
		t.Fatal(err)
	}
	// The successor's first request presents the library's cursor.
	if _, err := h.svc.Pull(h.ctx, PullRequest{AccountID: h.account, Cursor: h.head(), InstallID: successor, Protocol: Version2}); err != nil {
		t.Fatal(err)
	}
	if inst = h.installation(successor); inst.LastSyncedAt == nil || *inst.LastSyncedAt != stampTime {
		t.Errorf("the successor did not carry its predecessor's stamp: %v, want %d", inst.LastSyncedAt, stampTime)
	}
}
