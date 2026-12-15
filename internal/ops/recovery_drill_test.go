package ops

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"encoding/json"
	"os"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/viewstest"
)

// held is what a protocol-2 phone holds of the commits after a seq: their
// entries, their seals, the keys they carried and its chain.
type held struct {
	cursor  contract.Cursor
	commits []replicaCommit
	seals   []protocol.RecoveryEntry
	keys    []storage.RecordKey
	chain   []protocol.ChainCommit
}

// holdings is what a phone that pulled every commit after seq holds now.
func (e *env) holdings(t *testing.T, after int64) held {
	t.Helper()
	h := held{cursor: e.head(), commits: e.logCommits(t, after)}
	var seqs []int64
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		acct := r.Account(e.account)
		commits, err := acct.Commits(after, h.cursor.Seq, -1)
		if err != nil {
			return err
		}
		for _, c := range commits {
			var body struct {
				Records []struct {
					Entity     string `json:"entity"`
					ID         string `json:"id"`
					FieldGroup string `json:"field_group"`
				} `json:"records"`
			}
			if err := json.Unmarshal(c.Canonical, &body); err != nil {
				return err
			}
			for _, x := range body.Records {
				h.keys = append(h.keys, storage.RecordKey{Entity: x.Entity, EntityID: x.ID, FieldGroup: x.FieldGroup})
			}
			item, ok, err := acct.SealItem(c.Seq)
			if err != nil {
				return err
			}
			if ok {
				h.seals = append(h.seals, protocol.RecoveryEntry{Seal: normalizeJSON(item["seal"]).(map[string]any)})
			}
			seqs = append(seqs, c.Seq)
		}
		// The chain (PROTOCOL §17.14): the cursor, the latest commit held at
		// or below cursor − 2^k, and last the earliest held (here the
		// commit at seq after, which it pulled to).
		digest := func(seq int64) []byte {
			d, _ := acct.CommitDigest(seq)
			return d
		}
		h.chain = append(h.chain, protocol.ChainCommit{Seq: h.cursor.Seq, Digest: h.cursor.Digest})
		for k := int64(1); h.cursor.Seq-k > after; k *= 2 {
			h.chain = append(h.chain, protocol.ChainCommit{Seq: h.cursor.Seq - k, Digest: digest(h.cursor.Seq - k)})
		}
		if after < h.cursor.Seq {
			h.chain = append(h.chain, protocol.ChainCommit{Seq: after, Digest: digest(after)})
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return h
}

// wire counts a recovery's bytes as the requests and answers would be
// sent: JSON, and gzipped.
type wire struct{ plain, zipped int }

func (w *wire) add(v any) {
	b, _ := json.Marshal(v)
	var z bytes.Buffer
	zw := gzip.NewWriter(&z)
	zw.Write(b)
	zw.Close()
	w.plain += len(b)
	w.zipped += z.Len()
}

// recoverV2 runs a phone's protocol-2 recovery after a restore (PROTOCOL
// §17.14): the recovery snapshot with its chain, the preview and the
// inventory in batches of 2,000, the uploads of what the inventory needs in
// batches of 500 with its seals and final, the derivation, the catch-up (a
// pull from its cursor when the restored log holds it, a delta from the
// fork, or a full state snapshot) and finish. It returns the report, and
// logs the time and bytes each step took.
func (e *env) recoverV2(t *testing.T, d *device, h held) map[string]any {
	t.Helper()
	ctx := context.Background()
	var w wire
	steps := map[string]time.Duration{}
	timed := func(name string, fn func()) {
		begin := time.Now()
		fn()
		steps[name] += time.Since(begin)
	}
	r := &recovery{e: e, d: d, id: newID()}
	var open *protocol.SnapshotResponse
	timed("open", func() {
		var err error
		cursor := h.cursor
		open, err = e.svc.Snapshot(ctx, protocol.SnapshotRequest{AccountID: e.account, Mode: "recovery", RecoveryID: r.id, InstallID: d.inst.InstallID,
			Cursor: &cursor, Limit: 1, Protocol: protocol.Version2, Chain: h.chain})
		if err != nil {
			t.Fatal(err)
		}
	})
	if steps["open"] > time.Second {
		t.Errorf("the recovery's first answer took %v", steps["open"])
	}
	w.add(h.chain)
	w.add(open)
	// A phone uploads in causal order: by receipt (a recovered commit
	// holds the receipts of several lost commits).
	list := entries(h.commits)
	position := func(e protocol.RecoveryEntry) [3]int64 {
		m := e.Receipt
		if e.Decision != nil {
			m = e.Decision
		}
		var p [3]int64
		for i, k := range []string{"epoch", "seq", "index"} {
			p[i], _ = integer(m[k])
		}
		return p
	}
	sort.SliceStable(list, func(i, j int) bool {
		a, b := position(list[i]), position(list[j])
		return a[0] < b[0] || a[0] == b[0] && (a[1] < b[1] || a[1] == b[1] && a[2] < b[2])
	})
	var inventory []protocol.InventoryEntry
	for _, x := range list {
		inventory = append(inventory, inventoryOf(x))
	}
	need := map[string]bool{}
	for b := 0; b < len(inventory); b += protocol.MaxRecoveryInventory {
		batch := inventory[b:min(b+protocol.MaxRecoveryInventory, len(inventory))]
		w.add(batch)
		timed("preview", func() { w.add(r.preview(t, batch)) })
		timed("inventory", func() {
			results := r.inventory(t, batch, protocol.Version2)
			w.add(results)
			for _, res := range results {
				if res.Status == "before_floor" || res.Status == "conflict" {
					t.Errorf("inventory: %+v", res)
				}
				need[res.Kind+"/"+res.ID] = res.Status == "need"
			}
		})
	}
	var uploads []protocol.RecoveryEntry
	for i, x := range list {
		if need[inventory[i].Kind+"/"+inventory[i].ID] {
			uploads = append(uploads, x)
		}
	}
	needed := len(uploads)
	uploads = append(uploads, h.seals...)
	for b := 0; b < len(uploads); b += protocol.MaxRecoveryEntries {
		batch := uploads[b:min(b+protocol.MaxRecoveryEntries, len(uploads))]
		var body []any
		for _, x := range batch {
			switch {
			case x.Seal != nil:
				body = append(body, map[string]any{"seal": x.Seal})
			case x.Decision != nil:
				body = append(body, map[string]any{"decision": x.Decision})
			default:
				body = append(body, map[string]any{"fact": x.Fact.Object, "receipt": x.Receipt})
			}
		}
		w.add(body)
		timed("upload", func() {
			resp := r.uploadV2(t, batch, b+protocol.MaxRecoveryEntries >= len(uploads))
			for _, res := range resp.Results {
				if res.Status != "joined" && res.Status != "known" {
					t.Errorf("upload: %s %s %s %v", res.Kind, res.ID, res.Status, res.Missing)
				}
			}
			w.add(resp)
		})
	}
	timed("derivation", func() { waitDerived(t, e) })
	req := protocol.SnapshotRequest{AccountID: e.account, Mode: "state", InstallID: d.inst.InstallID, Protocol: protocol.Version2}
	if open.Fork != nil {
		digest, _ := hex.DecodeString(open.Fork["digest"].(string))
		req.Since = &protocol.Since{Epoch: open.Fork["epoch"].(int64), Seq: open.Fork["seq"].(int64), Digest: digest}
		req.Keys = h.keys
		w.add(req.Keys)
	}
	timed("catch-up", func() {
		if open.Prefix && open.Fork == nil {
			// Its cursor is on the restored chain: it pulls from there.
			cursor, err := contract.DecodeCursor(open.Cursor)
			if err != nil {
				t.Fatal(err)
			}
			pull := protocol.PullRequest{AccountID: e.account, Cursor: cursor, InstallID: d.inst.InstallID, Protocol: protocol.Version2}
			for {
				page, err := e.svc.Pull(ctx, pull)
				if err != nil {
					t.Fatal(err)
				}
				w.add(page)
				if !page.HasMore {
					return
				}
				pull.Page = page.Next
			}
		}
		for {
			page, err := e.svc.Snapshot(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			if page.Building != nil {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			w.add(page.Items)
			if !page.HasMore {
				return
			}
			req.Page = page.Next
		}
	})
	var sum protocol.RecoverySummary
	timed("finish", func() {
		var err error
		sum, err = e.svc.RecoveryFinish(ctx, e.account, d.inst.InstallID, r.id, true, r.authorize, protocol.Version2)
		if err != nil {
			t.Fatal(err)
		}
	})
	w.add(sum)
	total := time.Duration(0)
	for _, s := range steps {
		total += s
	}
	how := "a full state snapshot"
	switch {
	case open.Fork != nil:
		how = "a delta from the fork"
	case open.Prefix:
		how = "a pull from its cursor"
	}
	t.Logf("%s: %d entries (%d needed) and %d seals, caught up by %s: %v in all (open %v, preview %v, inventory %v, upload %v, derivation %v, catch-up %v, "+
		"finish %v); %.1f KB sent and received (%.1f KB gzipped)", d.inst.Name, len(list), needed, len(h.seals), how, total, steps["open"],
		steps["preview"], steps["inventory"], steps["upload"], steps["derivation"], steps["catch-up"], steps["finish"], float64(w.plain)/1e3,
		float64(w.zipped)/1e3)
	return sum.Report
}

// TestRecoveryDrill (at household and power-user sizes;
// NTP_RECOVERY_DRILL_PODS sets the library's podcasts of 2,000 episodes,
// default 2; 13 is the household's 26,000 episodes, 50 the supported
// 100,000): a library whose replay base is at F, its oldest retained daily
// B1 there; 30 days of a phone's changes (about 12,000 entries at 100,000
// episodes) and the newest daily B2; a day's changes (400 entries). Each
// restore is recovered by the phone over protocol 2's wire, and each time
// everything returns (the records equal the lost server's, the report
// proves the lost head, nothing is refused):
//   - B2, the newest daily (P9): the fork is its head, the derivation starts
//     from the restore checkpoint, the catch-up is a delta; then the
//     household's other phones recover too, B, which had pulled the lost
//     day (it uploads nothing the server needs), and C, whose last pull was
//     B2's head (nothing of it was lost), each logging its time and bytes;
//   - B1, the oldest retained daily (F's backup) with the 30 days and the
//     day lost, during the first restore's recovery;
//   - B3, taken during that open recovery (unsettled), with a later day of
//     changes lost: derived from the replay base at F, the bound a repeated
//     restore replays to.
func TestRecoveryDrill(t *testing.T) {
	if testing.Short() || raceEnabled {
		t.Skip("load test (make check runs it without the race detector)")
	}
	pods := 2
	if s := os.Getenv("NTP_RECOVERY_DRILL_PODS"); s != "" {
		pods, _ = strconv.Atoi(s)
	}
	built := time.Now()
	l := newLibrary(t, pods)
	b, c := l.device("B"), l.device("C")
	t.Logf("%d episodes built in %v", pods*2000, time.Since(built))
	l.advanceBase(t, l.headRevision())
	fSeq := l.headSeq(t)
	b1 := l.env.backup(t)
	next, author := 0, l.a
	changes := func(n int) {
		for done := 0; done < n; {
			l.clock += 2 * 60 * minute
			var batch []map[string]any
			for range min(50, n-done) {
				ref := l.all[next%len(l.all)]
				typ, payload := "episode.mark_unplayed", map[string]any{}
				if (next/len(l.all))%2 == 1 {
					typ, payload = "episode.mark_played", map[string]any{"reset_position": false}
				}
				batch = append(batch, l.lfact(author, typ, ref, payload))
				next++
			}
			l.push(author, batch...)
			done += len(batch)
		}
	}
	month := max(400, 12000*pods/50)
	changes(month)
	b2 := l.env.backup(t)
	b2Seq := l.headSeq(t)
	atB2 := l.holdings(t, b2Seq)
	changes(400)
	twin := l.records()
	lost := l.holdings(t, b2Seq)
	recoverFrom := func(name, backup string, h held, from string) {
		t.Helper()
		before := protocol.LastDerivationForTest()
		l.restore(t, backup)
		if from == "base" {
			// The restored server is used before the phone returns, and
			// restarted: its restored state is no longer a place to derive
			// from.
			w := l.device("W")
			l.clock += minute
			l.pushOK(t, w, l.lfact(w, "favorite.set", l.all[len(l.all)-1], map[string]any{"on": true}), "applied")
			twin["episode/"+l.all[len(l.all)-1]["episode_id"].(string)+"/favorite"] = l.records()["episode/"+l.all[len(l.all)-1]["episode_id"].(string)+"/favorite"]
			l.svc.Store.Close()
			l.reopen(t)
		}
		viewstest.Skip(l.svc.Store)
		l.svc.SetDerivationFallbackForTest(time.Hour)
		a := l.successor(t, l.a)
		author = a // its later changes, under its successor
		t.Logf("%s:", name)
		rep := l.recoverV2(t, a, h)
		got := protocol.LastDerivationForTest()
		if got.Duration == before.Duration || got.From != from {
			t.Errorf("%s: the derivation started from %q, want %q", name, got.From, from)
		}
		t.Logf("  derived from the %s: %d entries in %v (end pass %v, writer held %v)", got.From, got.Entries, got.Duration, got.EndPass, got.Locked)
		sameRecords(t, twin, l.records())
		proved, _ := rep["proved"].(map[string]any)
		if seq, _ := integer(proved["seq"]); seq != h.cursor.Seq {
			t.Errorf("%s: the report %v does not prove the lost head %d", name, rep, h.cursor.Seq)
		}
	}
	recoverFrom("the newest daily, a day lost", b2, lost, "checkpoint")
	l.recoverV2(t, l.successor(t, b), lost)
	l.recoverV2(t, l.successor(t, c), atB2)
	sameRecords(t, twin, l.records())

	// The oldest retained daily, F's: the 30 days and the day are lost.
	all := l.holdings(t, fSeq)
	recoverFrom("the oldest daily, 30 days and a day lost", b1, all, "checkpoint")

	// A backup taken during the open recovery, then a day it lacks.
	b3 := l.env.backup(t)
	b3Seq := l.headSeq(t)
	changes(400)
	twin = l.records()
	again := l.holdings(t, b3Seq)
	recoverFrom("a backup taken during the open recovery, a day lost", b3, again, "base")
	t.Logf("F is %d commits behind the head", l.headSeq(t)-fSeq)
}
