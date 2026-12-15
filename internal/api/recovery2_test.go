package api

// Recovery in protocol 2 over HTTP (PROTOCOL §17.14): the fork answer
// without a view, the preview, the inventory, uploads of entries and
// seals, the derivation that starts on final while the device's catch-up
// waits for it, the delta from the fork, and finish's report.

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// lostTimeline is what a protocol-2 phone holds of commits a restore loses:
// their accepted entries, their seals and the chain it lists.
type lostTimeline struct {
	entries, seals []any
	inventory      []any
	keys           []any
}

// pullLost pulls (protocol 2) from cursor to the head and keeps what a
// phone keeps: every commit's accepted entries with their receipts, the
// keys they carried and each commit's seal.
func (p *phone) pullLost(t *testing.T, cursor string) lostTimeline {
	t.Helper()
	var out lostTimeline
	body := map[string]any{"cursor": cursor, "install_id": p.install, "acked_install_seq": p.acked}
	for {
		pg := decodePage(t, p.e.do(http.MethodPost, "/v1/pull", body, p.cred, v2()))
		for _, it := range pg.Items {
			var m map[string]json.RawMessage
			json.Unmarshal(it, &m)
			if raw, ok := m["seal"]; ok {
				var seal map[string]any
				json.Unmarshal(raw, &seal)
				out.seals = append(out.seals, map[string]any{"seal": seal})
				continue
			}
			var c struct {
				Accepted []struct {
					Fact    map[string]any `json:"fact"`
					Receipt map[string]any `json:"receipt"`
				} `json:"accepted"`
				Records []map[string]any `json:"records"`
			}
			json.Unmarshal(m["commit"], &c)
			for _, a := range c.Accepted {
				out.entries = append(out.entries, map[string]any{"fact": a.Fact, "receipt": a.Receipt})
				out.inventory = append(out.inventory, map[string]any{"kind": "fact", "op_id": a.Receipt["op_id"], "content_hash": a.Receipt["content_hash"],
					"position": []any{a.Receipt["epoch"], a.Receipt["seq"], a.Receipt["index"]}})
			}
			for _, r := range c.Records {
				out.keys = append(out.keys, map[string]any{"entity": r["entity"], "id": r["id"], "field_group": r["field_group"]})
			}
		}
		if !pg.HasMore {
			return out
		}
		body["page"] = pg.Next
	}
}

func chainEntry(t *testing.T, cursor string) map[string]any {
	t.Helper()
	c, err := contract.DecodeCursor(cursor)
	if err != nil {
		t.Fatal(err)
	}
	return map[string]any{"seq": c.Seq, "digest": hex.EncodeToString(c.Digest)}
}

func viewFiles(t *testing.T, dir string) int {
	t.Helper()
	list, _ := os.ReadDir(filepath.Join(dir, "views"))
	n := 0
	for _, f := range list {
		if !f.IsDir() {
			n++
		}
	}
	return n
}

// TestProtocol2RecoveryOverHTTP: after the restore of yesterday's backup a
// phone two commits ahead opens its recovery with its chain and limit 1:
// the fork at the backup's head, at once and without building a view
// (RecoveryOpenBuildsNoView). The preview and the inventory answer each
// entry; an upload without final joins and leaves the derivation pending,
// and meanwhile the phone's catch-up (a pull, a delta from the fork) is
// answered server_busy with the derivation's state and starts no view
// (DeltaSnapshotBusyDuringDerivation); its seals uploaded with final start
// the derivation (DerivationStartsOnFinal), after which the delta from the
// fork carries its recovered entries; finish
// reports the backup's date and the proved position.
func TestProtocol2RecoveryOverHTTP(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, withSyncBox(t))
	admin, accountID := e.setupAdmin("root", "root-password-1")
	alice := e.phoneOf("root", "root-password-1")
	first := alice.noteFact("before the backup")
	atBackup := pushed(t, alice.push(op{seq: 1, fact: first})).Head
	backup := e.adminDo(admin, http.MethodPost, "/v1/admin/backup", nil).must(http.StatusOK).str("file")
	second, third := alice.noteFact("after the backup"), alice.noteFact("and again")
	lostHead := pushed(t, alice.push(op{seq: 2, fact: second}, op{seq: 3, fact: third})).Head
	lost := alice.pullLost(t, atBackup)
	if len(lost.entries) != 2 || len(lost.seals) != 1 {
		t.Fatalf("the phone holds %d entries and %d seals after the backup", len(lost.entries), len(lost.seals))
	}
	bc, _ := contract.DecodeCursor(atBackup)
	var backupSeal []any
	for _, x := range alice.pullLost(t, contractCursorAt(t, atBackup, 0)).seals {
		if x.(map[string]any)["seal"].(map[string]any)["seq"] == float64(bc.Seq) {
			backupSeal = append(backupSeal, x)
		}
	}
	if len(backupSeal) != 1 {
		t.Fatalf("the backup head's seal: %v", backupSeal)
	}

	// The restore of the backup.
	bundle := filepath.Join(t.TempDir(), "keys.json")
	pass := []byte("a long passphrase")
	if err := e.store.ExportKeys(ctx, bundle, pass); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(bundle)
	e.store.Close()
	if _, err := storage.Restore(ctx, storage.RestoreOptions{DataDir: e.dir, Backup: filepath.Join(e.dir, "backups", backup), Bundle: data,
		Passphrase: pass}); err != nil {
		t.Fatal(err)
	}
	e.reopen(withSyncBox(t))
	// The restored server is written and started again: its restored state
	// is no longer a place to derive from, so the derivation is staged.
	bob := e.phoneOf("root", "root-password-1")
	bob.push(op{seq: 1, fact: bob.noteFact("on the restored server")}).must(http.StatusOK)
	e.store.Close()
	e.reopen(withSyncBox(t))
	svc := e.srv.cfg.Protocol
	svc.StagingThreshold = 1 // every derivation staged
	svc.SetDerivationFallbackForTest(time.Hour)

	install, nonce, recoveryID := newID(), newID(), newID()
	cred := bearer(e.token("root", "root-password-1", install, nonce))
	views := viewFiles(t, e.dir)
	began := time.Now()
	snap := e.do(http.MethodPost, "/v1/snapshot", map[string]any{"mode": "recovery", "recovery_id": recoveryID, "install_id": install,
		"acked_install_seq": 0, "cursor": lostHead, "limit": 1, "chain": []any{chainEntry(t, lostHead), chainEntry(t, atBackup)}}, cred, v2()).
		must(http.StatusOK)
	if took := time.Since(began); took > time.Second {
		t.Errorf("the recovery's first answer took %v", took)
	}
	fork, _ := snap.body["fork"].(map[string]any)
	if snap.body["prefix"] != true || fork == nil || fork["seq"] != float64(bc.Seq) || fork["digest"] != hex.EncodeToString(bc.Digest) ||
		snap.body["cursor"] != nil {
		t.Fatalf("the fork answer: %s", snap.raw)
	}
	if viewFiles(t, e.dir) != views {
		t.Errorf("the recovery's first answer built a view")
	}
	// A phone that lists nothing on the restored chain: a full snapshot follows.
	none := e.do(http.MethodPost, "/v1/snapshot", map[string]any{"mode": "recovery", "recovery_id": recoveryID, "install_id": install,
		"acked_install_seq": 0, "cursor": lostHead, "limit": 1, "chain": []any{chainEntry(t, lostHead)}}, cred, v2()).must(http.StatusOK)
	if none.body["prefix"] != false || none.body["head"] == nil || none.body["fork"] != nil {
		t.Fatalf("no fork: %s", none.raw)
	}

	// The preview, without a recovery and with it.
	held := map[string]any{"kind": "fact", "op_id": first["op_id"], "content_hash": contentHash(t, first), "position": []any{bc.Epoch, bc.Seq, 0}}
	all := append([]any{held}, lost.inventory...)
	for _, body := range []map[string]any{{"preview": true, "entries": all}, {"preview": true, "recovery_id": recoveryID, "entries": all}} {
		pv := e.do(http.MethodPost, "/v1/sync/recovery/inventory", body, cred, v2()).must(http.StatusOK)
		for i, r := range pv.body["results"].([]any) {
			want := "unknown"
			if i == 0 {
				want = "admitted"
			}
			m := r.(map[string]any)
			if m["archive"] != want || m["before_floor"] != false || m["reason"] != nil || m["kind"] != "fact" {
				t.Fatalf("preview %d: %v, want %s (%s)", i, m, want, pv.raw)
			}
		}
	}
	// Compressed, the preview is answered as the plain one; one that
	// inflates past max_request_bytes is refused without being inflated.
	plain := encode(t, http.MethodPost, map[string]any{"preview": true, "entries": all})
	enc := hdr("Content-Encoding", "gzip")
	zpv := e.do(http.MethodPost, "/v1/sync/recovery/inventory", rawBody(gzipped(t, plain)), cred, enc, v2()).must(http.StatusOK)
	if len(zpv.body["results"].([]any)) != len(all) || zpv.body["results"].([]any)[0].(map[string]any)["archive"] != "admitted" {
		t.Fatalf("the compressed preview: %s", zpv.raw)
	}
	bomb := append(bytes.TrimSuffix(plain, []byte("}")), []byte(strings.Repeat(" ", protocol.MaxRequestBytes)+"}")...)
	e.do(http.MethodPost, "/v1/sync/recovery/inventory", rawBody(gzipped(t, bomb)), cred, enc, v2()).expect(413, "payload_too_large")
	inv := e.do(http.MethodPost, "/v1/sync/recovery/inventory", map[string]any{"recovery_id": recoveryID, "entries": all}, cred, v2()).must(http.StatusOK)
	for i, r := range inv.body["results"].([]any) {
		want := "need"
		if i == 0 {
			want = "have"
		}
		if got := r.(map[string]any)["status"]; got != want {
			t.Fatalf("inventory %d: %v, want %s", i, got, want)
		}
	}

	// The entries, without final: joined, the derivation pending.
	up := e.do(http.MethodPost, "/v1/sync/recovery/upload", map[string]any{"recovery_id": recoveryID, "entries": lost.entries}, cred, v2()).must(http.StatusOK)
	for _, r := range up.body["results"].([]any) {
		if r.(map[string]any)["status"] != "joined" {
			t.Fatalf("upload: %s", up.raw)
		}
	}
	if pending, err := svc.DerivationPending(ctx, accountID); err != nil || !pending {
		t.Fatalf("no derivation pending after an upload without final (%v)", err)
	}
	head := up.str("head")
	since := map[string]any{"epoch": fork["epoch"], "seq": fork["seq"], "digest": fork["digest"]}
	for _, catchUp := range []struct {
		path string
		body map[string]any
	}{
		{"/v1/pull", map[string]any{"cursor": head, "install_id": install, "acked_install_seq": 0}},
		{"/v1/snapshot", map[string]any{"mode": "state", "install_id": install, "acked_install_seq": 0, "since": since, "keys": lost.keys}},
	} {
		views := viewFiles(t, e.dir)
		began := time.Now()
		r := e.do(http.MethodPost, catchUp.path, catchUp.body, cred, v2()).expect(http.StatusServiceUnavailable, "server_busy")
		if took := time.Since(began); took > time.Second {
			t.Errorf("%s: the busy answer took %v", catchUp.path, took)
		}
		d, _ := r.body["derivation"].(map[string]any)
		if d == nil || d["state"] != "pending" || r.retryAfter() <= 0 {
			t.Fatalf("%s during the derivation: %s", catchUp.path, r.raw)
		}
		if viewFiles(t, e.dir) != views {
			t.Errorf("%s: a view started while the derivation was pending", catchUp.path)
		}
	}
	// Another device, which joined nothing, is served.
	other := e.phoneOf("root", "root-password-1")
	decodePage(t, e.do(http.MethodPost, "/v1/pull", map[string]any{"cursor": head, "install_id": other.install, "acked_install_seq": 0}, other.cred, v2()))

	// The seals, with final: the backup head's is known, the lost one joined,
	// and the derivation starts.
	seals := append(append([]any{}, backupSeal...), lost.seals...)
	up = e.do(http.MethodPost, "/v1/sync/recovery/upload", rawBody(gzipped(t, encode(t, http.MethodPost,
		map[string]any{"recovery_id": recoveryID, "entries": seals, "final": true}))), cred, enc, v2()).must(http.StatusOK)
	got := []string{}
	for _, r := range up.body["results"].([]any) {
		m := r.(map[string]any)
		got = append(got, m["kind"].(string)+":"+m["status"].(string))
	}
	if len(got) != 2 || got[0] != "seal:known" || got[1] != "seal:joined" {
		t.Fatalf("the seals: %v (%s)", got, up.raw)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		pending, err := svc.DerivationPending(ctx, accountID)
		if err != nil {
			t.Fatal(err)
		}
		if !pending && !svc.Rebuilding(accountID) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the derivation did not run after final")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// The delta from the fork carries the recovered records.
	body := map[string]any{"mode": "state", "install_id": install, "acked_install_seq": 0, "since": since, "keys": lost.keys}
	var items []map[string]any
	for {
		r := e.do(http.MethodPost, "/v1/snapshot", body, cred, v2())
		if r.status == http.StatusAccepted {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		r.must(http.StatusOK)
		if r.body["delta"] != true {
			t.Fatalf("the delta's page: delta %v", r.body["delta"])
		}
		for _, it := range r.body["items"].([]any) {
			items = append(items, it.(map[string]any))
		}
		if r.body["has_more"] != true {
			break
		}
		body["page"] = r.str("next")
	}
	// It carries the recovered entries as evidence after the fork (their
	// records, which test notes do not derive, are TestRecoveryForkDelta's).
	recovered := map[string]bool{}
	for _, it := range items {
		if a, ok := it["accepted"].(map[string]any); ok {
			recovered[a["receipt"].(map[string]any)["op_id"].(string)] = true
		}
	}
	if !recovered[second["op_id"].(string)] || !recovered[third["op_id"].(string)] || recovered[first["op_id"].(string)] {
		t.Fatalf("the delta from the fork carries %v", recovered)
	}

	// Finish reports the backup's date and the proved position.
	fin := e.do(http.MethodPost, "/v1/sync/recovery/finish", map[string]any{"recovery_id": recoveryID, "complete": true}, cred, v2()).must(http.StatusOK)
	rep := fin.obj("report")
	lc, _ := contract.DecodeCursor(lostHead)
	proved, _ := rep["proved"].(map[string]any)
	if rep["backup_time"] == nil || rep["backup_time"].(float64) <= 0 || proved == nil || proved["seq"] != float64(lc.Seq) ||
		rep["lost_other_devices"] != float64(0) {
		t.Fatalf("the report: %s", fin.raw)
	}
	// Nothing was pending: the finish started no derivation, and protocol
	// 1's has no report.
	if pending, err := svc.DerivationPending(ctx, accountID); err != nil || pending {
		t.Fatalf("a finish with nothing pending left a derivation pending (%v)", err)
	}
	fin1 := e.do(http.MethodPost, "/v1/sync/recovery/finish", map[string]any{"recovery_id": recoveryID, "complete": true}, cred).must(http.StatusOK)
	if fin1.body["report"] != nil {
		t.Fatalf("a protocol-1 finish: %s", fin1.raw)
	}
}

// contractCursorAt is a cursor of the same library seq commits earlier
// (genesis for 0), to pull a range again.
func contractCursorAt(t *testing.T, cursor string, seq int64) string {
	t.Helper()
	c, err := contract.DecodeCursor(cursor)
	if err != nil {
		t.Fatal(err)
	}
	c.Seq, c.Digest = seq, make([]byte, 32)
	s, err := c.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return s
}
