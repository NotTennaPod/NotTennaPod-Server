package protocol

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"slices"
	"sort"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// The contract-v2 vectors this server computes (docs/CONTRACT.md,
// "Protocol 2 vectors"): the sync stamp, the absence check and the state
// snapshot. The credential and receipt-hash suites run in internal/auth and
// internal/storage.

func loadVector(t *testing.T, name string) []map[string]any {
	t.Helper()
	data, err := os.ReadFile("../../contract/vectors/" + name)
	if err != nil {
		t.Fatal(err)
	}
	v, err := contract.DecodeJSON(data)
	if err != nil {
		t.Fatal(err)
	}
	var out []map[string]any
	for _, c := range v.(map[string]any)["cases"].([]any) {
		out = append(out, c.(map[string]any))
	}
	return out
}

func vectorKeys(t *testing.T, raw any) []storage.ReceiptKey {
	t.Helper()
	var out []storage.ReceiptKey
	m, _ := raw.(map[string]any)
	ids := make([]string, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		secret, err := hex.DecodeString(m[id].(string))
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, storage.ReceiptKey{ID: id, Secret: secret})
	}
	return out
}

func vnum(t *testing.T, v any) int64 {
	t.Helper()
	n, ok := integer(v)
	if !ok {
		t.Fatalf("not an integer: %v", v)
	}
	return n
}

func TestSyncStampVectors(t *testing.T) {
	for i, c := range loadVector(t, "sync_stamp.json") {
		stamp := c["stamp"].(map[string]any)
		if out, ok := c["output"]; ok {
			secret, _ := hex.DecodeString(c["key"].(string))
			got, err := StampMAC(secret, stamp)
			if err != nil || got != out {
				t.Errorf("case %d: MAC %s (%v), want %s", i, got, err, out)
			}
			continue
		}
		_, counts := StampTime(vectorKeys(t, c["keys"]), stamp, c["account_id"].(string), c["log_id"].(string))
		if counts != c["counts"].(bool) {
			t.Errorf("case %d (%s): counts %v, want %v", i, c["description"], counts, c["counts"])
		}
	}
}

// absenceHistory is an account as an absence case describes it: a
// compacted account whose log starts at floor_seq, whose commit index keeps
// the digests from the smaller of F and the log floor, and whose running
// record is the case's.
type absenceHistory struct {
	head    storage.Head
	cs      storage.CompactionState
	digests map[int64][]byte
	alive   [][2]int64
}

func (h absenceHistory) Head() (storage.Head, error) { return h.head, nil }
func (h absenceHistory) CommitDigest(seq int64) ([]byte, error) {
	if d, ok := h.digests[seq]; ok {
		return d, nil
	}
	return nil, storage.ErrNotFound
}
func (h absenceHistory) CompactionState() (storage.CompactionState, bool, error) {
	return h.cs, true, nil
}
func (h absenceHistory) Installation(string) (storage.Installation, error) {
	return storage.Installation{}, nil
}
func (h absenceHistory) CommitTime(int64) (int64, error) { return 0, nil }
func (h absenceHistory) Downtime(from, to int64) (int64, error) {
	covered := int64(0)
	for _, iv := range h.alive {
		if lo, hi := max(iv[0], from), min(iv[1], to); hi > lo {
			covered += hi - lo
		}
	}
	return to - from - covered, nil
}

func chainDigest(seq int64) []byte {
	d := sha256.Sum256([]byte{byte(seq), byte(seq >> 8), byte(seq >> 16)})
	return d[:]
}

func TestAbsenceVectors(t *testing.T) {
	key := storage.ReceiptKey{ID: "k1", Secret: bytes.Repeat([]byte{7}, 32)}
	const account, logID = "11111111-2222-4333-8444-555555555555", "6c000000-0000-4000-8000-000000000001"
	ran := 0
	for i, c := range loadVector(t, "absence.json") {
		if _, ok := c["running_record"]; ok {
			continue // the running record alone: TestRunningRecordVectors (internal/storage)
		}
		ran++
		exp := c["expected"].(map[string]any)
		cursorSeq, floorSeq, fSeq := vnum(t, c["cursor_seq"]), vnum(t, c["floor_seq"]), vnum(t, c["f_seq"])
		h := absenceHistory{head: storage.Head{LogID: logID, Epoch: 1, Seq: max(cursorSeq, floorSeq) + 10},
			cs: storage.CompactionState{FloorSeq: floorSeq, F: [2]int64{1, fSeq}}, digests: map[int64][]byte{}}
		for _, iv := range exp["server_alive"].([]any) {
			p := iv.([]any)
			h.alive = append(h.alive, [2]int64{vnum(t, p[0]), vnum(t, p[1])})
		}
		below := cursorSeq < floorSeq-1
		for seq := min(fSeq, floorSeq); seq <= h.head.Seq; seq++ {
			if seq >= 0 {
				h.digests[seq] = chainDigest(seq)
			}
		}
		cursor := contract.Cursor{LogID: logID, Epoch: 1, Seq: cursorSeq, Digest: chainDigest(cursorSeq)}
		if !c["cursor_on_chain"].(bool) {
			cursor.Digest = bytes.Repeat([]byte{0xee}, 32)
		}
		var stamp map[string]any
		if st, ok := c["stamp_time"]; ok && st != nil {
			var err error
			if stamp, err = issueStamp(key, account, h.head, vnum(t, st)); err != nil {
				t.Fatal(err)
			}
			if valid, ok := c["stamp_valid"].(bool); ok && !valid {
				stamp["mac"] = "00" + stamp["mac"].(string)[2:]
			}
		}
		err := checkCursor(h, cursorCheck{keys: []storage.ReceiptKey{key}, accountID: account, cursor: cursor, history: CheckedRequest,
			stamp: stamp, now: vnum(t, c["now"])})
		var pe *Error
		errors.As(err, &pe)
		if want, ok := exp["error"]; ok {
			if pe == nil || pe.Code != want {
				t.Errorf("case %d (%s): %v, want %s", i, c["description"], err, want)
			}
			continue
		}
		if exp["reason"] == nil {
			if err != nil {
				t.Errorf("case %d (%s): %v, want the request served", i, c["description"], err)
			}
			continue
		}
		if pe == nil || pe.Status != 410 || pe.Code != "history_expired" {
			t.Errorf("case %d (%s): %v, want 410 history_expired", i, c["description"], err)
			continue
		}
		for _, k := range []string{"reason", "days", "away_days", "unavailable_days"} {
			got, want := pe.Extra[k], exp[k]
			if gi, ok := integer(got); ok {
				got = gi
			}
			if wi, ok := integer(want); ok {
				want = wi
			}
			if got != want {
				t.Errorf("case %d (%s): %s %v, want %v", i, c["description"], k, got, want)
			}
		}
		// The catch-up the reconnection takes: a reconnect pull while the
		// cursor is served, else a state snapshot the server serves as a
		// delta or full.
		catchUp := "pull"
		if below {
			onChain := c["cursor_on_chain"].(bool) && (cursorSeq >= floorSeq-1 || cursorSeq >= fSeq)
			catchUp = "state"
			if deltaServed(&Since{Epoch: 1, Seq: cursorSeq}, 0, onChain, vnum(t, c["changes_from"])) {
				catchUp = "delta"
			}
		}
		if catchUp != exp["catch_up"] {
			t.Errorf("case %d (%s): catch-up %s, want %v", i, c["description"], catchUp, exp["catch_up"])
		}
	}
	if ran == 0 {
		t.Fatal("no absence case ran")
	}
}

// stateEvidence is a state snapshot source whose evidence is a case's
// items (seals, which this server serves with its commits' seals).
type stateEvidence struct {
	accountState
	evidence []map[string]any
}

func (s stateEvidence) EvidenceItems(after [2]int64, _ storage.Revision, emit func(map[string]any) error) error {
	for _, e := range s.evidence {
		pub := e["pub"].([]any)
		p0, _ := integer(pub[0])
		p1, _ := integer(pub[1])
		if p0 > after[0] || p0 == after[0] && p1 > after[1] {
			if err := emit(e["item"].(map[string]any)); err != nil {
				return err
			}
		}
	}
	return nil
}

func TestStateSnapshotVectors(t *testing.T) {
	ran := 0
	for i, c := range loadVector(t, "state_snapshot.json") {
		req, ok := c["request"].(map[string]any)
		if !ok {
			continue // a device's refusal of a malformed snapshot
		}
		ran++
		server := c["server"].(map[string]any)
		exp := c["expected"].(map[string]any)
		h := newHarness(t)
		h.noRebuild = "the account is seeded row by row as the case describes it"
		floor := server["floor"].(map[string]any)
		stampBody := floor["sync_stamp"].(map[string]any)
		account := stampBody["account_id"].(string)
		head := seedStateCase(t, h, account, server)
		var sreq SnapshotRequest
		sreq.AccountID = account
		if s, ok := req["since"].(map[string]any); ok {
			d, _ := hex.DecodeString(s["digest"].(string))
			sreq.Since = &Since{Epoch: vnum(t, s["epoch"]), Seq: vnum(t, s["seq"]), Digest: d}
		}
		for _, k := range req["keys"].([]any) {
			m := k.(map[string]any)
			sreq.Keys = append(sreq.Keys, storage.RecordKey{Entity: m["entity"].(string), EntityID: m["id"].(string), FieldGroup: m["field_group"].(string)})
		}
		keys := vectorKeys(t, server["keys"])
		var items []any
		var delta bool
		if err := h.store.Read(h.ctx, func(r *storage.ReadTx) error {
			acct := r.Account(account)
			st, err := stateFor(acct, keys[0], sreq, head, vnum(t, stampBody["time"]))
			if err != nil {
				return err
			}
			delta = st.delta
			var evidence []map[string]any
			for _, e := range server["evidence"].([]any) {
				evidence = append(evidence, e.(map[string]any))
			}
			return emitState(stateEvidence{accountState{acct}, evidence}, st, func(item map[string]any) error {
				items = append(items, decoded(item))
				return nil
			})
		}); err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
		if delta != exp["delta"].(bool) {
			t.Errorf("case %d (%s): delta %v, want %v", i, c["description"], delta, exp["delta"])
		}
		want := exp["items"].([]any)
		if len(items) != len(want) {
			t.Errorf("case %d (%s): %d items, want %d", i, c["description"], len(items), len(want))
		}
		for j := range min(len(items), len(want)) {
			if !bytes.Equal(canon(items[j]), canon(want[j])) {
				t.Errorf("case %d (%s): item %d\n got %s\nwant %s", i, c["description"], j, canon(items[j]), canon(want[j]))
				break
			}
		}
		digest := contract.GenesisDigest
		for _, it := range items {
			var err error
			if digest, err = contract.ChainDigest(digest, canon(it)); err != nil {
				t.Fatal(err)
			}
		}
		m := exp["manifest"].(map[string]any)
		if hex.EncodeToString(digest) != m["snapshot_digest"] || int64(len(items)) != vnum(t, m["item_count"]) {
			t.Errorf("case %d (%s): the manifest differs", i, c["description"])
		}
	}
	if ran == 0 {
		t.Fatal("no state snapshot case ran")
	}
}

// seedStateCase writes the account a state snapshot case describes, row by
// row: its log from the floor (and the commit before it, whose header the
// commit index keeps too from F on, as compaction's log step leaves it),
// its commit index below, its compaction state (log floor, F and horizon), its records and
// the change position of each key (the later of its record's and its
// removal's), its frontier and queue keys. It returns the
// head.
func seedStateCase(t *testing.T, h *harness, account string, server map[string]any) storage.Head {
	t.Helper()
	db := h.db()
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(h.ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	floor := server["floor"].(map[string]any)
	logID := floor["sync_stamp"].(map[string]any)["log_id"].(string)
	hd := server["head"].(map[string]any)
	headDigest, _ := hex.DecodeString(hd["digest"].(string))
	head := storage.Head{LogID: logID, Epoch: vnum(t, hd["epoch"]), Seq: vnum(t, hd["seq"]), Digest: headDigest}
	exec(`INSERT INTO accounts (account_id, namespace, state, created_at) VALUES (?, ?, 'active', 0)`, account, randomID())
	exec(`INSERT INTO account_logs (account_id, log_id, epoch, head_seq, head_digest, changes_from) VALUES (?, ?, ?, ?, ?, ?)`, account, logID,
		head.Epoch, head.Seq, headDigest, vnum(t, server["changes_from"]))
	logFloor := vnum(t, server["log_floor_seq"])
	f := server["f"].([]any)
	var floorDigest []byte
	for _, x := range server["chain"].([]any) {
		c := x.(map[string]any)
		seq, epoch := vnum(t, c["seq"]), vnum(t, c["epoch"])
		d, _ := hex.DecodeString(c["digest"].(string))
		switch {
		case seq == logFloor-1:
			floorDigest = d
			if seq >= vnum(t, f[1]) {
				exec(`INSERT INTO commit_index (account_id, seq, epoch, digest, committed_at) VALUES (?, ?, ?, ?, 0)`, account, seq, epoch, d)
			}
		case seq >= logFloor:
			exec(`INSERT INTO log_commits (account_id, seq, epoch, digest, commit_json, committed_at) VALUES (?, ?, ?, ?, CAST('{}' AS BLOB), 0)`, account, seq, epoch, d)
		default:
			exec(`INSERT INTO commit_index (account_id, seq, epoch, digest, committed_at) VALUES (?, ?, ?, ?, 0)`, account, seq, epoch, d)
		}
	}
	exec(`INSERT INTO compaction_state (account_id, horizon, floor_seq, floor_digest, f_epoch, f_seq, first_at) VALUES (?, ?, ?, ?, ?, ?, 0)`, account,
		vnum(t, floor["horizon"]), logFloor, floorDigest, vnum(t, f[0]), vnum(t, f[1]))
	changes := map[[3]string]int64{}
	for _, x := range server["records"].([]any) {
		r := x.(map[string]any)
		exec(`INSERT INTO records (account_id, entity, entity_id, field_group, value, provenance) VALUES (?, ?, ?, ?, ?, ?)`, account,
			r["entity"], r["id"], r["field_group"], string(canon(r["value"])), string(canon(r["provenance"])))
		k := [3]string{r["entity"].(string), r["id"].(string), r["field_group"].(string)}
		changes[k] = max(changes[k], vnum(t, r["changed_seq"]))
	}
	for _, x := range server["removals"].([]any) {
		r := x.(map[string]any)
		k := [3]string{r["entity"].(string), r["id"].(string), r["field_group"].(string)}
		changes[k] = max(changes[k], vnum(t, r["seq"]))
	}
	for k, seq := range changes {
		exec(`INSERT INTO record_changes (account_id, entity, entity_id, field_group, seq) VALUES (?, ?, ?, ?, ?)`, account, k[0], k[1], k[2], seq)
	}
	frontier := server["frontier"].([]any)
	ids := make([]string, len(frontier))
	for i, x := range frontier {
		ids[i] = x.(string)
	}
	slices.Sort(ids)
	for _, id := range ids {
		exec(`INSERT INTO causal_frontier (account_id, node_id) VALUES (?, ?)`, account, id)
	}
	for _, x := range server["queue_keys"].([]any) {
		q := x.(map[string]any)
		rank := q["rank"].([]any)
		exec(`INSERT INTO queue_keys (account_id, scope, queue_key, position_id, node_id, epoch, seq, idx) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, account,
			EpisodeScope(q["generation_id"].(string), q["episode_id"].(string)), q["key"], q["position_id"], q["layout"], vnum(t, rank[0]),
			vnum(t, rank[1]), vnum(t, rank[2]))
	}
	return head
}

// TestRecoveryForkVectors runs contract/vectors/recovery_fork.json: each
// case's chain is a recovery snapshot request's, answered by the server's
// own first answer (prefixOf: the cursor, the fork or a full snapshot) on
// the account the case describes; the catch-up it names (a delta from the
// cursor, a delta from the fork with the device's keys, or a full
// snapshot), applied over the device's records, gives the server's
// records.
func TestRecoveryForkVectors(t *testing.T) {
	for i, c := range loadVector(t, "recovery_fork.json") {
		server := c["server"].(map[string]any)
		exp := c["expected"].(map[string]any)
		h := newHarness(t)
		h.noRebuild = "the account is seeded row by row as the case describes it"
		stampBody := server["floor"].(map[string]any)["sync_stamp"].(map[string]any)
		account := stampBody["account_id"].(string)
		head := seedStateCase(t, h, account, server)
		var chain []ChainCommit
		for _, x := range exp["chain"].([]any) {
			m := x.(map[string]any)
			d, _ := hex.DecodeString(m["digest"].(string))
			chain = append(chain, ChainCommit{Seq: vnum(t, m["seq"]), Digest: d})
		}
		cursor := contract.Cursor{LogID: head.LogID, Seq: chain[0].Seq, Digest: chain[0].Digest}
		var answer string
		var fork Fork
		if err := h.store.Write(h.ctx, func(tx *storage.WriteTx) error {
			var err error
			answer, fork, err = prefixOf(tx.Account(account), head, cursor, chain, Version2)
			return err
		}); err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
		if answer != exp["answer"] {
			t.Errorf("case %d (%s): answer %s, want %s", i, c["description"], answer, exp["answer"])
			continue
		}
		var sreq SnapshotRequest
		sreq.AccountID = account
		switch answer {
		case "fork":
			want := exp["fork"].(map[string]any)
			if fork.Epoch != vnum(t, want["epoch"]) || fork.Seq != vnum(t, want["seq"]) || hex.EncodeToString(fork.Digest) != want["digest"] {
				t.Errorf("case %d (%s): fork %d:%d, want %v", i, c["description"], fork.Epoch, fork.Seq, want)
			}
			sreq.Since = &Since{Epoch: fork.Epoch, Seq: fork.Seq, Digest: fork.Digest}
			for _, k := range exp["keys"].([]any) {
				m := k.(map[string]any)
				sreq.Keys = append(sreq.Keys, storage.RecordKey{Entity: m["entity"].(string), EntityID: m["id"].(string), FieldGroup: m["field_group"].(string)})
			}
		case "cursor":
			sreq.Since = &Since{Epoch: head.Epoch, Seq: cursor.Seq, Digest: cursor.Digest}
		}
		records := map[string]any{}
		key := func(m map[string]any) string {
			return m["entity"].(string) + "\x00" + m["id"].(string) + "\x00" + m["field_group"].(string)
		}
		if answer != "full" {
			for _, x := range c["device"].(map[string]any)["records"].([]any) {
				records[key(x.(map[string]any))] = decoded(x)
			}
		}
		if answer == "cursor" {
			// The cursor's commit is the server's: its epoch is the chain's.
			for _, x := range server["chain"].([]any) {
				if m := x.(map[string]any); vnum(t, m["seq"]) == cursor.Seq {
					sreq.Since.Epoch = vnum(t, m["epoch"])
				}
			}
		}
		if err := h.store.Read(h.ctx, func(r *storage.ReadTx) error {
			acct := r.Account(account)
			st, err := stateFor(acct, vectorKeys(t, server["keys"])[0], sreq, head, vnum(t, stampBody["time"]))
			if err != nil {
				return err
			}
			if st.delta != (answer != "full") {
				t.Errorf("case %d (%s): delta %v for the answer %s", i, c["description"], st.delta, answer)
			}
			return emitState(accountState{acct}, st, func(item map[string]any) error {
				if rec, ok := item["record"].(map[string]any); ok {
					records[key(rec)] = decoded(rec)
				} else if rm, ok := item["record_removed"].(map[string]any); ok {
					delete(records, key(rm))
				}
				return nil
			})
		}); err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
		want := map[string]any{}
		for _, x := range exp["records_after"].([]any) {
			want[key(x.(map[string]any))] = decoded(x)
		}
		if len(records) != len(want) {
			t.Errorf("case %d (%s): %d records after the catch-up, want %d", i, c["description"], len(records), len(want))
		}
		for k, w := range want {
			if !bytes.Equal(canon(records[k]), canon(w)) {
				t.Errorf("case %d (%s): record %q\n got %s\nwant %s", i, c["description"], k, canon(records[k]), canon(w))
				break
			}
		}
	}
}
