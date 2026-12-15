package ops

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// stateBytes are a state snapshot's sizes by item kind, plain and
// gzip-compressed as pages travel.
type stateBytes struct {
	items, records, frontier, evidence, plain, gzipped int
	took                                               time.Duration
	delta                                              bool
}

// fetchState asks for a protocol-2 state snapshot at the account's head,
// waits for its job when it answers 202 and fetches every page; it returns
// the items and their sizes.
func fetchState(t *testing.T, svc *protocol.Service, account, install string, acked int64, since *protocol.Since) ([]map[string]any, stateBytes) {
	t.Helper()
	ctx := context.Background()
	req := protocol.SnapshotRequest{AccountID: account, Mode: "state", InstallID: install, AckedInstallSeq: acked, Protocol: protocol.Version2,
		Since: since}
	h, err := svc.Store.Head(ctx, account)
	if err != nil {
		t.Fatal(err)
	}
	head, err := contract.Cursor{LogID: h.LogID, Epoch: h.Epoch, Seq: h.Seq, Digest: h.Digest}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	var page *protocol.SnapshotResponse
	for tries := 0; ; tries++ {
		if tries == 6 {
			t.Fatalf("no state snapshot at the head %s", head)
		}
		page, err = svc.Snapshot(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if page.Building != nil {
			// A view not built yet answers 202 at once.
			if took := time.Since(start); tries == 0 && took > time.Second {
				t.Errorf("the 202 took %v", took)
			}
			svc.Views.Wait()
			continue
		}
		// A finished job's result goes to the request that comes back for
		// it, also once the head has moved: a snapshot at an earlier head,
		// which a device applies and pulls forward from. The comparisons
		// here want the head's own.
		if page.Head == head {
			break
		}
	}
	var out stateBytes
	out.took = time.Since(start)
	var items []map[string]any
	var all bytes.Buffer
	for {
		body, err := page.Body()
		if err != nil {
			t.Fatal(err)
		}
		all.Write(body)
		for _, it := range page.Items {
			raw, _ := json.Marshal(it)
			var m map[string]any
			if err := json.Unmarshal(raw, &m); err != nil {
				t.Fatal(err)
			}
			items = append(items, m)
			out.items++
			switch {
			case bytes.HasPrefix(raw, []byte(`{"record"`)):
				out.records += len(raw)
			case bytes.HasPrefix(raw, []byte(`{"record_removed"`)):
				out.records += len(raw)
				out.delta = true
			case bytes.HasPrefix(raw, []byte(`{"frontier"`)):
				out.frontier += len(raw)
			case bytes.HasPrefix(raw, []byte(`{"accepted"`)), bytes.HasPrefix(raw, []byte(`{"decision"`)):
				out.evidence += len(raw)
			}
		}
		if !page.HasMore {
			break
		}
		req.Page = page.Next
		if page, err = svc.Snapshot(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	out.plain = all.Len()
	var z bytes.Buffer
	zw := gzip.NewWriter(&z)
	zw.Write(all.Bytes())
	zw.Close()
	out.gzipped = z.Len()
	return items, out
}

// applyRecords applies a snapshot's record items over a device's records.
func applyRecords(over map[string]string, items []map[string]any) map[string]string {
	out := map[string]string{}
	for k, v := range over {
		out[k] = v
	}
	for _, it := range items {
		if r, ok := it["record"].(map[string]any); ok {
			b, _ := json.Marshal(r)
			out[r["entity"].(string)+"/"+r["id"].(string)+"/"+r["field_group"].(string)] = string(b)
		}
		if r, ok := it["record_removed"].(map[string]any); ok {
			delete(out, r["entity"].(string)+"/"+r["id"].(string)+"/"+r["field_group"].(string))
		}
	}
	return out
}

func countKind(items []map[string]any, kind string) int {
	n := 0
	for _, it := range items {
		if _, ok := it[kind]; ok {
			n++
		}
	}
	return n
}

// TestDeltaSnapshotEqualsFull: a state snapshot from a commit the device
// holds carries only the records changed after it, and applied over the
// device's records gives exactly the full snapshot's, across a rebuild that
// writes every record again; its frontier and queue keys are the full
// snapshot's (PROTOCOL §17.11).
func TestDeltaSnapshotEqualsFull(t *testing.T) {
	l := newLibraryOf(t, 1, 30)
	l.noRebuild = ""
	install := l.a.inst.InstallID
	at := l.head()
	before, _ := fetchState(t, l.svc, l.account, install, l.a.seq, nil)
	device := applyRecords(nil, before)
	l.clock += minute
	l.push(l.a, l.lfact(l.a, "episode.mark_unplayed", l.all[0], map[string]any{}))
	l.clock += minute
	l.push(l.a, l.lfact(l.a, "favorite.set", l.all[1], map[string]any{"on": true}))
	if _, err := l.svc.Rebuild(context.Background(), l.account); err != nil {
		t.Fatal(err)
	}
	l.clock += minute
	l.push(l.a, l.lfact(l.a, "episode.mark_played", l.all[29], map[string]any{"reset_position": false}))
	delta, _ := fetchState(t, l.svc, l.account, install, l.a.seq, &protocol.Since{Epoch: at.Epoch, Seq: at.Seq, Digest: at.Digest})
	full, _ := fetchState(t, l.svc, l.account, install, l.a.seq, nil)
	if n, all := countKind(delta, "record"), countKind(full, "record"); n == 0 || n >= all/2 {
		t.Errorf("the delta carries %d of the account's %d records", n, all)
	}
	got, want := applyRecords(device, delta), applyRecords(nil, full)
	if len(got) != len(want) {
		t.Errorf("the delta applied over the device's records: %d records, the full snapshot %d", len(got), len(want))
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("record %s: %s after the delta, %s in the full snapshot", k, got[k], v)
		}
	}
	for _, kind := range []string{"frontier", "queue_key"} {
		var a, b []string
		for _, it := range delta {
			if v, ok := it[kind]; ok {
				raw, _ := json.Marshal(v)
				a = append(a, string(raw))
			}
		}
		for _, it := range full {
			if v, ok := it[kind]; ok {
				raw, _ := json.Marshal(v)
				b = append(b, string(raw))
			}
		}
		if strings.Join(a, ",") != strings.Join(b, ",") {
			t.Errorf("the delta's %s items differ from the full snapshot's", kind)
		}
	}
}

// TestStateSnapshotAtScale (PROTOCOL §17.11, §17.20; NTP_STATE_SCALE_PODS
// podcasts of 2,000 episodes, default 2; 13 is the household's 26k, 50 the
// supported top end): a full state snapshot is a job whose first request
// answers at once, and costs time linear in the records plus the evidence
// window; a reconnection a week behind (a delta), and a reconnect pull at
// the head, cost what changed. It logs the bytes by kind, plain and
// gzipped, and the job's time.
func TestStateSnapshotAtScale(t *testing.T) {
	if testing.Short() || raceEnabled {
		t.Skip("load test (make check runs it without the race detector)")
	}
	pods := 2
	if s := os.Getenv("NTP_STATE_SCALE_PODS"); s != "" {
		pods, _ = strconv.Atoi(s)
	}
	l := newLibrary(t, pods)
	ctx := context.Background()
	install := l.a.inst.InstallID
	var records int64
	if err := l.svc.Store.Read(ctx, func(r *storage.ReadTx) error {
		var err error
		records, err = r.Account(l.account).RecordCount()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	_, full := fetchState(t, l.svc, l.account, install, l.a.seq, nil)
	t.Logf("%d episodes, %d records: full state snapshot %d items, records %.1f MB, frontier %d B, evidence %.1f MB; %.1f MB plain, %.1f MB gzipped; job %v",
		pods*2000, records, full.items, mb(full.records), full.frontier, mb(full.evidence), mb(full.plain), mb(full.gzipped), full.took.Round(time.Millisecond))
	// Linear in the records plus the evidence: at most 0.5 ms per item.
	if limit := time.Duration(full.items) * 500 * time.Microsecond; full.took > limit+2*time.Second {
		t.Errorf("the full snapshot's job took %v for %d items (limit %v)", full.took, full.items, limit+2*time.Second)
	}

	// A week of a household's changes: 70 episodes marked played.
	week := l.head()
	for i := range 70 {
		l.clock += 120 * minute
		l.push(l.a, l.lfact(l.a, "episode.mark_played", l.all[i*13%len(l.all)], map[string]any{"reset_position": false}))
	}
	_, delta := fetchState(t, l.svc, l.account, install, l.a.seq, &protocol.Since{Epoch: week.Epoch, Seq: week.Seq, Digest: week.Digest})
	t.Logf("a week behind: delta of %d items, %.1f KB plain, %.1f KB gzipped; job %v", delta.items, kb(delta.plain), kb(delta.gzipped),
		delta.took.Round(time.Millisecond))
	if delta.items >= full.items/10 {
		t.Errorf("the delta a week behind has %d items of the full snapshot's %d", delta.items, full.items)
	}

	// A reconnect pull at the head: the stamp and floor alone.
	head := l.head()
	pulled, err := l.svc.Pull(ctx, protocol.PullRequest{AccountID: l.account, Cursor: head, InstallID: install, AckedInstallSeq: l.a.seq,
		Protocol: protocol.Version2, Reconnect: true})
	if err != nil {
		t.Fatal(err)
	}
	body, _ := pulled.Body()
	t.Logf("a reconnect pull at the head: %d B", len(body))
	if len(pulled.Items) != 0 || pulled.SyncStamp == nil {
		t.Errorf("the reconnect pull at the head carried %d items, stamp %v", len(pulled.Items), pulled.SyncStamp)
	}
}

func mb(n int) float64 { return float64(n) / 1e6 }
func kb(n int) float64 { return float64(n) / 1e3 }
