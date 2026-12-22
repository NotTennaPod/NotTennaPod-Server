package ops

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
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
	l := newLibrary(t, 1, 30)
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
