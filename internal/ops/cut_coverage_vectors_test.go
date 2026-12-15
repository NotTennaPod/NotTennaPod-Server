package ops

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// TestCutCoverageVectors runs contract/vectors/cut_coverage.json's server
// side (docs/CONTRACT.md): the case's arrivals are replayed, and right
// after the arrival each phone event names, the phone's pull (from its last
// one, with the floor it last applied as pruned_through, the server's
// recovery floor the event's) or its state snapshot (with F the event's)
// is served: the cut coverage answers it carries equal the event's
// (PROTOCOL §17.12).
func TestCutCoverageVectors(t *testing.T) {
	data, err := os.ReadFile("../../contract/vectors/cut_coverage.json")
	if err != nil {
		t.Fatal(err)
	}
	v, err := contract.DecodeJSON(data)
	if err != nil {
		t.Fatal(err)
	}
	for i, raw := range v.(map[string]any)["cases"].([]any) {
		c := raw.(map[string]any)
		t.Run(itoa(i), func(t *testing.T) {
			events := c["phone"].([]any)
			next, served := 0, 0
			var last int64
			var pruned *[2]int64
			install := "c0c0c0c0-0000-4000-8000-00000000c0c0"
			serve := func(arrival int, svc *protocol.Service, account string, now int64) {
				ctx := context.Background()
				for ; next < len(events); next++ {
					ev := events[next].(map[string]any)
					if _, ok := ev["pending"]; ok {
						continue
					}
					body, isPull := ev["pull"].(map[string]any)
					if !isPull {
						body = ev["snapshot"].(map[string]any)
					}
					seq, _ := integer(body["seq"])
					if seq != int64(arrival+1) {
						return
					}
					if err := svc.Store.Write(ctx, func(tx *storage.WriteTx) error {
						acct := tx.Account(account)
						if _, err := acct.Installation(install); err == nil {
							return nil
						}
						return acct.InsertInstallation(storage.Installation{InstallID: install, InstanceNonce: install, Name: "phone", Platform: "ios",
							AppVersion: "1", Capabilities: `["favorites","history","inbox","queue","statistics"]`})
					}); err != nil {
						t.Fatal(err)
					}
					// The server's recovery floor for this answer: the pull's
					// floor, or the snapshot's F.
					floor, hasFloor := integer(body["floor"])
					if !isPull {
						floor, hasFloor = integer(body["f"])
					}
					setFloor(t, svc.Store, account, floor, hasFloor)
					var got []any
					if isPull {
						got = pullCuts(t, svc, account, install, last, pruned)
					} else {
						got = snapshotCuts(t, svc, account, install)
					}
					setFloor(t, svc.Store, account, 0, false)
					want := body["cut_coverage"].([]any)
					if !bytes.Equal(canonical(t, got), canonical(t, want)) {
						t.Errorf("event %d (seq %d): served\n%s\nwant\n%s", next, seq, canonical(t, got), canonical(t, want))
					}
					if hasFloor {
						f := [2]int64{1, floor}
						if pruned == nil || !isPull || f[1] > pruned[1] {
							pruned = &f
						}
					}
					last = seq
					served++
				}
			}
			runRuleCaseWith(t, c, &ruleHooks{afterArrival: serve, arrivalsOnly: true})
			if next != len(events) || served == 0 {
				t.Errorf("served %d events of %d", next, len(events))
			}
		})
	}
}

func canonical(t *testing.T, v any) []byte {
	t.Helper()
	b, err := contract.Canonical(normalizeJSON(v))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// setFloor gives the account the recovery floor (1, seq) a compacted
// account has, or none.
func setFloor(t *testing.T, store *storage.Store, account string, seq int64, has bool) {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(store.Dir(), "nottennapod.db")+"?_pragma=busy_timeout(10000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`DELETE FROM compaction_state WHERE account_id = ?`, account); err != nil {
		t.Fatal(err)
	}
	if has {
		if _, err := db.Exec(`INSERT INTO compaction_state (account_id, horizon, f_epoch, f_seq, first_at) VALUES (?, 1, 1, ?, 0)`, account, seq); err != nil {
			t.Fatal(err)
		}
	}
}

// pullCuts pulls (protocol 2) every page from seq from to the head and
// returns the cut coverage answers served.
func pullCuts(t *testing.T, svc *protocol.Service, account, install string, from int64, pruned *[2]int64) []any {
	t.Helper()
	ctx := context.Background()
	cursor := contract.Cursor{Epoch: 1, Seq: from}
	if err := svc.Store.Read(ctx, func(r *storage.ReadTx) error {
		acct := r.Account(account)
		h, err := acct.Head()
		if err != nil {
			return err
		}
		cursor.LogID = h.LogID
		cursor.Digest, err = acct.CommitDigest(from)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	req := protocol.PullRequest{AccountID: account, Cursor: cursor, InstallID: install, Protocol: protocol.Version2, PrunedThrough: pruned,
		Limit: protocol.DefaultPageCommits}
	got := []any{}
	for {
		page, err := svc.Pull(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		for _, it := range page.Items {
			if m, ok := it.(map[string]any); ok && m["cut_coverage"] != nil {
				got = append(got, m["cut_coverage"])
			}
		}
		if !page.HasMore {
			return got
		}
		req.Page = page.Next
	}
}

// snapshotCuts serves a full state snapshot (protocol 2) and returns the
// cut coverage answers it carries.
func snapshotCuts(t *testing.T, svc *protocol.Service, account, install string) []any {
	t.Helper()
	ctx := context.Background()
	if svc.Views == nil {
		views, err := protocol.NewViewRegistry(filepath.Join(t.TempDir(), "views"), nil)
		if err != nil {
			t.Fatal(err)
		}
		svc.Views = views
	}
	req := protocol.SnapshotRequest{AccountID: account, Mode: "state", InstallID: install, Protocol: protocol.Version2}
	got := []any{}
	for {
		page, err := svc.Snapshot(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if page.Building != nil {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		for _, it := range page.Items {
			raw, err := json.Marshal(it)
			if err != nil {
				t.Fatal(err)
			}
			item, _ := contract.DecodeJSON(raw)
			if m, ok := item.(map[string]any); ok && m["cut_coverage"] != nil {
				got = append(got, m["cut_coverage"])
			}
		}
		if !page.HasMore {
			return got
		}
		req.Page = page.Next
	}
}
