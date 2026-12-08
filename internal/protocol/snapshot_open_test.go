package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
)

// PROTOCOL §6.11, §6.7: a recovery's opening request builds no snapshot
// view, and a view that takes long to build answers server_busy in time and
// serves its repeat.

// snapshotItems pages a snapshot through to its end from first and returns
// every item's bytes.
func snapshotItems(t *testing.T, h *harness, req SnapshotRequest, first *SnapshotResponse) []string {
	t.Helper()
	var items []string
	resp := first
	for {
		for _, it := range resp.Items {
			b, err := json.Marshal(it)
			if err != nil {
				t.Fatal(err)
			}
			items = append(items, string(b))
		}
		if !resp.HasMore {
			return items
		}
		next := req
		next.Page, next.Cursor = resp.Next, nil
		var err error
		if resp, err = h.svc.Snapshot(h.ctx, next); err != nil {
			t.Fatal(err)
		}
	}
}

func TestARecoveryOpeningBuildsNoView(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cursor bool // the request carries a cursor the log does not hold
		limit  int
	}{
		{"a phone's opening (limit 1)", true, 1},
		{"a browser's opening (no cursor)", false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			defer h.svc.Views.Wait()
			in := h.addInstall()
			h.fill(in, 5)
			req := SnapshotRequest{AccountID: h.account, Mode: "recovery", RecoveryID: randomID(), InstallID: in, Limit: tc.limit}
			if tc.cursor {
				c := h.headAt(1)
				c.Digest = bytes.Repeat([]byte{9}, 32) // a commit the restored log does not hold
				req.Cursor = &c
			}
			open, err := h.svc.Snapshot(h.ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			head, _ := h.head().Encode()
			if open.Prefix || open.Head != head || len(open.Items) != 0 || !open.HasMore || open.Next == "" {
				t.Fatalf("the opening answer %+v, head %s", open, head)
			}
			if n := len(viewFiles(t, h, "*.jsonl")); n != 0 {
				t.Fatalf("the opening built %d views", n)
			}
			// Its next page starts the snapshot, which is the account's whole
			// snapshot: the same items as a snapshot asked for whole.
			got := snapshotItems(t, h, req, open)
			if n := len(viewFiles(t, h, "*.jsonl")); n != 1 {
				t.Fatalf("%d views after the snapshot was read", n)
			}
			whole := SnapshotRequest{AccountID: h.account, Mode: "recovery", RecoveryID: req.RecoveryID, InstallID: in}
			c := h.headAt(1)
			c.Digest = bytes.Repeat([]byte{9}, 32)
			whole.Cursor = &c
			first, err := h.svc.Snapshot(h.ctx, whole)
			if err != nil {
				t.Fatal(err)
			}
			want := snapshotItems(t, h, whole, first)
			if len(got) == 0 || len(got) != len(want) {
				t.Fatalf("%d items through the opening, %d asked for whole", len(got), len(want))
			}
			for i := range got {
				if got[i] != want[i] {
					t.Fatalf("item %d differs:\n%s\n%s", i, got[i], want[i])
				}
			}
		})
	}
}

// A view whose build outlasts the wait is answered server_busy with
// retry_after; the build goes on, and the repeat is served from it without a
// second build.
func TestASlowViewIsAnsweredBusyAndServesItsRepeat(t *testing.T) {
	h := newHarness(t)
	defer h.svc.Views.Wait()
	in := h.addInstall()
	h.fill(in, 3)
	release := make(chan struct{})
	var builds atomic.Int32
	h.svc.Views.SetViewWaitForTest(300*time.Millisecond, func() {
		builds.Add(1)
		<-release
	})
	req := SnapshotRequest{AccountID: h.account, Mode: "attach", InstallID: in}
	answered := make(chan error, 1)
	go func() {
		_, err := h.svc.Snapshot(h.ctx, req)
		answered <- err
	}()
	var err error
	select {
	case err = <-answered:
	case <-time.After(300*time.Millisecond + 4*time.Second):
		close(release)
		<-answered
		t.Fatal("a request whose view was still being built was not answered within the wait")
	}
	var pe *Error
	if !errors.As(err, &pe) || pe.Code != "server_busy" || pe.RetryAfter < 10*time.Second || pe.RetryAfter > 30*time.Second {
		t.Fatalf("a slow build answered %v", err)
	}
	// A repeat while it still builds waits for the same build.
	if _, err := h.svc.Snapshot(h.ctx, req); protoCode(err) != "server_busy" {
		t.Fatalf("the repeat while building: %v", err)
	}
	close(release)
	h.svc.Views.Wait()
	resp, err := h.svc.Snapshot(h.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Items) == 0 || builds.Load() != 1 || len(viewFiles(t, h, "*.jsonl")) != 1 {
		t.Fatalf("%d items, %d builds, %d views", len(resp.Items), builds.Load(), len(viewFiles(t, h, "*.jsonl")))
	}
	head, _ := h.head().Encode()
	if c, err := contract.DecodeCursor(resp.Head); err != nil || resp.Head != head {
		t.Fatalf("served head %v %v, want %s", c, err, head)
	}
}
