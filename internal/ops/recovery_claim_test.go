package ops

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// While a staged derivation of the account, or its replay base's daily
// advance, holds the account's rebuild claim, a recovering device's
// requests that join nothing are answered at once (PROTOCOL §17.14):
// another device opening its recovery, an inventory, a repeat upload, a
// framed part that does not complete its fact, and finish. An upload that
// would join something is answered server_busy at once, and joins when it
// is sent again.
func TestRequestsThatJoinNothingAnsweredWhileTheAccountDerives(t *testing.T) {
	s := newStagedDay(t)
	ctx := context.Background()
	stop, err := s.svc.StartRecoveryJobs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	hash := bytes.Repeat([]byte{0x5a}, 32)
	if err := s.svc.Store.Write(ctx, func(tx *storage.WriteTx) error {
		return tx.Account(s.account).InsertCredential(hash, "device", s.a.inst.InstallID, nil)
	}); err != nil {
		t.Fatal(err)
	}
	cred := protocol.StoredCredential{Hash: hash, Kind: "device"}
	mine := own(s.lost, s.a)
	if len(mine) != 2 {
		t.Fatalf("%d lost entries of A", len(mine))
	}
	upload := func(final bool, entries ...protocol.RecoveryEntry) (string, error) {
		resp, err := s.svc.SubmitRecoveryUpload(ctx, protocol.RecoveryUploadRequest{AccountID: s.account, InstallID: s.a.inst.InstallID,
			RecoveryID: s.r.id, Entries: entries, Protocol: protocol.Version2, Final: final}, protocol.AuthorizeStoredCredential(s.svc.Now, cred), cred)
		if err != nil {
			return "", err
		}
		return resp.Results[0].Status, nil
	}
	expect := func(want string, entries ...protocol.RecoveryEntry) func() error {
		return func() error {
			got, err := upload(false, entries...)
			if err == nil && got != want {
				err = fmt.Errorf("answered %s, want %s", got, want)
			}
			return err
		}
	}
	part := frameEntry(t, mine[1], 64)[0]
	// answered runs each request while held holds the claim: each must be
	// answered, and within seconds (one waiting for the claim never is).
	type request struct {
		name string
		call func() error
	}
	answered := func(held string, requests ...request) {
		for _, r := range requests {
			done := make(chan error, 1)
			go func() { done <- r.call() }()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("%s while %s: %v", r.name, held, err)
				}
			case <-time.After(10 * time.Second):
				t.Errorf("%s while %s: not answered within 10 s", r.name, held)
			}
		}
	}
	joinNothing := []request{
		{"another device opening its recovery", func() error {
			_, err := s.svc.Snapshot(ctx, protocol.SnapshotRequest{AccountID: s.account, Mode: "recovery", RecoveryID: newID(),
				InstallID: s.b.inst.InstallID, Protocol: protocol.Version2})
			return err
		}},
		{"an inventory", func() error {
			_, err := s.svc.RecoveryInventory(ctx, s.account, s.a.inst.InstallID, s.r.id, []protocol.InventoryEntry{inventoryOf(mine[0])},
				s.r.authorize, protocol.Version2)
			return err
		}},
		{"a repeat upload", expect("known", mine[0])},
		{"a part that does not complete its fact", expect("part_stored", part)},
		{"finish", func() error {
			_, err := s.svc.RecoveryFinish(ctx, s.account, s.a.inst.InstallID, s.r.id, false, s.r.authorize, protocol.Version2)
			return err
		}},
	}
	busyAtOnce := request{"an upload that joins", func() error {
		_, err := upload(false, mine[1])
		if pe := (*protocol.Error)(nil); !errors.As(err, &pe) || pe.Code != "server_busy" || pe.RetryAfter <= 0 {
			return fmt.Errorf("answered %v, want server_busy with a retry", err)
		}
		return nil
	}}

	// A's first lost change derives staged; the requests come while its
	// derivation is about to publish.
	ran := false
	withDerivationHooks(t, &protocol.DerivationHooks{BeforePublish: func(attempt int) error {
		if attempt == 1 && !ran {
			ran = true
			answered("a staged derivation runs", append(joinNothing, busyAtOnce)...)
		}
		return nil
	}})
	if st := statuses(s.r.upload(t, mine[:1])); st["joined"] != 1 {
		t.Fatalf("A's first lost change: %v", st)
	}
	protocol.SetDerivationHooksForTest(nil)
	if !ran {
		t.Fatal("no staged derivation ran")
	}
	if got, err := upload(true, mine[1]); err != nil || got != "joined" {
		t.Fatalf("the upload sent again after the derivation: %s %v", got, err)
	}
	waitFor(t, func() bool {
		pending, err := s.svc.DerivationPending(ctx, s.account)
		return err == nil && !pending && s.jobRows(t) == 0 && !s.svc.Rebuilding(s.account)
	})

	// The daily advance of the replay base, paused while it replays.
	ran = false
	protocol.SetBaseFaultForTest(func(point string) error {
		if point == "replaying" && !ran {
			ran = true
			// (A's lost changes are all joined: no part is left to frame.)
			answered("the replay base advances", joinNothing[0], joinNothing[1], joinNothing[2], joinNothing[4])
		}
		return nil
	})
	t.Cleanup(func() { protocol.SetBaseFaultForTest(nil) })
	s.advanceBaseIgnoringFreeze(t, s.headRevision())
	protocol.SetBaseFaultForTest(nil)
	if !ran {
		t.Fatal("the base did not advance")
	}
	s.fullDerivationAgrees(t, "after the recovery")
}
