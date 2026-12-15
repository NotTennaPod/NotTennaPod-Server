package protocol

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// TestFloorGuardSubjectReads: guard (c) of PROTOCOL §17.13. A recorded read
// of a subject's effective decision refuses a joined decision of that type
// and subject that would rank before the recorded one, and a recorded read
// that there was none refuses any first decision; a later-ranked one, and
// one of another subject, join. It applies whatever the positions involved
// (all after F here).
func TestFloorGuardSubjectReads(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(ctx, filepath.Join(t.TempDir(), "data"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var account string
	if err := store.Write(ctx, func(tx *storage.WriteTx) error {
		a, err := tx.CreateAccount()
		account = a.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	const (
		recorded = "00000000-0000-4000-8000-0000000000b0"
		subject  = "00000000-0000-4000-8000-000000000051"
		unread   = "00000000-0000-4000-8000-000000000052"
	)
	target := storage.Revision{Epoch: 2, Seq: 30}
	st := storage.BaseState{LogID: "l", Namespace: "n", At: storage.Revision{Epoch: 2, Seq: 10}, Consumed: map[string]storage.Revision{},
		Reads: []storage.BaseRead{
			{Kind: "subject", Key: storage.SubjectKey("podcast.resolution", subject), Reader: subject, Value: recorded + ":00", Target: &target},
			{Kind: "subject", Key: storage.SubjectKey("podcast.alias", "alias:https://feeds.example.com/x"), Reader: subject, Value: "none"},
			{Kind: "dep", Key: unread, Reader: subject, Value: "not_reached"},
		}}
	cases := []struct {
		name string
		d    storage.DecisionRow
		want bool
	}{
		{"an earlier seq than the recorded decision", storage.DecisionRow{DecisionID: "00000000-0000-4000-8000-0000000000ff", DecisionType: "podcast.resolution", Subject: subject, Epoch: 2, Seq: 20}, true},
		{"an earlier epoch", storage.DecisionRow{DecisionID: "00000000-0000-4000-8000-0000000000ff", DecisionType: "podcast.resolution", Subject: subject, Epoch: 1, Seq: 90}, true},
		{"the same commit, a smaller ID", storage.DecisionRow{DecisionID: "00000000-0000-4000-8000-0000000000a0", DecisionType: "podcast.resolution", Subject: subject, Epoch: 2, Seq: 30}, true},
		{"the same commit, a larger ID", storage.DecisionRow{DecisionID: "00000000-0000-4000-8000-0000000000c0", DecisionType: "podcast.resolution", Subject: subject, Epoch: 2, Seq: 30}, false},
		{"a later commit", storage.DecisionRow{DecisionID: "00000000-0000-4000-8000-0000000000a0", DecisionType: "podcast.resolution", Subject: subject, Epoch: 2, Seq: 31}, false},
		{"a first decision where none was read", storage.DecisionRow{DecisionID: "00000000-0000-4000-8000-0000000000a0", DecisionType: "podcast.alias", Subject: "alias:https://feeds.example.com/x", Epoch: 3, Seq: 1}, true},
		{"another subject", storage.DecisionRow{DecisionID: "00000000-0000-4000-8000-0000000000a0", DecisionType: "podcast.resolution", Subject: unread, Epoch: 2, Seq: 11}, false},
	}
	if err := store.Write(ctx, func(tx *storage.WriteTx) error {
		acct := tx.Account(account)
		if err := acct.PutBaseState(st); err != nil {
			return err
		}
		j := &joiner{acct: acct, floor: &st}
		for _, c := range cases {
			got, err := j.changesSubjectRead(c.d)
			if err != nil {
				return err
			}
			if got != c.want {
				t.Errorf("%s: refused %v, want %v", c.name, got, c.want)
			}
		}
		// Without a base, nothing is refused.
		if got, err := (&joiner{acct: acct}).changesSubjectRead(cases[0].d); err != nil || got {
			t.Errorf("without a base: refused %v (%v)", got, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestBaseAdvanceRechecksBeforeRecording: the main file's step of an
// advance re-checks what the advance began from (PROTOCOL §17.13 step 1).
// An import published between the base file's commit and that step (an
// import takes no rebuild claim) replaced the library: the advance records
// nothing, the base file goes, and the import's library stands.
func TestBaseAdvanceRechecksBeforeRecording(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(ctx, filepath.Join(t.TempDir(), "data"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var account, namespace string
	if err := store.Write(ctx, func(tx *storage.WriteTx) error {
		a, err := tx.CreateAccount()
		account, namespace = a.ID, a.Namespace
		return err
	}); err != nil {
		t.Fatal(err)
	}
	svc := &Service{Store: store, Registry: NewRegistry(), Now: time.Now}
	const importID = "00000000-0000-4000-8000-0000000000c1"
	var imported storage.Head
	publish := func() error {
		var base storage.Head
		if err := store.Write(ctx, func(tx *storage.WriteTx) error {
			acct := tx.Account(account)
			if _, _, err := acct.ReserveImport(storage.Import{ImportID: importID, Kind: "opml", Fingerprint: "ff", Size: 10, FileName: "a.opml"}); err != nil {
				return err
			}
			if err := acct.SetImportStatus(importID, "processing", ""); err != nil {
				return err
			}
			var err error
			base, err = acct.Head()
			return err
		}); err != nil {
			return err
		}
		dir := t.TempDir()
		staging, err := storage.Open(ctx, dir)
		if err != nil {
			return err
		}
		if err := staging.Write(ctx, func(tx *storage.WriteTx) error {
			if err := tx.MirrorAccount(account, namespace, base); err != nil {
				return err
			}
			acct := tx.Account(account)
			if _, _, err := acct.AppendCommit(storage.CommitBody{Records: []any{map[string]any{"entity": "probe", "id": account, "field_group": "n",
				"value": 1, "provenance": []any{}}}}); err != nil {
				return err
			}
			imported, err = acct.Head()
			return err
		}); err != nil {
			staging.Close()
			return err
		}
		if err := staging.Close(); err != nil {
			return err
		}
		return store.PublishImport(ctx, filepath.Join(dir, "nottennapod.db"), account, importID, base, `{"imported":{}}`)
	}
	SetBaseFaultForTest(func(point string) error {
		if point == "committed" {
			return publish()
		}
		return nil
	})
	defer SetBaseFaultForTest(nil)
	if _, err := svc.AdvanceBase(ctx, account, storage.Revision{}); !errors.Is(err, ErrBaseChanged) {
		t.Fatalf("the advance across an import's publication: %v, want ErrBaseChanged", err)
	}
	if err := store.Write(ctx, func(tx *storage.WriteTx) error {
		acct := tx.Account(account)
		if _, ok, err := acct.BaseState(); err != nil || ok {
			t.Errorf("the main file records a base over the imported library (%v)", err)
		}
		if _, _, running, err := acct.BaseAdvance(); err != nil || running {
			t.Errorf("an advance is still recorded (%v)", err)
		}
		head, err := acct.Head()
		if err == nil && head.Seq != imported.Seq {
			t.Errorf("the head is %d, the import's %d", head.Seq, imported.Seq)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if store.HasBaseFile(account, imported.LogID) {
		t.Errorf("the base file is kept")
	}
}

// TestBaseAdvanceFinishesAcrossAReplaceFence: a replace's fence (PROTOCOL
// §17.16) means "wait", never "the base is stale". An advance that set its
// base file's new position before a replace fenced the account records it,
// so the base stays, and the pre-replace backup (which waits for the pair)
// holds the base at that position. A new advance waits while the fence
// holds and leaves the base as it is.
func TestBaseAdvanceFinishesAcrossAReplaceFence(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(ctx, filepath.Join(t.TempDir(), "data"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var account string
	if err := store.Write(ctx, func(tx *storage.WriteTx) error {
		a, err := tx.CreateAccount()
		account = a.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if err := store.Write(ctx, func(tx *storage.WriteTx) error {
			_, _, err := tx.Account(account).AppendCommit(storage.CommitBody{Records: []any{map[string]any{"entity": "probe", "id": account,
				"field_group": "n", "value": i, "provenance": []any{}}}})
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	svc := &Service{Store: store, Registry: NewRegistry(), Now: time.Now}
	if _, err := svc.AdvanceBase(ctx, account, storage.Revision{Epoch: 1, Seq: 1}); err != nil {
		t.Fatal(err)
	}
	const importID = "00000000-0000-4000-8000-0000000000c2"
	if err := store.Write(ctx, func(tx *storage.WriteTx) error {
		acct := tx.Account(account)
		if _, _, err := acct.ReserveImport(storage.Import{ImportID: importID, Kind: "opml", Fingerprint: "ff", Size: 10, FileName: "a.opml",
			Replaces: true}); err != nil {
			return err
		}
		return acct.SetImportStatus(importID, "processing", "")
	}); err != nil {
		t.Fatal(err)
	}
	SetBaseFaultForTest(func(point string) error {
		if point != "committed" {
			return nil
		}
		return store.Write(ctx, func(tx *storage.WriteTx) error {
			_, err := tx.Account(account).FenceReplace(importID)
			return err
		})
	})
	defer SetBaseFaultForTest(nil)
	if _, err := svc.AdvanceBase(ctx, account, storage.Revision{Epoch: 1, Seq: 2}); err != nil {
		t.Fatalf("the advance across the fence: %v", err)
	}
	SetBaseFaultForTest(nil)
	at := func() (storage.Revision, bool) {
		var st storage.BaseState
		var ok bool
		if err := store.Write(ctx, func(tx *storage.WriteTx) error {
			var err error
			st, ok, err = tx.Account(account).BaseState()
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return st.At, ok
	}
	if pos, ok := at(); !ok || pos != (storage.Revision{Epoch: 1, Seq: 2}) {
		t.Fatalf("the base after the advance across the fence: %v at %v", ok, pos)
	}
	var head storage.Head
	if err := store.Read(ctx, func(r *storage.ReadTx) error {
		var err error
		head, err = r.Account(account).Head()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if !store.HasBaseFile(account, head.LogID) {
		t.Fatal("the base file is gone")
	}
	// A new advance while the fence holds waits; the base stays.
	if _, err := svc.AdvanceBase(ctx, account, storage.Revision{Epoch: 1, Seq: 3}); !errors.Is(err, ErrBaseFrozen) {
		t.Fatalf("an advance behind the fence: %v, want ErrBaseFrozen", err)
	}
	if pos, ok := at(); !ok || pos != (storage.Revision{Epoch: 1, Seq: 2}) || !store.HasBaseFile(account, head.LogID) {
		t.Fatalf("the base after an advance behind the fence: %v at %v", ok, pos)
	}
	info, err := store.Backup(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range store.BackupManifests(ctx, filepath.Dir(info.Path)) {
		for _, l := range m.Libraries {
			if l.AccountID == account && (l.Base == nil || l.BasePosition == nil || *l.BasePosition != [2]int64{1, 2}) {
				t.Fatalf("the backup behind the fence holds the base %+v at %v", l.Base, l.BasePosition)
			}
		}
	}
}

// TestRecoveryEndWaitsForTheFence: a recovery's end steps (run by its
// finish) commit as the server: behind a replace's fence (PROTOCOL §17.16)
// the commit is refused (storage.ErrImportHolds, answered 503 server_busy)
// and the head stays at H_pre; the same steps commit in an account no
// import holds.
func TestRecoveryEndWaitsForTheFence(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(ctx, filepath.Join(t.TempDir(), "data"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var fenced, free string
	if err := store.Write(ctx, func(tx *storage.WriteTx) error {
		a, err := tx.CreateAccount()
		if err != nil {
			return err
		}
		b, err := tx.CreateAccount()
		fenced, free = a.ID, b.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	const importID = "00000000-0000-4000-8000-0000000000c3"
	if err := store.Write(ctx, func(tx *storage.WriteTx) error {
		acct := tx.Account(fenced)
		if _, _, err := acct.ReserveImport(storage.Import{ImportID: importID, Kind: "opml", Fingerprint: "ff", Size: 10, FileName: "a.opml",
			Replaces: true}); err != nil {
			return err
		}
		if err := acct.SetImportStatus(importID, "processing", ""); err != nil {
			return err
		}
		_, err := acct.FenceReplace(importID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	head := func(account string) int64 {
		var h storage.Head
		if err := store.Read(ctx, func(r *storage.ReadTx) error {
			var err error
			h, err = r.Account(account).Head()
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return h.Seq
	}
	// End steps that publish a record, as a provisional resolution does.
	reg := NewRegistry()
	reg.RegisterRecoveryEnd(func(c *ApplyContext, _ RecoveryEndSteps) error {
		c.Record(Record{Entity: "probe", ID: c.AccountID, FieldGroup: "n", Value: 1})
		return nil
	})
	svc := &Service{Store: store, Registry: reg, Now: time.Now}
	steps := RecoveryEndSteps{Resolutions: true, Unify: true}
	if err := svc.RecoveryEnd(ctx, free, steps); err != nil || head(free) == 0 {
		t.Fatalf("the end steps in an account no import holds: %v, head %d (they commit)", err, head(free))
	}
	if err := svc.RecoveryEnd(ctx, fenced, steps); !errors.Is(err, storage.ErrImportHolds) || head(fenced) != 0 {
		t.Fatalf("the end steps behind the fence: %v, head %d, want ErrImportHolds at H_pre", err, head(fenced))
	}
}
