package storage

// PROTOCOL §17.16 in storage: a Replace library's publication, and its undo
// by restoring the pre-replace backup with the restore command (§17.15,
// "Undoing Replace library").

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/auth"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
)

// replace replaces the account's library by an empty new one as a Replace's
// publication does, confirmed by the browser installation replacing (""
// for none): reserved, staged, fenced, backed up and published. It returns
// the pre-replace backup and the import.
func (fx *credFx) replace(account, replacing string) (string, Import) {
	fx.t.Helper()
	return replaceLibrary(fx.t, fx.s, account, replacing)
}

func replaceLibrary(t *testing.T, s *Store, account, replacing string) (string, Import) {
	t.Helper()
	ctx := context.Background()
	var im Import
	if err := s.Write(ctx, func(w *WriteTx) error {
		acct := w.Account(account)
		var err error
		if im, _, err = acct.ReserveImport(Import{ImportID: contract.NewUUID(), Kind: "opml", Fingerprint: strings.Repeat("0", 64), Size: 1,
			FileName: "feeds.opml", Replaces: true}); err != nil {
			return err
		}
		if replacing != "" {
			if err := acct.ConfirmReplace(im.ImportID, replacing); err != nil {
				return err
			}
		}
		return acct.SetImportStatus(im.ImportID, "processing", "")
	}); err != nil {
		t.Fatal(err)
	}
	serverID, err := s.ServerID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := s.ReceiptKeys(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var namespace string
	if err := s.Read(ctx, func(r *ReadTx) error {
		var err error
		namespace, err = r.Account(account).Namespace()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	staging, err := OpenStaging(ctx, dir, serverID, keys, WithClock(s.now))
	if err != nil {
		t.Fatal(err)
	}
	base := Head{LogID: im.LogID, Epoch: im.Epoch, Digest: make([]byte, 32)}
	if err := staging.Write(ctx, func(w *WriteTx) error { return w.MirrorAccount(account, namespace, base) }); err != nil {
		t.Fatal(err)
	}
	if err := staging.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(ctx, func(w *WriteTx) error {
		_, err := w.Account(account).FenceReplace(im.ImportID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	backups := t.TempDir()
	info, err := s.BackupAs(ctx, backups, func(taken time.Time) (string, error) { return BackupName(backups, taken) },
		BackupOptions{Kind: BackupPreReplace})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write(ctx, func(w *WriteTx) error {
		return w.Account(account).ReplaceBackedUp(im.ImportID, filepath.Base(info.Path))
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.PublishImport(ctx, filepath.Join(dir, databaseName), account, im.ImportID, base, "{}"); err != nil {
		t.Fatal(err)
	}
	return info.Path, im
}

// library is what of an account's library a test compares: its head and
// its commits.
func (fx *credFx) library(account string) (Head, []string) {
	fx.t.Helper()
	var head Head
	var commits []string
	if err := fx.s.Read(context.Background(), func(r *ReadTx) error {
		var err error
		if head, err = r.Account(account).Head(); err != nil {
			return err
		}
		cs, err := r.Account(account).Commits(0, head.Seq, 0)
		for _, c := range cs {
			commits = append(commits, string(c.Canonical))
		}
		return err
	}); err != nil {
		fx.t.Fatal(err)
	}
	return head, commits
}

// Publication gives the account a new, empty library under a new log_id at
// the same epoch and namespace; the earlier library, its devices' transport
// and its lineage's state go; the fence is cleared and the import records
// the library it published.
func TestReplacePublicationGivesANewLibrary(t *testing.T) {
	fx := newCredFx(t)
	a, b := fx.ids[0], fx.ids[1]
	install, _ := fx.device(a)
	fx.write(func(w *WriteTx) error {
		return w.Account(a).ConsumeSlot(SlotRow{InstallID: install, InstallSeq: 1, OpID: contract.NewUUID(), ContentHash: "h", Result: "accepted", Seq: 1})
	})
	// Change positions that began at the head, as for an account the
	// protocol-2 migration found with a library.
	fx.write(func(w *WriteTx) error {
		_, err := w.tx.ExecContext(w.ctx, `UPDATE account_logs SET changes_from = head_seq WHERE account_id = ?`, a)
		return err
	})
	before, _ := fx.library(a)
	otherHead, otherCommits := fx.library(b)
	_, im := fx.replace(a, "")
	after, commits := fx.library(a)
	if after.LogID != im.LogID || after.LogID == before.LogID || after.Epoch != before.Epoch || after.Seq != 0 || len(commits) != 0 {
		t.Fatalf("after the replace: head %+v (%d commits), before %+v, the import's library %s", after, len(commits), before, im.LogID)
	}
	for _, table := range slices.Concat(importTables, lineageTables) {
		var n int
		if err := fx.s.reader.QueryRow(`SELECT COUNT(*) FROM `+table+` WHERE account_id = ?`, a).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Errorf("%s keeps %d rows of the earlier library", table, n)
		}
	}
	var from int64
	if err := fx.s.reader.QueryRow(`SELECT changes_from FROM account_logs WHERE account_id = ?`, a).Scan(&from); err != nil || from != 0 {
		t.Errorf("the new library's change positions begin at %d, want its first commit: %v", from, err)
	}
	var consumed int64
	if err := fx.s.reader.QueryRow(`SELECT consumed_seq FROM installations WHERE install_id = ?`, install).Scan(&consumed); err != nil || consumed != 0 {
		t.Errorf("the installation's transport watermark is %d after the replace: %v", consumed, err)
	}
	got, err := func() (Import, error) {
		var got Import
		err := fx.s.Read(context.Background(), func(r *ReadTx) error {
			var err error
			got, err = r.Account(a).Import(im.ImportID)
			return err
		})
		return got, err
	}()
	if err != nil || got.Status != "published" || got.Phase != "" || got.LogID != im.LogID || got.PreHead == nil || got.PreHead.LogID != before.LogID {
		t.Fatalf("the published replace: %+v %v", got, err)
	}
	fx.write(func(w *WriteTx) error {
		if held, err := w.Account(a).ImportHolds(); err != nil || held {
			t.Errorf("the fence still holds: %v %v", held, err)
		}
		return nil
	})
	if h, c := fx.library(b); !sameHead(h, otherHead) || !slices.Equal(c, otherCommits) {
		t.Error("another account's library changed")
	}
}

// The undo (the restore command with the pre-replace backup) brings back
// the exact library the replace replaced, under its log_id at a new epoch.
func TestReplaceUndoReactivatesExactLibrary(t *testing.T) {
	fx := newCredFx(t)
	a := fx.ids[0]
	fx.commit(a)
	before, commits := fx.library(a)
	_, bundle := fx.backupAndBundle()
	backup, im := fx.replace(a, "")
	fx.restoreCommand(fx.dir, backup, bundle)
	after, got := fx.library(a)
	if after.LogID != before.LogID || after.Seq != before.Seq || after.Epoch <= before.Epoch || !slices.Equal(got, commits) {
		t.Fatalf("after the undo: head %+v with %d commits, want the library at %+v with %d", after, len(got), before, len(commits))
	}
	// The backup holds the replace as it was while fenced: the restore ends
	// it as interrupted, and nothing holds the account.
	var status string
	if err := fx.s.reader.QueryRow(`SELECT status FROM imports WHERE import_id = ?`, im.ImportID).Scan(&status); err != nil || status != "failed" {
		t.Fatalf("the restored database holds the replace as %q: %v", status, err)
	}
	fx.write(func(w *WriteTx) error {
		if held, err := w.Account(a).ImportHolds(); err != nil || held {
			t.Errorf("the replace's fence holds after the undo: %v %v", held, err)
		}
		return nil
	})
}

// earlierToken is an ntp1_ device token an earlier server issued, bound to
// a new installation of the account.
func (fx *credFx) earlierToken(account string) (install, secret string) {
	fx.t.Helper()
	install, _ = fx.installation(account, "ios")
	secret, hash := earlierCredential()
	fx.write(func(w *WriteTx) error { return w.Account(account).InsertCredential(hash, "device", install, nil) })
	return install, secret
}

func (fx *credFx) revokedAt(install string) *int64 {
	fx.t.Helper()
	var at sql.NullInt64
	if err := fx.s.reader.QueryRow(`SELECT revoked_at FROM installations WHERE install_id = ?`, install).Scan(&at); err != nil {
		fx.t.Fatal(err)
	}
	if !at.Valid {
		return nil
	}
	return &at.Int64
}

// Devices that made no request between the Replace and its undo stay signed
// in: their rows are back, their installations' Replace revocations are
// cleared. A web session from the backup whose expiry has passed is not put
// back; a sign-out or revocation for a reason of its own, before or after
// the replace, is carried. A detected restore of the pre-replace state
// (r_B < R) signs the devices in.
func TestReplaceUndoNeverSwitchedStaysSignedIn(t *testing.T) {
	for _, undo := range []string{"the restore command", "a detected restore"} {
		t.Run(undo, func(t *testing.T) {
			fx := newCredFx(t)
			a := fx.ids[0]
			// A web session issued long enough ago that its expiry has
			// passed by the undo (the restore command runs on the wall
			// clock).
			start := fx.now
			fx.now = start.Add(-WebSessionLifetime - time.Hour)
			lapsingInstall, _ := fx.installation(a, "web")
			lapsing := fx.issue(a, "web", lapsingInstall)
			fx.now = start
			phoneInstall, phone := fx.device(a)
			earlierInstall, earlier := fx.earlierToken(a)
			web, _ := fx.installation(a, "web")
			browser := fx.issue(a, "web", web)
			_, signedOut := fx.device(a)
			fx.write(func(w *WriteTx) error { return w.Account(a).DeleteCredential(auth.HashCredential(signedOut)) })
			revokedInstall, revoked := fx.device(a)
			fx.write(func(w *WriteTx) error { return w.Account(a).RevokeInstallation(revokedInstall) })
			_, bundle := fx.backupAndBundle()
			data := fx.copyDB()
			backup, im := fx.replace(a, "")
			for name, c := range map[string]string{"the phone": phone, "the earlier phone": earlier, "the browser": browser} {
				if fx.works(c) {
					t.Fatalf("%s works after the replace", name)
				}
				if cause := fx.endedCause(c); cause != "replace:"+im.ImportID {
					t.Fatalf("%s ended with %q", name, cause)
				}
			}
			// After the replace, a device signs in to the new library and
			// signs out for a reason of its own.
			_, after := fx.device(a)
			fx.write(func(w *WriteTx) error { return w.Account(a).DeleteCredential(auth.HashCredential(after)) })
			if undo == "a detected restore" {
				fx.rollBack(data)
				for name, c := range map[string]string{"the phone": phone, "the browser": browser} {
					if fx.works(c) {
						t.Errorf("a detected restore of the pre-replace state keeps %s signed in", name)
					}
				}
				return
			}
			fx.restoreCommand(fx.dir, backup, bundle)
			for name, c := range map[string]string{"the phone": phone, "the earlier phone": earlier, "the browser": browser} {
				if !fx.works(c) || !fx.held(c) {
					t.Errorf("%s does not work after the undo", name)
				}
			}
			for name, c := range map[string]string{"the lapsed session": lapsing, "the signed-out phone": signedOut, "the revoked phone": revoked,
				"the phone signed out after the replace": after} {
				if fx.held(c) || fx.works(c) {
					t.Errorf("%s is back after the undo", name)
				}
			}
			for _, i := range []string{phoneInstall, earlierInstall, web} {
				if fx.revokedAt(i) != nil {
					t.Errorf("installation %s is still revoked by the replace", i)
				}
			}
			if fx.revokedAt(revokedInstall) == nil {
				t.Error("the revocation made before the replace was cleared")
			}
		})
	}
}

// A password change, a reset, or a disable between the Replace and its
// undo: the undo puts no credential back. The never-switched phone's token,
// the switched phone's post-replace token issued before the change and the
// backup's web session are refused; a credential issued after the change
// keeps working.
func TestReplaceUndoAfterPasswordChangeSignsIn(t *testing.T) {
	for _, change := range []string{"password", "disable"} {
		t.Run(change, func(t *testing.T) {
			fx := newCredFx(t)
			a := fx.ids[0]
			_, phone := fx.device(a)
			web, _ := fx.installation(a, "web")
			browser := fx.issue(a, "web", web)
			_, bundle := fx.backupAndBundle()
			backup, _ := fx.replace(a, "")
			_, switched := fx.device(a) // signed in to the new library
			var later string
			switch change {
			case "password":
				fx.write(func(w *WriteTx) error { return w.Account(a).SetPassword("new") })
				_, later = fx.device(a)
			case "disable":
				fx.write(func(w *WriteTx) error { return w.Account(a).SetState("disabled") })
			}
			fx.restoreCommand(fx.dir, backup, bundle)
			for name, c := range map[string]string{"the never-switched phone": phone, "the switched phone": switched, "the browser": browser} {
				if fx.works(c) {
					t.Errorf("%s works after the undo", name)
				}
			}
			if later != "" && !fx.works(later) {
				t.Error("a credential issued after the password change stopped working")
			}
		})
	}
}

// The replacing browser's session from before the Replace ends as a
// re-binding (cause rebind) and stays ended after the undo; the session it
// signs in with afterwards is carried and works.
func TestReplaceUndoKeepsRebindEnded(t *testing.T) {
	fx := newCredFx(t)
	a := fx.ids[0]
	web, _ := fx.installation(a, "web")
	replacing := fx.issue(a, "web", web)
	_, bundle := fx.backupAndBundle()
	backup, _ := fx.replace(a, web)
	if cause := fx.endedCause(replacing); cause != "rebind" {
		t.Fatalf("the replacing session ended with %q, want rebind", cause)
	}
	again, _ := fx.installation(a, "web")
	signedIn := fx.issue(a, "web", again)
	fx.restoreCommand(fx.dir, backup, bundle)
	if fx.works(replacing) {
		t.Error("the replacing browser's earlier session came back")
	}
	if !fx.works(signedIn) {
		t.Error("the replacing browser's post-replace session does not work")
	}
}

// The restore command recognizes a pre-replace backup only for the replace
// that published the account's current library: after a second replace,
// the first one's backup is a plain restore and puts nothing back.
func TestReplaceUndoOnlyOfTheCurrentLibrary(t *testing.T) {
	fx := newCredFx(t)
	a := fx.ids[0]
	_, phone := fx.device(a)
	_, bundle := fx.backupAndBundle()
	first, _ := fx.replace(a, "")
	fx.replace(a, "")
	fx.restoreCommand(fx.dir, first, bundle)
	if fx.works(phone) {
		t.Fatal("restoring an earlier replace's backup put its credentials back")
	}
}

// A browser session that never registered, ended by a Replace, stays
// ended across a detected restore of a state from before it was issued
// (the journal names it as every other ending is named).
func TestReplaceEndsUnregisteredSessionsForGood(t *testing.T) {
	fx := newCredFx(t)
	a := fx.ids[0]
	data := fx.copyDB()
	unbound := fx.issue(a, "web", "")
	fx.replace(a, "")
	fx.rollBack(data)
	if fx.works(unbound) {
		t.Fatal("a session the replace ended was re-established after a detected restore")
	}
}

// The fence is the storage's (PROTOCOL §17.16): while a replace is fenced
// no commit and no held join (a staged derivation's archive entries, which
// publish later) enters the account, whoever writes; another account is
// not held.
func TestReplaceFenceHoldsCommitsAndJoins(t *testing.T) {
	fx := newCredFx(t)
	a, b := fx.ids[0], fx.ids[1]
	var im Import
	fx.write(func(w *WriteTx) error {
		acct := w.Account(a)
		var err error
		if im, _, err = acct.ReserveImport(Import{ImportID: contract.NewUUID(), Kind: "opml", Fingerprint: strings.Repeat("0", 64), Size: 1,
			FileName: "feeds.opml", Replaces: true}); err != nil {
			return err
		}
		return acct.SetImportStatus(im.ImportID, "processing", "")
	})
	fx.commit(a) // reserved but not fenced: the library stays live
	fx.write(func(w *WriteTx) error {
		_, err := w.Account(a).FenceReplace(im.ImportID)
		return err
	})
	for name, write := range map[string]func(acct *AccountTx) error{
		"a commit": func(acct *AccountTx) error {
			_, _, err := acct.AppendCommit(CommitBody{})
			return err
		},
		"a held join": func(acct *AccountTx) error { return acct.HoldJoins() },
	} {
		err := fx.s.Write(context.Background(), func(w *WriteTx) error { return write(w.Account(a)) })
		if !errors.Is(err, ErrImportHolds) {
			t.Errorf("%s behind the fence: %v, want ErrImportHolds", name, err)
		}
	}
	fx.commit(b)
}
