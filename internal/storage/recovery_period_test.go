package storage

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A derivation starts from the restore checkpoint only while its account's
// own recovery is open (PROTOCOL §17.14): F is frozen then, so F ≤ h_B. Once
// the account's recovery has ended, F may move past h_B and the bodies after
// h_B may be compacted, so the checkpoint is no start for it, even while
// another account's recovery keeps the file.
func TestRestoreCheckpointOnlyWhileTheRecoveryIsOpen(t *testing.T) {
	ctx := context.Background()
	fx := newRestoreFixture(t)
	c := fx.clone(t)
	if _, err := c.restore(config{}); err != nil {
		t.Fatal(err)
	}
	s := openTest(t, config{dataDir: c.dir})
	alice := fx.ids["alice"]
	starts := func() bool {
		t.Helper()
		ok := false
		if err := s.Write(ctx, func(w *WriteTx) error {
			var err error
			_, _, ok, err = w.Account(alice).RestoreCheckpoint()
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if !starts() {
		t.Fatal("a settled library's derivation does not start from the checkpoint while its recovery is open")
	}
	endRecoveryForTest(t, s, alice)
	if _, err := os.Stat(filepath.Join(c.dir, checkpointsDir)); err != nil {
		t.Fatalf("the checkpoint went while other accounts' recoveries are open: %v", err)
	}
	if starts() {
		t.Fatal("a derivation starts from the checkpoint after its account's recovery ended")
	}
}

// On a server of two libraries whose backup holds one settled and one not
// (its derivation pending), the restore keeps the checkpoint, for the
// settled one: its derivation starts there, the other's never, as the other
// library's state at the backup's head is not its replay (PROTOCOL §17.14,
// "Where it starts").
func TestRestoreCheckpointOnlyForASettledLibrary(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s := openTest(t, config{dataDir: dir})
	ids := createAccounts(t, s, 2)
	settled, unsettled := ids[0], ids[1]
	for _, id := range ids {
		appendWithCallerRow(ctx, s, id)
		putTestBase(t, s, id, 1)
	}
	if err := s.Write(ctx, func(w *WriteTx) error { return w.Account(unsettled).MarkDerivation(false, false, 1) }); err != nil {
		t.Fatal(err)
	}
	info, err := s.Backup(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	keys := filepath.Join(t.TempDir(), "keys.json")
	if err := s.ExportKeys(ctx, keys, []byte(fixturePass)); err != nil {
		t.Fatal(err)
	}
	bundle, err := os.ReadFile(keys)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	fx := &restoreFixture{dir: dir, backup: info.Path, bundle: bundle, pass: []byte(fixturePass)}
	if _, err := fx.restore(config{}); err != nil {
		t.Fatal(err)
	}
	s = openTest(t, config{dataDir: dir})
	for id, want := range map[string]bool{settled: true, unsettled: false} {
		var ok bool
		if err := s.Write(ctx, func(w *WriteTx) error {
			var err error
			_, _, ok, err = w.Account(id).RestoreCheckpoint()
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if ok != want {
			t.Errorf("library %s starts from the restore checkpoint: %v, want %v", id, ok, want)
		}
	}
}

// Recoveries close by themselves after 30 running days (PROTOCOL §17.14),
// also with daily backups off or failing: at start and on the running
// record's tick. The restore checkpoint goes with the last one.
func TestRecoveriesCloseOnTheirOwn(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clock := &clockAt{ms: 1_000_000_000_000}
	s := openTest(t, config{dataDir: dir, now: clock.now})
	createAccounts(t, s, 1)
	if err := s.Write(ctx, func(w *WriteTx) error { return w.openRecoveries(2) }); err != nil {
		t.Fatal(err)
	}
	os.MkdirAll(filepath.Join(dir, checkpointsDir), 0o700)
	os.WriteFile(filepath.Join(dir, checkpointsDir, "2.json"), []byte("{}"), 0o600)
	seedRunning(t, s, clock.ms, clock.ms+(31*24*time.Hour).Milliseconds())
	clock.ms += (31 * 24 * time.Hour).Milliseconds()
	s.Close()
	s = openTest(t, config{dataDir: dir, now: clock.now})
	// The server's start: the running record's first tick.
	run, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { s.KeepAlive(run); close(done) }()
	defer func() { stop(); <-done }()
	deadline := time.Now().Add(time.Minute)
	for {
		var p RecoveryPeriod
		if err := s.Read(ctx, func(r *ReadTx) error {
			ids, err := r.AccountIDs()
			if err != nil {
				return err
			}
			p, _, err = r.RecoveryPeriod(ids[0], clock.ms)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		_, gone := os.Stat(filepath.Join(dir, checkpointsDir))
		if p.ClosedAt != 0 && p.ClosedBy == "time" && gone != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after 31 running days and a start the recovery is %+v; checkpoint removed: %v", p, gone != nil)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// seedRunning records the server as running from start to end.
func seedRunning(t *testing.T, s *Store, start, end int64) {
	t.Helper()
	if err := s.Write(context.Background(), func(w *WriteTx) error {
		_, err := w.tx.ExecContext(w.ctx, `INSERT INTO server_alive (start, end) VALUES (?, ?)`, start, end)
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// The restore's report names the bases it set aside (PROTOCOL §17.15).
func TestRestoreReportNamesSetAsideBases(t *testing.T) {
	fx := newRestoreFixture(t)
	c := fx.clone(t)
	rep, err := c.restore(config{})
	if err != nil {
		t.Fatal(err)
	}
	aside, _ := filepath.Glob(filepath.Join(c.dir, basesDir+".pre-restore-*"))
	if len(aside) != 1 || !strings.Contains(rep.String(), filepath.Base(aside[0])) {
		t.Fatalf("the report does not name the set-aside bases %v:\n%s", aside, rep.String())
	}
}

// endRecoveryForTest ends the account's recovery as the owner does.
func endRecoveryForTest(t *testing.T, s *Store, id string) {
	t.Helper()
	if _, err := s.EndRecovery(context.Background(), id); err != nil {
		t.Fatal(err)
	}
}

// A restore counts each replay base at its decoded size (PROTOCOL §17.15:
// free space over every file): a base decodes to many times its compressed
// file.
func TestStagedBasesNeedCountsDecodedSizes(t *testing.T) {
	ctx := context.Background()
	fx := newRestoreFixture(t)
	serverID, ks, _, err := readReceiptKeysFile(fx.dir)
	if err != nil {
		t.Fatal(err)
	}
	keyByID := map[string][]byte{ks[0].ID: ks[0].Secret}
	m, err := ReadManifest(fx.backup, serverID, keyByID)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := verifyFolderFiles(ctx, fx.backup, t.TempDir(), backupTempPrefix, m, keyByID, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	// Every staged base at its decoded size, plus the largest compressed file
	// being copied while it decodes.
	var want, largest int64
	for _, l := range m.Libraries {
		if l.Base != nil {
			want += int64(len(decodedBackup(t, filepath.Join(fx.backup, l.Base.File))))
			largest = max(largest, l.Base.Size)
		}
	}
	want += largest
	if got := stagedBasesNeed(m, decoded); largest == 0 || got != want {
		t.Fatalf("the bases need %d bytes counted, %d when staged", got, want)
	}
}

// A recovery's held joins count as placed (PROTOCOL §17.14, "Where it
// starts"): an entry a returning device joined, held for the derivation's
// publication, whose receipt lies at or before h_B changes the state at h_B,
// so the derivation does not start from the checkpoint; one after h_B
// leaves the checkpoint a start.
func TestRestoreCheckpointCountsHeldJoins(t *testing.T) {
	ctx := context.Background()
	fx := newRestoreFixture(t)
	alice := fx.ids["alice"]
	for _, tc := range []struct {
		name  string
		after bool
		hold  func(a *AccountTx, at Revision) error
	}{
		{"fact", false, func(a *AccountTx, at Revision) error { return a.InsertFact(heldFactAt("held-fact", at)) }},
		{"fact after h_B", true, func(a *AccountTx, at Revision) error { return a.InsertFact(heldFactAt("held-fact", at)) }},
		{"decision", false, func(a *AccountTx, at Revision) error {
			return a.InsertDecision(DecisionRow{DecisionID: "held-decision", DecisionType: "resolution", Subject: "s", Epoch: at.Epoch, Seq: at.Seq,
				NormalizedTime: 1, Decision: []byte("{}"), PubEpoch: AtPublication.Epoch, PubSeq: AtPublication.Seq})
		}},
		{"superseded receipt", false, func(a *AccountTx, at Revision) error {
			return a.execOne(`INSERT INTO joined_superseded_receipts (account_id, op_id, epoch, seq, receipt_index, receipt, replaced_at, admitted)
				VALUES (?, 'held-receipt', ?, ?, 0, x'00', 1, 1)`, a.id, at.Epoch, at.Seq)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := fx.clone(t)
			if _, err := c.restore(config{}); err != nil {
				t.Fatal(err)
			}
			s := openTest(t, config{dataDir: c.dir})
			starts := func(hold bool) (ok bool) {
				t.Helper()
				if err := s.Write(ctx, func(w *WriteTx) error {
					a := w.Account(alice)
					_, hB, found, err := a.RestoreCheckpoint()
					if err != nil || !found {
						return err
					}
					if hold {
						at := hB
						if tc.after {
							head, err := a.Head()
							if err != nil {
								return err
							}
							at = Revision{Epoch: head.Epoch, Seq: head.Seq + 1}
						}
						if err := a.HoldJoins(); err != nil {
							return err
						}
						if err := tc.hold(a, at); err != nil {
							return err
						}
					}
					_, _, ok, err = a.RestoreCheckpoint()
					return err
				}); err != nil {
					t.Fatal(err)
				}
				return ok
			}
			if !starts(false) {
				t.Fatal("the settled library's derivation does not start from the checkpoint")
			}
			if got := starts(true); got != tc.after {
				t.Fatalf("with a held %s the derivation starts from the checkpoint: %v, want %v", tc.name, got, tc.after)
			}
		})
	}
}

// heldFactAt is a recovered fact whose receipt is at at, as a join holds it.
func heldFactAt(opID string, at Revision) FactRow {
	return FactRow{OpID: opID, ContentHash: "h", Fact: []byte("{}"), Receipt: []byte("{}"), Type: "favorite.set", TypeVersion: 1, Outcome: "applied",
		Frontier: "[]", Epoch: at.Epoch, Seq: at.Seq, ReceiptIndex: 0, PubEpoch: AtPublication.Epoch, PubSeq: AtPublication.Seq}
}

// A restore's recovery keeps when the restored backup was taken, from the
// backup's marker (finish's report, PROTOCOL §17.14); a restore detected
// without one records none (the report then uses the restored head's time).
func TestRecoveryBackupTime(t *testing.T) {
	ctx := context.Background()
	s := openTest(t, config{dataDir: t.TempDir()})
	createAccounts(t, s, 1)
	for _, taken := range []int64{1_760_000_123_456, 0} {
		if err := s.Write(ctx, func(w *WriteTx) error {
			if _, err := w.tx.ExecContext(w.ctx, `DELETE FROM server_meta WHERE key = 'backup'`); err != nil {
				return err
			}
			if taken != 0 {
				if _, err := w.tx.ExecContext(w.ctx, `INSERT INTO server_meta (key, value) VALUES ('backup', json_object('taken_at', ?))`, taken); err != nil {
					return err
				}
			}
			return w.openRecoveries(2)
		}); err != nil {
			t.Fatal(err)
		}
		if err := s.Read(ctx, func(r *ReadTx) error {
			ids, err := r.AccountIDs()
			if err != nil {
				return err
			}
			p, ok, err := r.RecoveryPeriod(ids[0], time.Now().UnixMilli())
			if err != nil || !ok || p.BackupTime != taken {
				t.Errorf("the recovery's backup time %d (%v, %v), want %d", p.BackupTime, ok, err, taken)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}
