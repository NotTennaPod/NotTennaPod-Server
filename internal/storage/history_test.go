package storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// clockAt is a store clock the test moves.
type clockAt struct{ ms int64 }

func (c *clockAt) now() time.Time { return time.UnixMilli(c.ms) }

// StaleBasesSetAsideAtStart (PROTOCOL §17.15): a base file the main file
// does not record (going back to an earlier release and forward again) and
// a restore checkpoint of an earlier epoch are set aside at start, never
// read and never deleted.
func TestStaleBasesSetAsideAtStart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s := openTest(t, config{dataDir: dir})
	ids := createAccounts(t, s, 2)
	putTestBase(t, s, ids[0], 1)
	putTestBase(t, s, ids[1], 1)
	// The main file forgets the second account's base; an old checkpoint.
	if err := s.Write(ctx, func(w *WriteTx) error { return w.Account(ids[1]).DropBaseState() }); err != nil {
		t.Fatal(err)
	}
	logs := map[string]string{}
	for _, id := range ids {
		logs[id] = aliceLog(t, dir, id)
	}
	os.MkdirAll(filepath.Join(dir, checkpointsDir), 0o700)
	os.WriteFile(filepath.Join(dir, checkpointsDir, "0.db"), []byte("old"), 0o600)
	os.WriteFile(filepath.Join(dir, checkpointsDir, "0.json"), []byte("{}"), 0o600)
	s.Close()
	s = openTest(t, config{dataDir: dir})
	if _, err := os.Stat(s.BasePath(ids[0], logs[ids[0]])); err != nil {
		t.Fatalf("the recorded base was not kept: %v", err)
	}
	if _, err := os.Stat(s.BasePath(ids[1], logs[ids[1]])); err == nil {
		t.Fatal("a base the main file does not record is still in place")
	}
	aside, _ := filepath.Glob(filepath.Join(dir, basesDir+".pre-restore-*", ids[1], logs[ids[1]]+".db"))
	if len(aside) != 1 {
		t.Fatalf("the unrecorded base was not set aside: %v", aside)
	}
	old, _ := filepath.Glob(filepath.Join(dir, basesDir+".pre-restore-*", checkpointsDir, "0.db"))
	if len(old) != 1 {
		t.Fatalf("the old checkpoint was not set aside: %v", old)
	}
	if _, err := os.Stat(filepath.Join(dir, checkpointsDir, "0.db")); err == nil {
		t.Fatal("the old checkpoint is still in place")
	}
}

// ManifestSettled (PROTOCOL §17.15), the storage rule: a library is settled
// exactly when it has a base with nothing waiting, read or consumed, no
// recovery is open, no derivation pending, none published after the base's
// F, and nothing is held back.
func TestManifestSettled(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name    string
		change  func(t *testing.T, s *Store, id string)
		settled bool
	}{
		{"a quiet library", func(*testing.T, *Store, string) {}, true},
		{"no base", func(t *testing.T, s *Store, id string) {
			if err := s.Write(ctx, func(w *WriteTx) error { return w.Account(id).DropBaseState() }); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"an open recovery", func(t *testing.T, s *Store, id string) {
			if err := s.Write(ctx, func(w *WriteTx) error { return w.openRecoveries(2) }); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"a pending derivation", func(t *testing.T, s *Store, id string) {
			if err := s.Write(ctx, func(w *WriteTx) error { return w.Account(id).MarkDerivation(false, false, 1) }); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"a derivation published after F", func(t *testing.T, s *Store, id string) {
			if err := s.Write(ctx, func(w *WriteTx) error { return w.Account(id).EndDerivation() }); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"a waiting entry", func(t *testing.T, s *Store, id string) {
			setBase(t, s, id, func(b *BaseState) { b.Waiting = []BaseEntry{{ID: "op", Kind: "fact"}} })
		}, false},
		{"a read", func(t *testing.T, s *Store, id string) {
			setBase(t, s, id, func(b *BaseState) {
				b.Reads = []BaseRead{{Kind: "subject", Key: SubjectKey("podcast.resolution", "x"), Reader: "op", Value: "none"}}
			})
		}, false},
		{"a consumed mark", func(t *testing.T, s *Store, id string) {
			setBase(t, s, id, func(b *BaseState) { b.Consumed = map[string]Revision{"d": {Epoch: 1, Seq: 9}} })
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := openTest(t, config{dataDir: t.TempDir()})
			id := createAccounts(t, s, 1)[0]
			if _, err := appendWithCallerRow(ctx, s, id); err != nil {
				t.Fatal(err)
			}
			putTestBase(t, s, id, 1)
			tc.change(t, s, id)
			info, err := s.Backup(ctx, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if l, _ := readTestManifest(t, s, info.Path).Library(id); l.Settled != tc.settled {
				t.Fatalf("settled %v, want %v", l.Settled, tc.settled)
			}
		})
	}
}

// setBase changes the main file's record of the account's base.
func setBase(t *testing.T, s *Store, id string, change func(*BaseState)) {
	t.Helper()
	if err := s.Write(context.Background(), func(w *WriteTx) error {
		b, _, err := w.Account(id).BaseState()
		if err != nil {
			return err
		}
		change(&b)
		return w.Account(id).PutBaseState(b)
	}); err != nil {
		t.Fatal(err)
	}
}

// RunningRecordStartStopSuspendClockJump (PROTOCOL §17.8): a start begins
// an interval, marks every 5 minutes extend it, a stop shorter than 15
// minutes is running, a suspension or a clock jumping forward longer than
// 15 minutes is a gap, and a clock set back extends nothing.
func TestRunningRecordStartStopSuspendClockJump(t *testing.T) {
	ctx := context.Background()
	clock := &clockAt{ms: 1_000_000_000_000}
	s := openTest(t, config{dataDir: t.TempDir(), now: clock.now})
	mark := func() {
		t.Helper()
		if err := s.MarkAlive(ctx); err != nil {
			t.Fatal(err)
		}
	}
	minute := time.Minute.Milliseconds()
	start := clock.ms
	mark() // the start
	for range 6 {
		clock.ms += 5 * minute
		mark()
	}
	clock.ms += 10 * minute // a restart: running
	mark()
	afterRestart := clock.ms
	clock.ms += 60 * minute // the host suspended for an hour
	mark()
	resumed := clock.ms
	clock.ms += 5 * minute
	mark()
	clock.ms -= 30 * minute // a clock set back: nothing
	mark()
	clock.ms += 60 * minute // a clock jumping 30 minutes past where it was: a gap
	mark()
	downtime := func(from, to int64) time.Duration {
		var d time.Duration
		if err := s.Read(ctx, func(r *ReadTx) error {
			var err error
			d, err = r.Downtime(from, to)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return d
	}
	if d := downtime(start, afterRestart); d != 0 {
		t.Errorf("running with a 10-minute restart: downtime %v", d)
	}
	if d := downtime(afterRestart, resumed); d != time.Hour {
		t.Errorf("a suspended hour: downtime %v", d)
	}
	if d := downtime(start, clock.ms); d != time.Hour+30*time.Minute {
		t.Errorf("the whole span: downtime %v, want the suspension and the jump", d)
	}
}

// RestoreWritesLostSpanAsRunning (PROTOCOL §17.8, §17.15): the transition
// counts the span from the backup's time to the restore as running.
func TestRestoreWritesLostSpanAsRunning(t *testing.T) {
	fx := newRestoreFixture(t)
	c := fx.clone(t)
	if _, err := c.restore(config{}); err != nil {
		t.Fatal(err)
	}
	s := openTest(t, config{dataDir: c.dir})
	var start, end int64
	if err := s.reader.QueryRow(`SELECT start, end FROM server_alive ORDER BY start DESC LIMIT 1`).Scan(&start, &end); err != nil {
		t.Fatalf("no running interval after the restore: %v", err)
	}
	m := readTestManifest(t, s, fx.backup)
	if start != m.CreatedAt || end < start {
		t.Fatalf("the interval [%d, %d], want from the backup's time %d", start, end, m.CreatedAt)
	}
	if err := s.Read(context.Background(), func(r *ReadTx) error {
		d, err := r.Downtime(m.CreatedAt, end)
		if d != 0 {
			t.Errorf("the lost span counts %v down", d)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// HeartbeatIdleAndRejectedRequests (PROTOCOL §17.8): nothing but the
// record's own writer writes it: commits, refused and failed writes and
// idle time leave it unchanged.
func TestHeartbeatIdleAndRejectedRequests(t *testing.T) {
	ctx := context.Background()
	clock := &clockAt{ms: 1_000_000_000_000}
	s := openTest(t, config{dataDir: t.TempDir(), now: clock.now})
	id := createAccounts(t, s, 1)[0]
	if err := s.MarkAlive(ctx); err != nil {
		t.Fatal(err)
	}
	rows := func() string {
		var out string
		s.reader.QueryRow(`SELECT group_concat(start || '-' || end) FROM server_alive`).Scan(&out)
		return out
	}
	before := rows()
	clock.ms += time.Hour.Milliseconds()
	if _, err := appendWithCallerRow(ctx, s, id); err != nil {
		t.Fatal(err)
	}
	_ = s.Write(ctx, func(w *WriteTx) error { return ErrNotFound }) // a refused write
	if got := rows(); got != before {
		t.Fatalf("the record changed without its writer: %s, was %s", got, before)
	}
}

// ClosureAfter30RunningDays (PROTOCOL §17.14): a recovery stays open for 30
// days of running time (downtime does not count), closes then once no
// derivation is pending, and the restore checkpoint goes with the last.
func TestClosureAfter30RunningDays(t *testing.T) {
	ctx := context.Background()
	clock := &clockAt{ms: 1_000_000_000_000}
	dir := t.TempDir()
	s := openTest(t, config{dataDir: dir, now: clock.now})
	id := createAccounts(t, s, 1)[0]
	if err := s.Write(ctx, func(w *WriteTx) error { return w.openRecoveries(2) }); err != nil {
		t.Fatal(err)
	}
	os.MkdirAll(filepath.Join(dir, checkpointsDir), 0o700)
	os.WriteFile(filepath.Join(dir, checkpointsDir, "2.json"), []byte("{}"), 0o600)
	day := 24 * time.Hour
	// The server runs for d: its running record, as MarkAlive's ticks leave
	// it (TestRunningRecordStartStopSuspendClockJump tests those).
	run := func(d time.Duration) {
		seedRunning(t, s, clock.ms, clock.ms+d.Milliseconds())
		clock.ms += d.Milliseconds()
	}
	closeNow := func() []string {
		closed, err := s.CloseRecoveries(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return closed
	}
	run(20 * day)
	clock.ms += (15 * day).Milliseconds() // stopped for 15 days
	run(9 * day)
	if closed := closeNow(); len(closed) != 0 {
		t.Fatalf("closed after 29 running days (44 days of time): %v", closed)
	}
	run(day + time.Hour)
	if err := s.Write(ctx, func(w *WriteTx) error { return w.Account(id).MarkDerivation(false, false, clock.ms) }); err != nil {
		t.Fatal(err)
	}
	if closed := closeNow(); len(closed) != 0 {
		t.Fatalf("closed with a derivation pending: %v", closed)
	}
	if err := s.Write(ctx, func(w *WriteTx) error { _, err := w.Account(id).ClearDerivation(1); return err }); err != nil {
		t.Fatal(err)
	}
	if closed := closeNow(); len(closed) != 1 || closed[0] != id {
		t.Fatalf("closed %v after 30 running days", closed)
	}
	if _, err := os.Stat(filepath.Join(dir, checkpointsDir)); err == nil {
		t.Fatal("the restore checkpoint outlived the last recovery")
	}
	if err := s.Write(ctx, func(w *WriteTx) error {
		why, err := w.Account(id).BaseFrozen()
		if why != "" {
			t.Errorf("F is still frozen: %s", why)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// ClosureOwnerClick (PROTOCOL §17.14): the owner ends a recovery at once.
func TestClosureOwnerClick(t *testing.T) {
	ctx := context.Background()
	s := openTest(t, config{dataDir: t.TempDir()})
	id := createAccounts(t, s, 1)[0]
	if err := s.Write(ctx, func(w *WriteTx) error { return w.openRecoveries(2) }); err != nil {
		t.Fatal(err)
	}
	if ended, err := s.EndRecovery(ctx, id); err != nil || !ended {
		t.Fatalf("ended %v: %v", ended, err)
	}
	if err := s.Read(ctx, func(r *ReadTx) error {
		p, ok, err := r.RecoveryPeriod(id, 0)
		if !ok || p.ClosedAt == 0 || p.ClosedBy != "owner" {
			t.Errorf("the recovery %+v", p)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}
