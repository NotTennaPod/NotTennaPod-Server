package ops

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// clockedHousehold is a twin household whose stores record commit times by
// the twins' clock, as the server's store records them by its own (the
// recovery floor is computed from commit times).
func clockedHousehold(t *testing.T, seed uint64) *twin {
	t.Helper()
	tw := newTwin(t, seed)
	for _, e := range []*env{tw.base, tw.comp} {
		e.storeOpts = []storage.OpenOption{storage.WithClock(func() time.Time { return time.UnixMilli(tw.clock) })}
		if err := e.svc.Store.Close(); err != nil {
			t.Fatal(err)
		}
		e.reopen(t)
	}
	tw.p, tw.g = tw.subscribe("A", "https://example.com/feed.xml")
	tw.device("B")
	return tw
}

// olderHistory gives a household months of use, a history clear and a
// statistics reset among it, then a day 40 days later: the recovery floor F
// lies in the earlier use.
func (tw *twin) olderHistory(n int) {
	tw.t.Helper()
	tw.day(n)
	// B listens; A, which has not seen it, clears the history and resets
	// the statistics: B's session is a candidate neither cut covers.
	s := newID()
	tw.push("B", tw.lfact("B", "session.start", "E1", start(s, 0, true)))
	tw.clock += minute
	tw.push("B", tw.lfact("B", "session.end", "E1", end(s, 1, 5*minute, 5*minute, "ended", false, true, true)))
	tw.push("A", tw.lfact("A", "history.clear", "", map[string]any{}))
	tw.push("A", tw.lfact("A", "statistics.reset", "", map[string]any{}))
	tw.day(n)
	tw.clock += 40 * day
	tw.day(6)
}

// rawExec runs SQL in a write transaction of e's store.
func rawExec(t *testing.T, e *env, sql string, args ...any) {
	t.Helper()
	if err := e.svc.Store.Write(context.Background(), func(w *storage.WriteTx) error {
		ctx, tx := storage.RawWriteForTesting(w)
		_, err := tx.ExecContext(ctx, sql, args...)
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// rawRows reads rows of e's store as strings.
func rawRows(t *testing.T, e *env, sql string, args ...any) []string {
	t.Helper()
	var out []string
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		ctx, tx := storage.RawReadForTesting(r)
		rows, err := tx.QueryContext(ctx, sql, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		cols, _ := rows.Columns()
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				return err
			}
			var parts []string
			for _, v := range vals {
				if b, ok := v.([]byte); ok {
					v = fmt.Sprintf("%x", b)
				}
				parts = append(parts, fmt.Sprint(v))
			}
			out = append(out, strings.Join(parts, "|"))
		}
		return rows.Err()
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// migrated makes e's account what a protocol-1 server's account is once
// protocol 2's migrations have run (PROTOCOL §17.17): no seals, no cut's
// uncovered candidates, no change positions, and the change positions'
// start at its head. It returns the seals its commits wrote, by seq.
func migrated(t *testing.T, e *env) map[int64]string {
	t.Helper()
	seals := map[int64]string{}
	for _, row := range rawRows(t, e, `SELECT seq, seal, members FROM seals WHERE account_id = ? AND own = 1`, e.account) {
		var seq int64
		fmt.Sscanf(row, "%d|", &seq)
		seals[seq] = row
	}
	rawExec(t, e, `DELETE FROM seals WHERE account_id = ?`, e.account)
	rawExec(t, e, `DELETE FROM cut_uncovered WHERE account_id = ?`, e.account)
	rawExec(t, e, `DELETE FROM record_changes WHERE account_id = ?`, e.account)
	rawExec(t, e, `UPDATE account_logs SET changes_from = head_seq WHERE account_id = ?`, e.account)
	return seals
}

// declare sets the protocol an installation has declared and when it was
// last seen.
func declare(t *testing.T, e *env, d *device, protocol int, seen int64) {
	t.Helper()
	rawExec(t, e, `UPDATE installations SET protocol = ?, last_seen_at = ? WHERE install_id = ?`, protocol, seen, d.inst.InstallID)
}

// dailyJob is the server's daily job on e, its first-compaction backups
// written into dir and counted.
func dailyJob(t *testing.T, e *env, backups *atomic.Int64) DailyJob {
	dir := filepath.Join(t.TempDir(), "backups")
	return DailyJob{Svc: e.svc, FirstCompactionBackup: func(ctx context.Context) (storage.BackupInfo, error) {
		backups.Add(1)
		return e.svc.Store.BackupAs(ctx, dir, func(taken time.Time) (string, error) { return storage.BackupName(dir, taken) },
			storage.BackupOptions{Kind: storage.BackupFirstCompaction})
	}}
}

func (j DailyJob) runOne(t *testing.T) DailyReport {
	t.Helper()
	reps, err := j.Run(context.Background(), nil)
	if err != nil || len(reps) != 1 {
		t.Fatalf("the daily job: %+v %v", reps, err)
	}
	return reps[0]
}

func compacted(t *testing.T, e *env) bool {
	t.Helper()
	var ok bool
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		var err error
		_, ok, err = r.Account(e.account).CompactionState()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return ok
}

// FirstCompactionInTheDailyJob (PROTOCOL §17.1, §17.4, §17.17): the daily
// job builds a migrated account's first replay base at F, and compacts it
// only once every installation seen in 30 days has declared protocol 2: a
// protocol-1 phone seen yesterday holds it (no backup, nothing compacted,
// the gate named). Once the phone has updated, the first compaction checks
// the base against the live records (its derivation fills in the cuts'
// uncovered candidates the migration left empty, equal to what admission
// writes), takes the first-compaction backup, seals every commit after F
// as its own transaction would have, and compacts through F: the account
// equals its uncompacted twin, and no change position moves. The next
// day's run takes no first steps; with compaction off nothing runs.
func TestFirstCompactionInTheDailyJob(t *testing.T) {
	tw := clockedHousehold(t, 51)
	tw.olderHistory(40)
	if n := rawRows(t, tw.comp, `SELECT COUNT(*) FROM cut_uncovered WHERE account_id = ?`, tw.comp.account); n[0] == "0" {
		t.Fatal("no cut has an uncovered candidate")
	}
	seals := migrated(t, tw.comp)
	positions := rawRows(t, tw.comp, `SELECT changes_from FROM account_logs WHERE account_id = ?`, tw.comp.account)
	var backups atomic.Int64
	job := dailyJob(t, tw.comp, &backups)

	declare(t, tw.comp, tw.devs["B"][1], 1, tw.clock-day)
	rep := job.runOne(t)
	if !strings.HasPrefix(rep.Held, "Waiting for: ") || rep.First || backups.Load() != 0 || compacted(t, tw.comp) {
		t.Fatalf("with a protocol-1 phone seen yesterday: %+v, %d backups", rep, backups.Load())
	}
	f := rep.Base.To
	if st, ok := tw.comp.baseState(t); !ok || st.At != f || f.Seq == 0 {
		t.Fatalf("the first base is at %v (%v), the job reports %v", st.At, ok, f)
	}

	declare(t, tw.comp, tw.devs["B"][1], 2, tw.clock)
	rep = job.runOne(t)
	if rep.Err != nil || rep.Held != "" || !rep.First || rep.Backup == "" || backups.Load() != 1 || rep.Compact.Folded == 0 || !compacted(t, tw.comp) {
		t.Fatalf("the first compaction: %+v, %d backups", rep, backups.Load())
	}
	m := manifestOf(t, tw.comp.svc.Store, rep.Backup)
	if lib, ok := m.Library(tw.comp.account); m.Kind != storage.BackupFirstCompaction || !ok || lib.Base == nil || !lib.Settled {
		t.Fatalf("the first-compaction backup's manifest: %+v", m)
	}
	// The check made no derivation: the next backup is settled too, so a
	// restore of either keeps its restore checkpoint.
	next, err := tw.comp.svc.Store.Backup(context.Background(), filepath.Join(t.TempDir(), "next"))
	if err != nil {
		t.Fatal(err)
	}
	if lib, _ := manifestOf(t, tw.comp.svc.Store, next.Path).Library(tw.comp.account); !lib.Settled {
		t.Fatalf("the backup after the first compaction is not settled: %+v", lib)
	}
	tw.f = [2]int64{f.Epoch, f.Seq}
	tw.compare("after the first compaction")
	after := rawRows(t, tw.comp, `SELECT seq, seal, members FROM seals WHERE account_id = ? AND own = 1 AND seq > ?`, tw.comp.account, f.Seq)
	var want []string
	for seq, row := range seals {
		if seq > f.Seq {
			want = append(want, row)
		}
	}
	slices.Sort(after)
	slices.Sort(want)
	if len(want) == 0 || !slices.Equal(after, want) {
		t.Fatalf("the seals after F: %d written, want the %d the commits wrote", len(after), len(want))
	}
	if n := rawRows(t, tw.comp, `SELECT COUNT(*) FROM record_changes WHERE account_id = ?`, tw.comp.account); n[0] != "0" {
		t.Fatalf("the first compaction gave %s change positions", n[0])
	}
	if got := rawRows(t, tw.comp, `SELECT changes_from FROM account_logs WHERE account_id = ?`, tw.comp.account); !slices.Equal(got, positions) {
		t.Fatalf("the change positions' start moved from %v to %v", positions, got)
	}

	tw.clock += day
	tw.day(4)
	rep = job.runOne(t)
	if rep.Err != nil || rep.First || backups.Load() != 1 {
		t.Fatalf("the next day's run: %+v, %d backups", rep, backups.Load())
	}
	tw.f = [2]int64{rep.Base.To.Epoch, rep.Base.To.Seq}
	tw.compare("after the next day's run")

	tw.comp.svc.CompactionOff = true
	tw.clock += day
	if rep = job.runOne(t); rep.Held != "off" || rep.Compact.Transactions != 0 {
		t.Fatalf("with compaction off: %+v", rep)
	}
}

// MigrationStepsResumable (PROTOCOL §17.17): a stop after any step of the
// first compaction (its check, its backup, each batch of seals) or after any
// transaction of its run, then the next day's job, leaves the account as
// one uninterrupted job does: equal to its uncompacted twin, its seals
// written, compacted through F.
func TestFirstCompactionStepsResumable(t *testing.T) {
	household := func() (*twin, DailyJob, *atomic.Int64) {
		tw := clockedHousehold(t, 53)
		tw.olderHistory(16)
		migrated(t, tw.comp)
		var backups atomic.Int64
		job := dailyJob(t, tw.comp, &backups)
		job.opt.MaxRows = 30
		return tw, job, &backups
	}
	stops := 0
	{
		_, job, _ := household()
		job.fault = func(string) error { stops++; return nil }
		job.opt.afterTx = func(string) error { stops++; return nil }
		job.runOne(t)
	}
	if stops < 6 {
		t.Fatalf("only %d steps to stop after", stops)
	}
	errStop := errors.New("stopped")
	for at := 1; at <= stops; at++ {
		t.Run(fmt.Sprintf("stop %d of %d", at, stops), func(t *testing.T) {
			tw, job, backups := household()
			n := 0
			stop := func(string) error {
				if n++; n == at {
					return errStop
				}
				return nil
			}
			stopped := job
			stopped.fault, stopped.opt.afterTx = stop, stop
			if rep := stopped.runOne(t); !errors.Is(rep.Err, errStop) {
				t.Fatalf("the stopped run: %+v", rep)
			}
			rep := job.runOne(t)
			if rep.Err != nil || rep.Held != "" || !compacted(t, tw.comp) || backups.Load() == 0 {
				t.Fatalf("the run after the stop: %+v", rep)
			}
			f := rep.Base.To
			tw.f = [2]int64{f.Epoch, f.Seq}
			tw.compare("after the resumed first compaction")
			unsealed := rawRows(t, tw.comp, `SELECT COUNT(*) FROM log_commits c WHERE account_id = ? AND seq > ?
				AND NOT EXISTS (SELECT 1 FROM seals s WHERE s.account_id = c.account_id AND s.digest = c.digest)`, tw.comp.account, f.Seq)
			if unsealed[0] != "0" {
				t.Fatalf("%s commits after F have no seal", unsealed[0])
			}
		})
	}
}

// FirstCompactionCheckHolds (PROTOCOL §17.17 step 4): an account whose
// records differ from what its replay base derives is not compacted: no
// backup, nothing removed, nothing published, and the service page's
// history says why.
func TestFirstCompactionCheckHolds(t *testing.T) {
	tw := clockedHousehold(t, 55)
	tw.olderHistory(12)
	migrated(t, tw.comp)
	key := rawRows(t, tw.comp, `SELECT entity, entity_id, field_group, value FROM records WHERE account_id = ? AND entity = 'episode'
		ORDER BY entity_id, field_group LIMIT 1`, tw.comp.account)[0]
	parts := strings.Split(key, "|")
	rawExec(t, tw.comp, `UPDATE records SET value = '{"changed":true}' WHERE account_id = ? AND entity = ? AND entity_id = ? AND field_group = ?`,
		tw.comp.account, parts[0], parts[1], parts[2])
	var backups atomic.Int64
	rep := dailyJob(t, tw.comp, &backups).runOne(t)
	if !strings.Contains(rep.Held, "check") || backups.Load() != 0 || compacted(t, tw.comp) {
		t.Fatalf("a base that differs from the records: %+v, %d backups", rep, backups.Load())
	}
	if v := rawRows(t, tw.comp, `SELECT value FROM records WHERE account_id = ? AND entity = ? AND entity_id = ? AND field_group = ?`,
		tw.comp.account, parts[0], parts[1], parts[2]); v[0] != `{"changed":true}` {
		t.Fatalf("the check published %v", v)
	}
	page, err := HistoryReport(context.Background(), tw.comp.svc.Store, time.UnixMilli(tw.clock))
	if err != nil {
		t.Fatal(err)
	}
	if s := fmt.Sprint(page); !strings.Contains(s, "compaction: the first compaction's check") {
		t.Fatalf("the service page's history: %s", s)
	}
	rawExec(t, tw.comp, `UPDATE records SET value = ? WHERE account_id = ? AND entity = ? AND entity_id = ? AND field_group = ?`,
		parts[3], tw.comp.account, parts[0], parts[1], parts[2])
}

// FirstCompactionCheckHoldsNoWriter (PROTOCOL §17.17 step 4): the first
// compaction's check derives outside the writer, so a push made while it
// runs commits at once, and the check still completes, over the moved head.
func TestFirstCompactionCheckHoldsNoWriter(t *testing.T) {
	tw := clockedHousehold(t, 57)
	tw.olderHistory(12)
	migrated(t, tw.comp)
	pushed := false
	protocol.SetDerivationHooksForTest(&protocol.DerivationHooks{BeforePublish: func(attempt int) error {
		if pushed {
			return nil
		}
		pushed = true
		done := make(chan struct{})
		go func() {
			defer close(done)
			tw.pushTo(tw.comp, tw.devs["A"][1], nil, tw.lfact("A", "favorite.set", "E1", map[string]any{"on": true}))
		}()
		select {
		case <-done:
			return nil
		case <-time.After(10 * time.Second):
			return errors.New("a push waited for the first compaction's check")
		}
	}})
	t.Cleanup(func() { protocol.SetDerivationHooksForTest(nil) })
	var backups atomic.Int64
	rep := dailyJob(t, tw.comp, &backups).runOne(t)
	if !pushed || rep.Err != nil || rep.Held != "" || !compacted(t, tw.comp) {
		t.Fatalf("a push during the check: pushed %v, %+v", pushed, rep)
	}
}

// BackupDuringFirstBaseBuild: a first base's
// build, tens of minutes at 100,000 episodes, never makes a backup wait for
// it: one taken while it replays completes and records the account without
// a base; the next records the base.
func TestBackupDuringFirstBaseBuild(t *testing.T) {
	ctx := context.Background()
	tw := clockedHousehold(t, 59)
	tw.olderHistory(8)
	e := tw.comp
	entered, release := make(chan struct{}), make(chan struct{})
	protocol.SetBaseFaultForTest(func(p string) error {
		if p == "replaying" {
			close(entered)
			<-release
		}
		return nil
	})
	t.Cleanup(func() { protocol.SetBaseFaultForTest(nil) })
	built := make(chan error, 1)
	go func() {
		_, err := e.svc.DailyHistory(ctx, nil)
		built <- err
	}()
	<-entered
	dir := filepath.Join(t.TempDir(), "backups")
	done := make(chan error, 1)
	var info storage.BackupInfo
	go func() {
		var err error
		info, err = e.svc.Store.Backup(ctx, dir)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(20 * time.Second):
		close(release)
		<-built
		t.Fatal("a backup waited for a first base's build")
	}
	if lib, ok := manifestOf(t, e.svc.Store, info.Path).Library(e.account); !ok || lib.Base != nil {
		t.Fatalf("the backup taken during the build: %+v", lib)
	}
	close(release)
	if err := <-built; err != nil {
		t.Fatal(err)
	}
	if _, ok := e.baseState(t); !ok {
		t.Fatal("no first base")
	}
}

// errRecorder is a test the rebuild invariant reports to, collecting its
// failures.
type errRecorder struct {
	testing.TB
	errs []string
}

func (r *errRecorder) Helper()           {}
func (r *errRecorder) Failed() bool      { return len(r.errs) > 0 }
func (r *errRecorder) Skipped() bool     { return false }
func (r *errRecorder) Error(args ...any) { r.errs = append(r.errs, fmt.Sprint(args...)) }
func (r *errRecorder) Errorf(format string, a ...any) {
	r.errs = append(r.errs, fmt.Sprintf(format, a...))
}
func (r *errRecorder) Log(args ...any)                   {}
func (r *errRecorder) Logf(format string, a ...any)      {}
func (r *errRecorder) Fatal(args ...any)                 { r.Error(args...) }
func (r *errRecorder) Fatalf(format string, args ...any) { r.Errorf(format, args...) }

// WitnessRefoldAndBaseInvariants (PROTOCOL §17.17, "Rebuild and the
// witness"): on a compacted account the rebuild invariant is two, and each
// catches its own fault: a compact contribution that decodes to another
// effect fails the refold of every scope from its kept rows; a replay base
// that holds another record fails the rebuild from the base advanced to the
// head. On the account as compacted both hold.
func TestWitnessRefoldAndBaseInvariants(t *testing.T) {
	tw := clockedHousehold(t, 61)
	tw.olderHistory(12)
	e := tw.comp
	var backups atomic.Int64
	if rep := dailyJob(t, e, &backups).runOne(t); rep.Err != nil || !compacted(t, e) {
		t.Fatalf("the first compaction: %+v", rep)
	}
	check := func() []string {
		rec := &errRecorder{TB: t}
		checkRebuild(rec, e.svc, e.account)
		return rec.errs
	}
	if errs := check(); len(errs) > 0 {
		t.Fatalf("the compacted account: %v", errs)
	}
	row := rawRows(t, e, `SELECT scope, node_id, effect FROM contributions WHERE account_id = ? AND encoding = 1 AND effect LIKE '%"on":true%'
		ORDER BY scope, node_id LIMIT 1`, e.account)
	if len(row) == 0 {
		t.Fatal("no compact favourite contribution")
	}
	parts := strings.SplitN(row[0], "|", 3)
	rawExec(t, e, `UPDATE contributions SET effect = ? WHERE account_id = ? AND scope = ? AND node_id = ?`,
		strings.Replace(parts[2], `"on":true`, `"on":false`, 1), e.account, parts[0], parts[1])
	if errs := check(); !slices.ContainsFunc(errs, func(s string) bool { return strings.Contains(s, "refold") }) {
		t.Fatalf("a compact contribution that decodes to another effect: %v", errs)
	}
	rawExec(t, e, `UPDATE contributions SET effect = ? WHERE account_id = ? AND scope = ? AND node_id = ?`, parts[2], e.account, parts[0], parts[1])
	if errs := check(); len(errs) > 0 {
		t.Fatalf("the account put back: %v", errs)
	}
	st, _ := e.baseState(t)
	base, err := e.svc.Store.OpenBase(context.Background(), e.account, st.LogID)
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Write(context.Background(), func(w *storage.WriteTx) error {
		ctx, tx := storage.RawWriteForTesting(w)
		_, err := tx.ExecContext(ctx, `UPDATE records SET value = '{"changed":true}' WHERE entity = 'episode'`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := base.CloseBase(context.Background()); err != nil {
		t.Fatal(err)
	}
	if errs := check(); !slices.ContainsFunc(errs, func(s string) bool { return strings.Contains(s, "changed published records") }) {
		t.Fatalf("a replay base holding another record: %v", errs)
	}
	e.noRebuild = "the test changed the account's replay base"
}

// RollbackByPreCompactionBackup (PROTOCOL §17.1, "Rollback"): restoring an
// account's first-compaction backup on the protocol-2 server, with
// compaction turned off, gives the account back uncompacted, every body
// kept and its records as they were when the backup was taken; a
// protocol-2 phone recovers what it did since from its evidence; and the
// daily job leaves the account uncompacted while compaction is off.
func TestRollbackByPreCompactionBackup(t *testing.T) {
	tw := clockedHousehold(t, 63)
	tw.olderHistory(12)
	e := tw.comp
	migrated(t, e)
	var backups atomic.Int64
	job := dailyJob(t, e, &backups)
	rep := job.runOne(t)
	if rep.Err != nil || rep.Backup == "" || !compacted(t, e) {
		t.Fatalf("the first compaction: %+v", rep)
	}
	lib, _ := manifestOf(t, e.svc.Store, rep.Backup).Library(e.account)
	atBackup := e.records()
	tw.clock += minute
	for _, title := range []string{"E1", "E2", "E3"} {
		tw.push("A", tw.lfact("A", "favorite.set", title, map[string]any{"on": true}))
	}
	lost := e.logCommits(t, lib.HeadSeq)
	final := e.records()
	e.restore(t, rep.Backup)
	e.svc.CompactionOff = true
	if compacted(t, e) {
		t.Fatal("the restored account is compacted")
	}
	if err := e.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		if n, err := tx.Account(e.account).HasCompactedBodies(); err != nil || n {
			return fmt.Errorf("the restored account lacks bodies (%v)", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	sameRecords(t, atBackup, e.records())
	a := e.successor(t, tw.devs["A"][1])
	r, _ := e.startRecovery(t, a, nil)
	if st := statuses(r.upload(t, own(lost, tw.devs["A"][1]))); st["joined"] == 0 || len(st) != 1 {
		t.Fatalf("the phone's evidence: %v", st)
	}
	r.finish(t, true)
	sameRecords(t, final, e.records())
	e.endRecovery(t) // the owner ends the restore's recovery: F may move again
	tw.clock += day
	if rep := dailyJob(t, e, &backups).runOne(t); rep.Held != "off" || compacted(t, e) {
		t.Fatalf("the daily job with compaction off: %+v", rep)
	}
}
