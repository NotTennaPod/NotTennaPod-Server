package ops

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// The daily job (PROTOCOL §17.4, §17.13, §17.17), run after each daily
// backup: every account's replay base moves to its recovery floor F (an
// account without one gets its first, built there), then each account is
// compacted through its base's F, unless compaction is off.
//
// An account not yet compacted waits for its gate (§17.1: every
// installation seen in the last 30 days has declared protocol 2), then runs
// its first compaction's own steps before its first run: the replay base
// is checked against the live records (deriving the account from it must
// change no record; the derived rows later releases added, such as a cut's
// uncovered candidates, are filled in by that derivation), the
// first-compaction backup is taken, and every commit after F gets its seal.
// The run's record then makes the account compacted. A stop anywhere
// resumes from what the steps left: the check runs again, the backup is
// taken again until the run's record exists, seals are written where they
// are missing, and the run resumes at its cursor.

// DailyJob is the daily job's work.
type DailyJob struct {
	Svc *protocol.Service
	// FirstCompactionBackup takes the first-compaction backup (PROTOCOL
	// §17.17 step 1) through the guarded runner.
	FirstCompactionBackup func(ctx context.Context) (storage.BackupInfo, error)

	// Test seams: a run's options, and a stop after a first compaction's
	// step ("checked", "backed up", "sealed").
	opt   CompactOptions
	fault func(step string) error
}

// DailyReport is one account's daily job.
type DailyReport struct {
	AccountID string
	Base      protocol.BaseReport
	// Held is why the account was not compacted ("" when it was): its gate,
	// compaction turned off, F frozen, or its base's check.
	Held string
	// First: its first compaction's steps ran; Backup is the backup they
	// took and Sealed the commits they sealed.
	First   bool
	Backup  string
	Sealed  int
	Compact CompactReport
	Err     error
}

// Run runs the daily job over every account, given the retained backups'
// manifests (F is computed from their heads).
func (j DailyJob) Run(ctx context.Context, manifests []storage.Manifest) ([]DailyReport, error) {
	bases, err := j.Svc.DailyHistory(ctx, manifests)
	if err != nil {
		return nil, err
	}
	var out []DailyReport
	for _, b := range bases {
		rep := DailyReport{AccountID: b.AccountID, Base: b.Base, Err: b.Err}
		if rep.Err != nil {
			out = append(out, rep) // the base did not move: compaction waits too
			continue
		}
		rep.Err = j.compact(ctx, &rep)
		// What held a first compaction or failed is noted for the service
		// page's history; a gate or compaction turned off is on the page
		// already, and a run's own holds pass.
		if note := rep.Held; rep.Err != nil || rep.First && note != "" {
			if rep.Err != nil {
				note = rep.Err.Error()
				slog.Warn("history: the account was not compacted", "account", rep.AccountID, "error", rep.Err)
			}
			if err := j.Svc.Store.Write(context.WithoutCancel(ctx), func(tx *storage.WriteTx) error {
				return tx.Account(rep.AccountID).NoteDailyCompaction(note)
			}); err != nil {
				rep.Err = errors.Join(rep.Err, err)
			}
		}
		out = append(out, rep)
	}
	return out, nil
}

// compact compacts one account through its base's F, its first
// compaction's steps first.
func (j DailyJob) compact(ctx context.Context, rep *DailyReport) error {
	if j.Svc.CompactionOff {
		rep.Held = "off"
		return nil
	}
	var f storage.Revision
	var based, compacted bool
	var gate string
	if err := j.Svc.Store.Snapshot(ctx, func(tx *storage.WriteTx) error {
		acct := tx.Account(rep.AccountID)
		st, ok, err := acct.BaseState()
		if err != nil {
			return err
		}
		f, based = st.At, ok
		if _, compacted, err = acct.CompactionState(); err != nil || compacted {
			return err
		}
		gate, err = acct.ProtocolGate(j.Svc.Now().UnixMilli())
		return err
	}); err != nil {
		return err
	}
	switch {
	case !based:
		rep.Held = "no replay base yet"
		return nil
	case !compacted && gate != "":
		rep.Held = gate
		return nil
	case !compacted:
		if err := j.first(ctx, rep, f); err != nil || rep.Held != "" {
			return err
		}
	}
	opt := j.opt
	opt.F = [2]int64{f.Epoch, f.Seq}
	// The gate holds only an account's first run: its record makes the
	// account compacted (PROTOCOL §17.1).
	opt.Gate = func(acct *storage.AccountTx) (string, error) {
		if _, ok, err := acct.CompactionState(); err != nil || ok {
			return "", err
		}
		return acct.ProtocolGate(j.Svc.Now().UnixMilli())
	}
	var err error
	rep.Compact, err = Compact(ctx, j.Svc, rep.AccountID, opt)
	rep.Held = rep.Compact.Held
	return err
}

// first runs an account's first compaction's own steps (PROTOCOL §17.17).
func (j DailyJob) first(ctx context.Context, rep *DailyReport, f storage.Revision) error {
	rep.First = true
	if _, err := j.Svc.VerifyFromBase(ctx, rep.AccountID); err != nil {
		var differs *protocol.BaseDiffersError
		if errors.As(err, &differs) {
			rep.Held = "the first compaction's check: " + differs.Error()
			slog.Warn("history: the account derived from its replay base differs from its records; it is not compacted",
				"account", rep.AccountID, "records", differs.Records, "tables", differs.Plan)
			return nil
		}
		return fmt.Errorf("ops: the first compaction's check: %w", err)
	}
	if err := j.step("checked"); err != nil {
		return err
	}
	if j.FirstCompactionBackup == nil {
		return errors.New("ops: no first-compaction backup is configured")
	}
	info, err := j.FirstCompactionBackup(ctx)
	if err != nil {
		return fmt.Errorf("ops: the first-compaction backup: %w", err)
	}
	rep.Backup = info.Path
	if err := j.step("backed up"); err != nil {
		return err
	}
	for {
		n := 0
		if err := j.Svc.Store.Write(ctx, func(tx *storage.WriteTx) error {
			var err error
			n, err = tx.Account(rep.AccountID).SealEarlierCommits(f, CompactionMaxRows)
			return err
		}); err != nil {
			return fmt.Errorf("ops: sealing the earlier commits: %w", err)
		}
		rep.Sealed += n
		if err := j.step("sealed"); err != nil {
			return err
		}
		if n < CompactionMaxRows {
			return nil
		}
	}
}

func (j DailyJob) step(name string) error {
	if j.fault != nil {
		return j.fault(name)
	}
	return nil
}
