package storage

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Closure of a recovery after a restore (PROTOCOL §17.14): recovery_periods.

// RecoveryOpenFor is how much of the server's running time an account's
// recovery stays open (PROTOCOL §17.14).
const RecoveryOpenFor = 30 * 24 * time.Hour

// openRecoveries opens a recovery for every account (a restore transition's
// step, before it moves the accounts to the new epoch), with the restored
// head h_B.
func (w *WriteTx) openRecoveries(epoch int64) error {
	// A database of an earlier schema (an earlier server's restore) has none.
	if ok, err := hasTable(w.ctx, w.tx, "recovery_periods"); err != nil || !ok {
		return err
	}
	if _, err := w.tx.ExecContext(w.ctx, `INSERT OR REPLACE INTO recovery_periods (account_id, epoch, b_epoch, b_seq, opened_at)
		SELECT account_id, ?, epoch, head_seq, ? FROM account_logs`, epoch, w.nowMillis()); err != nil {
		return err
	}
	// The restored backup's time, from its marker (finish's report, §17.14).
	if ok, err := hasColumn(w.ctx, w.tx, "recovery_periods", "backup_time"); err != nil || !ok {
		return err
	}
	_, err := w.tx.ExecContext(w.ctx, `UPDATE recovery_periods SET backup_time = (SELECT json_extract(value, '$.taken_at') FROM server_meta
		WHERE key = 'backup' AND json_valid(value)) WHERE epoch = ?`, epoch)
	return err
}

// RecoveryPeriod is an account's latest recovery after a restore.
type RecoveryPeriod struct {
	Epoch      int64
	HB         Revision // the restored head
	BackupTime int64    // when the restored backup was taken (ms; 0: no backup record)
	OpenedAt   int64    // ms
	ClosedAt   int64    // ms; 0 while open
	ClosedBy   string
	Running    time.Duration // the server's running time since it opened (until it closed)
	Remaining  time.Duration // of the 30 running days, while open
}

// RecoveryPeriod reads the account's latest recovery (false: none since its
// library began).
func (r *ReadTx) RecoveryPeriod(accountID string, now int64) (RecoveryPeriod, bool, error) {
	var p RecoveryPeriod
	var closedAt, backupTime sql.NullInt64
	var by sql.NullString
	err := r.tx.QueryRowContext(r.ctx, `SELECT epoch, b_epoch, b_seq, opened_at, closed_at, closed_by, backup_time FROM recovery_periods
		WHERE account_id = ?`, accountID).Scan(&p.Epoch, &p.HB.Epoch, &p.HB.Seq, &p.OpenedAt, &closedAt, &by, &backupTime)
	if errors.Is(err, sql.ErrNoRows) {
		return RecoveryPeriod{}, false, nil
	} else if err != nil {
		return RecoveryPeriod{}, false, err
	}
	p.ClosedAt, p.ClosedBy, p.BackupTime = closedAt.Int64, by.String, backupTime.Int64
	end := now
	if closedAt.Valid {
		end = closedAt.Int64
	}
	down, err := r.Downtime(p.OpenedAt, end)
	if err != nil {
		return RecoveryPeriod{}, false, err
	}
	p.Running = time.Duration(end-p.OpenedAt)*time.Millisecond - down
	if !closedAt.Valid {
		p.Remaining = max(0, RecoveryOpenFor-p.Running)
	}
	return p, true, nil
}

func (a *AccountTx) closeRecovery(by string) (bool, error) {
	res, err := a.w.tx.ExecContext(a.w.ctx, `UPDATE recovery_periods SET closed_at = ?, closed_by = ? WHERE account_id = ? AND closed_at IS NULL`,
		a.w.nowMillis(), by, a.id)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// EndRecovery ends the account's open recovery by the owner's choice
// (PROTOCOL §17.14): F moves again once no derivation is pending. It
// reports whether one was open, and closes what CloseRecoveries closes.
func (s *Store) EndRecovery(ctx context.Context, accountID string) (bool, error) {
	ended, _, err := s.closeRecoveries(ctx, accountID)
	return ended, err
}

// CloseRecoveries closes every recovery open for 30 days of the server's
// running time whose account has no derivation pending (PROTOCOL §17.14).
// It returns the accounts it closed. The server runs it at start and on
// the running record's tick (KeepAlive), so a recovery closes by itself
// whether or not daily backups run.
func (s *Store) CloseRecoveries(ctx context.Context) ([]string, error) {
	_, closed, err := s.closeRecoveries(ctx, "")
	return closed, err
}

// closeRecoveries is the one way recoveries close: the owner's End of the
// account owner names (if any), then every recovery that has run its time,
// in one transaction; once none is open, the restore checkpoint goes (no
// derivation can start from it any more).
func (s *Store) closeRecoveries(ctx context.Context, owner string) (ended bool, closed []string, err error) {
	open := 0
	err = s.Write(ctx, func(w *WriteTx) error {
		ended, closed, open = false, nil, 0
		if ok, err := hasTable(w.ctx, w.tx, "recovery_periods"); err != nil || !ok {
			return err
		}
		if owner != "" {
			var err error
			if ended, err = w.Account(owner).closeRecovery("owner"); err != nil {
				return err
			}
		}
		ids, err := queryStrings(w.ctx, w.tx, `SELECT account_id FROM recovery_periods WHERE closed_at IS NULL ORDER BY account_id`)
		if err != nil {
			return err
		}
		now := w.nowMillis()
		for _, id := range ids {
			p, _, err := w.Reader().RecoveryPeriod(id, now)
			if err != nil {
				return err
			}
			_, pending, err := w.Account(id).PendingDerivation()
			if err != nil {
				return err
			}
			if p.Remaining > 0 || pending {
				open++
				continue
			}
			if _, err := w.Account(id).closeRecovery("time"); err != nil {
				return err
			}
			closed = append(closed, id)
		}
		return nil
	})
	if err != nil || open > 0 {
		return ended, closed, err
	}
	return ended, closed, s.RemoveRestoreCheckpoint()
}

// DailyHistory is the daily history step's last outcome for an account.
type DailyHistory struct {
	At     int64    // ms
	F      Revision // the recovery floor the replay base is at
	HeldBy string   // the entry that held F back ("" when none)
	Error  string   // why the step did not run
}

// NoteDailyCompaction adds to the account's daily history why the daily
// job did not compact it.
func (a *AccountTx) NoteDailyCompaction(why string) error {
	_, err := a.w.tx.ExecContext(a.w.ctx, `UPDATE daily_history SET error = CASE WHEN error = '' THEN ?2 ELSE error || '; ' || ?2 END
		WHERE account_id = ?1`, a.id, "compaction: "+why)
	return err
}

// PutDailyHistory records the account's daily history step.
func (a *AccountTx) PutDailyHistory(d DailyHistory) error {
	_, err := a.w.tx.ExecContext(a.w.ctx, `INSERT OR REPLACE INTO daily_history (account_id, at, f_epoch, f_seq, held_by, error) VALUES (?, ?, ?, ?, ?, ?)`,
		a.id, d.At, d.F.Epoch, d.F.Seq, d.HeldBy, d.Error)
	return err
}

// DailyHistory reads the account's last daily history step (false: none).
func (r *ReadTx) DailyHistory(accountID string) (DailyHistory, bool, error) {
	var d DailyHistory
	err := r.tx.QueryRowContext(r.ctx, `SELECT at, f_epoch, f_seq, held_by, error FROM daily_history WHERE account_id = ?`, accountID).
		Scan(&d.At, &d.F.Epoch, &d.F.Seq, &d.HeldBy, &d.Error)
	if errors.Is(err, sql.ErrNoRows) {
		return DailyHistory{}, false, nil
	}
	return d, err == nil, err
}

// Reader reads through the write transaction's snapshot.
func (w *WriteTx) Reader() *ReadTx { return &ReadTx{ctx: w.ctx, tx: w.tx} }
