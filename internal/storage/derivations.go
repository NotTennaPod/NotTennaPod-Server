package storage

import (
	"context"
	"database/sql"
	"errors"
)

// Pending derivations (PROTOCOL §17.14; migration 0034): an account whose
// archive holds entries its derived state does not show yet, until a staged
// derivation publishes them.

// PendingDerivation is an account's pending derivation.
type PendingDerivation struct {
	Mark        int64 // counts the changes that asked for it
	Resolutions bool  // the end steps it runs
	Unify       bool
	Since       int64 // when the first of them came (ms)
	Joined      bool  // held entries wait for its commit (HoldJoins)
}

// MarkDerivation records that the account needs a derivation (and, when
// set, the end steps it runs), in the caller's transaction.
func (a *AccountTx) MarkDerivation(resolutions, unify bool, now int64) error {
	_, err := a.w.tx.ExecContext(a.w.ctx, `INSERT INTO derivations (account_id, mark, resolutions, unify, since) VALUES (?1, 1, ?2, ?3, ?4)
		ON CONFLICT (account_id) DO UPDATE SET mark = mark + 1, resolutions = MAX(resolutions, excluded.resolutions), unify = MAX(unify, excluded.unify)`,
		a.id, resolutions, unify, now)
	return err
}

// PendingDerivation reads the account's pending derivation (false: none).
func (a *AccountTx) PendingDerivation() (PendingDerivation, bool, error) {
	return pendingDerivation(a.w.ctx, a.w.tx, a.id)
}

// PendingDerivation reads the account's pending derivation in a snapshot.
func (a *AccountReader) PendingDerivation() (PendingDerivation, bool, error) {
	return pendingDerivation(a.r.ctx, a.r.tx, a.id)
}

func pendingDerivation(ctx context.Context, q rowQuerier, account string) (PendingDerivation, bool, error) {
	var p PendingDerivation
	err := q.QueryRowContext(ctx, `SELECT mark, resolutions, unify, since, joined IS NOT NULL FROM derivations WHERE account_id = ?`, account).
		Scan(&p.Mark, &p.Resolutions, &p.Unify, &p.Since, &p.Joined)
	if errors.Is(err, sql.ErrNoRows) {
		return PendingDerivation{}, false, nil
	}
	return p, err == nil, err
}

// ClearDerivation removes the account's pending derivation if no change
// asked for one after mark (the published derivation's); it reports whether
// it did.
func (a *AccountTx) ClearDerivation(mark int64) (bool, error) {
	res, err := a.w.tx.ExecContext(a.w.ctx, `DELETE FROM derivations WHERE account_id = ? AND mark <= ?`, a.id, mark)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// PendingDerivations lists the accounts with a pending derivation.
func (s *Store) PendingDerivations(ctx context.Context) ([]string, error) {
	var out []string
	err := s.Read(ctx, func(r *ReadTx) error {
		var err error
		out, err = queryStrings(ctx, r.tx, `SELECT account_id FROM derivations ORDER BY account_id`)
		return err
	})
	return out, err
}

// RebuildCost estimates a derivation of the account: its archived entries,
// and the concentration of its scopes (the sum over scopes of their
// contributions squared: a refold reads its whole scope, so a long history
// in one episode costs quadratically).
func (a *AccountTx) RebuildCost() (entries, concentration int64, err error) {
	return rebuildCost(a.w.ctx, a.w.tx, a.id)
}

func rebuildCost(ctx context.Context, q rowQuerier, account string) (entries, concentration int64, err error) {
	if err = q.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM facts WHERE account_id = ?1) + (SELECT COUNT(*) FROM decisions WHERE account_id = ?1)`,
		account).Scan(&entries); err != nil {
		return 0, 0, err
	}
	err = q.QueryRowContext(ctx, `SELECT COALESCE(SUM(n * n), 0) FROM (SELECT COUNT(*) AS n FROM contributions WHERE account_id = ? GROUP BY scope)`,
		account).Scan(&concentration)
	return entries, concentration, err
}

// EntriesBetween counts the archive's entries received after after and at
// or before through, and their bodies' bytes (a derivation's final attempt
// replays at most a budget of them while it holds the writer).
func (a *AccountTx) EntriesBetween(after, through Revision) (entries, bytes int64, err error) {
	q, args := positionRange(&after, &through)
	var fn, fb, dn, db int64
	if err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT COUNT(*), COALESCE(SUM(length(fact)), 0) FROM `+a.archive("facts")+` WHERE account_id = ?`+q,
		append([]any{a.id}, args...)...).Scan(&fn, &fb); err != nil {
		return 0, 0, err
	}
	if err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT COUNT(*), COALESCE(SUM(length(decision)), 0) FROM `+a.archive("decisions")+` WHERE account_id = ?`+q,
		append([]any{a.id}, args...)...).Scan(&dn, &db); err != nil {
		return 0, 0, err
	}
	return fn + dn, fb + db, nil
}

// AccountID is the transaction's account.
func (a *AccountTx) AccountID() string { return a.id }

// EndDerivation ends a recovery-mode derivation of the account in the
// transaction that publishes it: it records where it published (at the
// commit it appended, or at the next one when it appends none; a library
// whose last derivation published after its base's F is not settled,
// PROTOCOL §17.15) and notes what the account holds back (NoteHeldBack).
func (a *AccountTx) EndDerivation() error {
	h, err := a.Head()
	if err != nil {
		return err
	}
	at := Revision{Epoch: h.Epoch, Seq: h.Seq}
	if !a.appended {
		at.Seq++
	}
	if err := a.execOne(`UPDATE account_logs SET derived_epoch = ?, derived_seq = ? WHERE account_id = ?`, at.Epoch, at.Seq, a.id); err != nil {
		return err
	}
	return a.NoteHeldBack()
}

// LastDerivation is the position the account's last recovery-mode
// derivation published at (false: none since its library began).
func (a *AccountTx) LastDerivation() (Revision, bool, error) {
	var e, s sql.NullInt64
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT derived_epoch, derived_seq FROM account_logs WHERE account_id = ?`, a.id).Scan(&e, &s)
	if errors.Is(err, sql.ErrNoRows) {
		return Revision{}, false, nil
	}
	return Revision{Epoch: e.Int64, Seq: s.Int64}, err == nil && e.Valid, err
}
