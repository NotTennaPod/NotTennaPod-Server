package storage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"slices"
)

// Content-based restore detection and the access-removal journal (PROTOCOL
// §11.3).
//
// restore-state.json records every account's log head after each commit
// that moves one, before the commit's Write returns: nothing a client is
// answered depends on a commit the next start cannot check. A start whose
// database holds every recorded head (the same seq and digest, at the
// recorded epoch or later), or a later one on the same chain, lost nothing
// a device was told, whatever file it is: a copy, a moved data folder, a
// recreated volume. A database without a recorded head, with another digest
// at its seq, or at an earlier epoch is older than what the server served.
//
// The cost is one metadata write per commit that moves a head: a small file
// written, synced, renamed and its folder synced, after SQLite's own sync of
// the commit, outside the single writer (the next write transaction does not
// wait for it). Writes that move no head (activity stamps, sign-ins) write
// nothing.

// readHeads reads every account's log head.
func readHeads(ctx context.Context, q rowQuerier) (map[string]logHead, error) {
	rows, err := q.QueryContext(ctx, `SELECT account_id, log_id, epoch, head_seq, head_digest FROM account_logs`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]logHead{}
	for rows.Next() {
		var id string
		var h logHead
		var digest []byte
		if err := rows.Scan(&id, &h.LogID, &h.Epoch, &h.Seq, &digest); err != nil {
			return nil, err
		}
		h.Digest = hex.EncodeToString(digest)
		out[id] = h
	}
	return out, rows.Err()
}

// lacksHeads reports whether the database lacks a recorded head: an
// account it does not have, another log, an earlier epoch, a shorter log, or
// another commit at the recorded seq.
func lacksHeads(ctx context.Context, q rowQuerier, recorded map[string]logHead) (bool, error) {
	ids := make([]string, 0, len(recorded))
	for id := range recorded {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		want := recorded[id]
		var have logHead
		var headDigest []byte
		err := q.QueryRowContext(ctx, `SELECT log_id, epoch, head_seq, head_digest FROM account_logs WHERE account_id = ?`, id).
			Scan(&have.LogID, &have.Epoch, &have.Seq, &headDigest)
		if errors.Is(err, sql.ErrNoRows) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if have.LogID != want.LogID || have.Epoch < want.Epoch || have.Seq < want.Seq {
			return true, nil
		}
		wantDigest, err := hex.DecodeString(want.Digest)
		if err != nil || len(wantDigest) != 32 {
			return true, nil // unreadable: taken as not held
		}
		digest := headDigest
		if have.Seq != want.Seq {
			d, err := commitDigest(ctx, q, id, want.Seq) // seq 0: the empty log's digest
			if errors.Is(err, ErrNotFound) {
				return true, nil
			}
			if err != nil {
				return false, err
			}
			digest = d
		}
		if !bytes.Equal(digest, wantDigest) {
			return true, nil
		}
	}
	return false, nil
}

// ---- the journal

// addToJournal records an auth revision's access removals (none: the
// revision removed nothing the journal must name). A journal starts at the
// first revision whose removals it records: metadata without one claims no
// revision it did not see (a restore that keeps or carries credentials
// records none).
func addToJournal(st *restoreState, revision int64, entries []authEntry) {
	if st.AuthJournal == nil {
		if len(entries) == 0 {
			return
		}
		st.AuthJournal = &authJournal{From: revision - 1}
	}
	j := st.AuthJournal
	for _, e := range entries {
		e.Revision = revision
		j.Entries = append(j.Entries, e)
	}
	for len(j.Entries) > authJournalEntries {
		// The oldest revision goes whole, and the journal no longer covers it.
		r := j.Entries[0].Revision
		n := 0
		for n < len(j.Entries) && j.Entries[n].Revision == r {
			n++
		}
		j.Entries = slices.Delete(j.Entries, 0, n)
		j.From = max(j.From, r)
	}
}

// dropFromJournal withdraws a revision whose transaction certainly did not
// commit.
func dropFromJournal(st *restoreState, revision int64) bool {
	if st.AuthJournal == nil {
		return false
	}
	before := len(st.AuthJournal.Entries)
	st.AuthJournal.Entries = slices.DeleteFunc(st.AuthJournal.Entries, func(e authEntry) bool { return e.Revision == revision })
	return len(st.AuthJournal.Entries) != before
}

// accessLoss is what a transition removes from a database's credentials:
// every one (All), or those of the journal's entries a database at an older
// auth revision may have lost.
type accessLoss struct {
	All     bool
	Entries []authEntry
}

// lostAccess returns what a database at auth revision revision may have
// lost of the access removals the metadata knows (PROTOCOL §11.3): nothing
// when it holds every revision; the journal's later entries when the
// journal covers them; everything when there is no metadata or the journal
// does not reach back to it.
func lostAccess(st *restoreState, revision int64) accessLoss {
	if st == nil {
		return accessLoss{All: true}
	}
	if revision >= max(st.AuthRevision, st.PendingAuthRevision) {
		return accessLoss{}
	}
	j := st.AuthJournal
	if j == nil || j.From > revision {
		return accessLoss{All: true}
	}
	var out accessLoss
	for _, e := range j.Entries {
		if e.Revision > revision {
			out.Entries = append(out.Entries, e)
		}
	}
	return out
}

// removeLostAccess applies a journal's later entries to a transition's
// database (PROTOCOL §11.3, §17.15): the credentials each removed are ended,
// and so is each credential the entry lists as ended, whether the database
// holds it (perhaps under another binding: a browser's session it holds
// still unbound) or not (issued after the database was copied, it could
// otherwise be re-established); a revoked installation is revoked again; and
// an entry that covered a whole account raises the account's credential
// floor to its revision. It returns how many credentials it deleted. An
// unreadable entry deletes every credential.
func (w *WriteTx) removeLostAccess(loss accessLoss) (int64, error) {
	exec := func(q string, args ...any) (int64, error) {
		res, err := w.tx.ExecContext(w.ctx, q, args...)
		if err != nil {
			return 0, err
		}
		return res.RowsAffected()
	}
	all := loss.All
	for _, e := range loss.Entries {
		all = all || e.All
	}
	if all {
		return exec(`DELETE FROM auth_tokens`)
	}
	now := w.nowMillis()
	var total int64
	for _, e := range loss.Entries {
		cause := e.Cause
		if cause == "" {
			cause = "restore"
		}
		var ended []endedRef
		var err error
		switch {
		case e.Account == "":
			return exec(`DELETE FROM auth_tokens`) // unreadable: nothing is assumed
		case e.Hash != "":
			h, derr := hex.DecodeString(e.Hash)
			if derr != nil || len(h) != 32 {
				return exec(`DELETE FROM auth_tokens`)
			}
			ended, err = w.endCredentials(cause, `token_hash = ? AND account_id = ?`, h, e.Account)
		case e.Install != "" && e.Kind != "":
			ended, err = w.endCredentials(cause, `account_id = ? AND install_id = ? AND kind = ?`, e.Account, e.Install, e.Kind)
		case e.Install != "":
			ended, err = w.endCredentials(cause, `account_id = ? AND install_id = ?`, e.Account, e.Install)
		default:
			if ended, err = w.endCredentials(cause, `account_id = ?`, e.Account); err == nil {
				err = w.raiseAccountFloor(e.Account, e.Revision)
			}
		}
		if err != nil {
			return 0, err
		}
		total += int64(len(ended))
		for _, r := range e.Ended {
			h, derr := hex.DecodeString(r.Hash)
			if derr != nil || len(h) != 32 || (r.Kind != "device" && r.Kind != "web") {
				return exec(`DELETE FROM auth_tokens`)
			}
			held, err := w.endCredentials(cause, `token_hash = ? AND account_id = ?`, h, e.Account)
			if err != nil {
				return 0, err
			}
			total += int64(len(held))
			if err := w.recordEnded(h, e.Account, r.Kind, r.Install, r.ExpiresAt, now, cause); err != nil {
				return 0, err
			}
		}
		if e.Revoke && e.Install != "" {
			if _, err := exec(`UPDATE installations SET revoked_at = COALESCE(revoked_at, ?), revoke_cause = COALESCE(revoke_cause, ?)
				WHERE account_id = ? AND install_id = ?`, now, cause, e.Account, e.Install); err != nil {
				return 0, err
			}
		}
	}
	return total, nil
}

// readHeadsForMetadata reads the heads a commit records: after startup's
// detection, and in a transition.
func (w *WriteTx) readHeadsForMetadata() error {
	s := w.store
	if s.meta == nil || (!s.headsLive.Load() && w.transition == nil) {
		return nil
	}
	heads, err := readHeads(w.ctx, w.tx)
	if err != nil {
		return err
	}
	w.heads, w.gen = heads, s.writeGen.Add(1)
	return nil
}

// headsOfFile reads the heads of a closed database file (the restore
// procedure's swapped-in database).
func headsOfFile(ctx context.Context, path string) (map[string]logHead, error) {
	db, err := openReadOnly(path)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	return readHeads(ctx, db)
}
