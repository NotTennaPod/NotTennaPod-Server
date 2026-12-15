package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// The restore procedure's credentials (PROTOCOL §17.15): the rule is fixed
// when the transition step is recorded; with the pre-restore database
// readable and of this server, its credentials, ended credentials,
// installations' revocations and supersessions and account floors are
// carried, so nobody signs in again; undoing a Replace library also puts
// back what that Replace ended.

var credentialModeNames = map[credentialMode]string{credKeep: "keep", credJournal: "journal", credCarry: "carry", credDeleteAll: "delete"}

func (m credentialMode) String() string { return credentialModeNames[m] }

// planCredentials fixes the restore's credential rule: carry when the
// pre-restore database is readable and of this server; otherwise the
// detected-restore rule, under metadata this restore did not make itself.
// Every revision known counts: the metadata's (also one this restore made)
// and the pre-restore database's.
func (r *restorer) planCredentials(st *restoreState, p *restoreProgress, staged dbFacts, live liveDB) credentialPlan {
	carry := live.readable && live.creds != nil && live.facts.serverID == st.ServerID
	known := max(live.facts.authRevision, st.AuthRevision, st.PendingAuthRevision)
	if p.NewMetadata {
		return planCredentials(nil, staged.authRevision, known, carry)
	}
	return planCredentials(st, staged.authRevision, known, carry)
}

// recordedPlan is the plan the transition step recorded; a journal's entries
// are read again from the metadata, which nothing changes while the
// restore holds the data directory.
func recordedPlan(p *restoreProgress, st *restoreState, rB int64) (credentialPlan, error) {
	plan := credentialPlan{revision: p.AuthRevision, floor: p.Floor}
	switch p.Credentials {
	case "keep":
		plan.mode = credKeep
	case "carry":
		plan.mode = credCarry
	case "journal":
		plan.mode = credJournal
		plan.loss = lostAccess(st, rB)
	case "delete", "":
		// A restore recorded by an earlier server: every credential goes
		// unless its journal kept them, which its report shows.
		plan.mode = credDeleteAll
		if p.Credentials == "" {
			plan.floor = p.AuthRevision
		}
	default:
		return plan, fmt.Errorf("%w: unknown credential rule %q", ErrStateDamaged, p.Credentials)
	}
	return plan, nil
}

// liveCredentials are the pre-restore database's credentials and what
// decides them.
type liveCredentials struct {
	tokens        []tokenRow
	installations []installationRow
	ended         []endedRow
	floors        map[string]int64
}

type tokenRow struct {
	hash              []byte
	kind, account     string
	install           sql.NullString
	created, lastUsed int64
	expires           sql.NullInt64
}

type installationRow struct {
	account, install, nonce, name, platform, appVersion, caps string
	created, lastSeen                                         int64
	revoked                                                   sql.NullInt64
	createdFrom, supersededBy, pending, revokeCause           sql.NullString
}

type endedRow struct {
	hash          []byte
	account, kind string
	install       sql.NullString
	expires       sql.NullInt64
	ended         int64
	cause         string
}

// readLiveCredentials reads them, nil when the database cannot give them.
// A database from before ended credentials, floors and revocation causes
// has none of them.
func readLiveCredentials(ctx context.Context, db *sql.DB) *liveCredentials {
	out := &liveCredentials{floors: map[string]int64{}}
	rows, err := db.QueryContext(ctx, `SELECT token_hash, kind, account_id, install_id, created_at, last_used_at, expires_at FROM auth_tokens`)
	if err != nil {
		return nil
	}
	for rows.Next() {
		var t tokenRow
		if err := rows.Scan(&t.hash, &t.kind, &t.account, &t.install, &t.created, &t.lastUsed, &t.expires); err != nil {
			rows.Close()
			return nil
		}
		out.tokens = append(out.tokens, t)
	}
	if rows.Err() != nil {
		return nil
	}
	hasTable := func(name string) bool {
		var n int
		return db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?`, name).Scan(&n) == nil && n > 0
	}
	cause := "NULL"
	var n int
	if db.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_table_info('installations') WHERE name = 'revoke_cause'`).Scan(&n) == nil && n > 0 {
		cause = "revoke_cause"
	}
	rows, err = db.QueryContext(ctx, `SELECT account_id, install_id, instance_nonce, name, platform, app_version, capabilities, created_at, last_seen_at,
		revoked_at, created_from, superseded_by, pending_predecessor, `+cause+` FROM installations`)
	if err != nil {
		return nil
	}
	for rows.Next() {
		var i installationRow
		if err := rows.Scan(&i.account, &i.install, &i.nonce, &i.name, &i.platform, &i.appVersion, &i.caps, &i.created, &i.lastSeen,
			&i.revoked, &i.createdFrom, &i.supersededBy, &i.pending, &i.revokeCause); err != nil {
			rows.Close()
			return nil
		}
		out.installations = append(out.installations, i)
	}
	if rows.Err() != nil {
		return nil
	}
	if hasTable("ended_credentials") {
		rows, err = db.QueryContext(ctx, `SELECT token_hash, account_id, kind, install_id, expires_at, ended_at, cause FROM ended_credentials`)
		if err != nil {
			return nil
		}
		for rows.Next() {
			var e endedRow
			if err := rows.Scan(&e.hash, &e.account, &e.kind, &e.install, &e.expires, &e.ended, &e.cause); err != nil {
				rows.Close()
				return nil
			}
			out.ended = append(out.ended, e)
		}
		if rows.Err() != nil {
			return nil
		}
	}
	if hasTable("credential_floors") {
		rows, err = db.QueryContext(ctx, `SELECT account_id, floor FROM credential_floors`)
		if err != nil {
			return nil
		}
		for rows.Next() {
			var a string
			var f int64
			if err := rows.Scan(&a, &f); err != nil {
				rows.Close()
				return nil
			}
			out.floors[a] = f
		}
		if rows.Err() != nil {
			return nil
		}
	}
	return out
}

// carryCredentials replaces the staged copy's credentials with the
// pre-restore database's (PROTOCOL §17.15), for the accounts the backup
// holds: their device tokens and web sessions, every ended credential, each
// installation's revocation and supersession, and the account floors. An
// installation made after the backup is carried as an identity, with the
// restored (zero) transport state. Then, for each account whose Replace
// library this restore undoes, while the pre-restore database holds the
// account active with the backup's credentials version: the backup's
// credentials that Replace ended are put back (a web session whose row or
// claims have expired excepted) and their ended rows dropped, and the
// revocations with that Replace's cause are cleared.
func (w *WriteTx) carryCredentials(liveDB liveDB, undo map[string]string, revision int64) error {
	ctx, tx := w.ctx, w.tx
	live := liveDB.creds
	accounts := map[string]bool{}
	ids, err := queryStrings(ctx, tx, `SELECT account_id FROM accounts`)
	if err != nil {
		return err
	}
	for _, id := range ids {
		accounts[id] = true
	}
	// The backup's own credentials and logins, for an undo.
	backup := map[string][]tokenRow{}
	versions := map[string]int64{}
	for account := range undo {
		if !accounts[account] {
			continue
		}
		rows, err := tx.QueryContext(ctx, `SELECT token_hash, kind, account_id, install_id, created_at, last_used_at, expires_at FROM auth_tokens WHERE account_id = ?`, account)
		if err != nil {
			return err
		}
		for rows.Next() {
			var t tokenRow
			if err := rows.Scan(&t.hash, &t.kind, &t.account, &t.install, &t.created, &t.lastUsed, &t.expires); err != nil {
				rows.Close()
				return err
			}
			backup[account] = append(backup[account], t)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if l, err := loginByAccount(ctx, tx, account); err == nil {
			versions[account] = l.CredentialsVersion
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM auth_tokens`); err != nil {
		return err
	}
	for _, i := range live.installations {
		if !accounts[i.account] {
			continue
		}
		res, err := tx.ExecContext(ctx, `UPDATE installations SET revoked_at = ?, revoke_cause = ?, superseded_by = ?, pending_predecessor = ?
			WHERE account_id = ? AND install_id = ?`, i.revoked, i.revokeCause, i.supersededBy, i.pending, i.account, i.install)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 1 {
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO installations (account_id, install_id, instance_nonce, name, platform, app_version, capabilities,
				created_at, last_seen_at, revoked_at, created_from, superseded_by, pending_predecessor, revoke_cause)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			i.account, i.install, i.nonce, i.name, i.platform, i.appVersion, i.caps, i.created, i.lastSeen, i.revoked, i.createdFrom,
			i.supersededBy, i.pending, i.revokeCause); err != nil {
			return err
		}
	}
	insertToken := func(t tokenRow) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO auth_tokens (token_hash, kind, account_id, install_id, created_at, last_used_at, expires_at)
			VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (token_hash) DO NOTHING`, t.hash, t.kind, t.account, t.install, t.created, t.lastUsed, t.expires)
		return err
	}
	for _, t := range live.tokens {
		if accounts[t.account] {
			if err := insertToken(t); err != nil {
				return err
			}
		}
	}
	for _, e := range live.ended {
		if !accounts[e.account] {
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO ended_credentials (token_hash, account_id, kind, install_id, expires_at, ended_at, cause)
			VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (token_hash) DO NOTHING`, e.hash, e.account, e.kind, e.install, e.expires, e.ended, e.cause); err != nil {
			return err
		}
	}
	for account, floor := range live.floors {
		if err := w.raiseAccountFloor(account, floor); err != nil {
			return err
		}
	}
	// An account deleted after the backup comes back (disabled) without the
	// records of its credentials: none issued before its deletion, which
	// claim a revision below the restored one, is re-established.
	for account := range accounts {
		if _, ok := liveDB.states[account]; !ok {
			if err := w.raiseAccountFloor(account, revision); err != nil {
				return err
			}
		}
	}
	for account, importID := range undo {
		l, ok := liveDB.logins[account]
		if !accounts[account] || liveDB.states[account] != "active" || !ok || l.version != versions[account] {
			continue // a password change or reset, a disable or a deletion since: nothing is put back
		}
		cause := "replace:" + importID
		now := w.nowMillis()
		for _, t := range backup[account] {
			if t.kind == "web" && ((t.expires.Valid && t.expires.Int64 <= now) || t.created+WebSessionLifetime.Milliseconds() <= now) {
				continue
			}
			var n int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM ended_credentials WHERE token_hash = ? AND account_id = ? AND cause = ?`,
				t.hash, account, cause).Scan(&n); err != nil {
				return err
			}
			if n == 0 {
				continue
			}
			if err := insertToken(t); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM ended_credentials WHERE token_hash = ?`, t.hash); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE installations SET revoked_at = NULL, revoke_cause = NULL WHERE account_id = ? AND revoke_cause = ?`,
			account, cause); err != nil {
			return err
		}
	}
	return nil
}
