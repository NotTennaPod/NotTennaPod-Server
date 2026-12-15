package storage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
)

// Library imports (PROTOCOL §11.5).

// Import is an account's library import.
type Import struct {
	AccountID, ImportID string
	Kind                string // android_db or opml
	Fingerprint         string // SHA-256 of the file, lowercase hex
	Size                int64
	FileName            string
	Status              string // uploading, processing, published or failed
	Reason              string // a failure's reason
	Epoch               int64  // the account's epoch when reserved
	Incarnation         string // the server's incarnation when reserved
	Progress            int    // podcasts applied in staging
	Result              string // the published result (canonical JSON)
	CreatedAt           int64
	UpdatedAt           int64
	// Replace library (PROTOCOL §17.16): the import replaces the account's
	// library with a new one, LogID, chosen when it is reserved. LogID is
	// also the library a published import went into.
	Replaces bool
	LogID    string
	// Phase is a replace's publication step: "" before its fence,
	// ReplaceBackingUp once the fence holds the account at PreHead (H_pre),
	// ReplacePublishing once the pre-replace backup PreBackup is taken.
	Phase     string
	PreHead   *Head
	PreBackup string // the pre-replace backup folder's name
	// ReplacingInstall is the browser installation that confirmed the
	// replace: publication ends its sessions as a re-binding.
	ReplacingInstall string
}

// A replace's publication steps (Import.Phase).
const (
	ReplaceBackingUp  = "backing_up"
	ReplacePublishing = "publishing"
)

// head is a recorded head as the log's.
func (h logHead) head() (*Head, error) {
	d, err := hex.DecodeString(h.Digest)
	if err != nil {
		return nil, err
	}
	return &Head{LogID: h.LogID, Epoch: h.Epoch, Seq: h.Seq, Digest: d}, nil
}

// Errors of ReserveImport.
var (
	ErrImportExists    = errors.New("storage: another import is reserved or published in this account")
	ErrAccountNotEmpty = errors.New("storage: the account already has a library")
)

const importColumns = `account_id, import_id, kind, fingerprint, size, file_name, status, COALESCE(reason, ''), epoch, incarnation, progress,
	COALESCE(result, ''), created_at, updated_at, ` + importReplaceColumns

// importReplaceColumns are a replace's columns (Import.Replaces on).
const importReplaceColumns = `replaces, COALESCE(log_id, ''), COALESCE(phase, ''), COALESCE(pre_head, ''), COALESCE(pre_backup, ''),
	COALESCE(replacing_install, '')`

func scanImport(row interface{ Scan(...any) error }) (Import, error) {
	var im Import
	var pre string
	err := row.Scan(&im.AccountID, &im.ImportID, &im.Kind, &im.Fingerprint, &im.Size, &im.FileName, &im.Status, &im.Reason, &im.Epoch,
		&im.Incarnation, &im.Progress, &im.Result, &im.CreatedAt, &im.UpdatedAt, &im.Replaces, &im.LogID, &im.Phase, &pre, &im.PreBackup,
		&im.ReplacingInstall)
	if errors.Is(err, sql.ErrNoRows) {
		return Import{}, ErrNotFound
	}
	if err == nil && pre != "" {
		var h logHead
		if err = json.Unmarshal([]byte(pre), &h); err == nil {
			im.PreHead, err = h.head()
		}
	}
	return im, err
}

// Empty reports whether the account has no library: no facts and no
// decisions (PROTOCOL §5 note: logins, installations and sessions don't
// count).
func (a *AccountTx) Empty() (bool, error) {
	var has bool
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT EXISTS (SELECT 1 FROM facts WHERE account_id = ?) OR EXISTS (SELECT 1 FROM decisions WHERE account_id = ?)`,
		a.id, a.id).Scan(&has)
	return !has, err
}

// ReserveImport claims the account for an import in one transaction
// (PROTOCOL §5: atomicity; §17.16). The same file as the account's import in
// progress returns that import (created false); any other import in progress
// is ErrImportExists. A plain import needs an empty account
// (ErrAccountNotEmpty), and the same file as the import its library came
// from returns that import. A replace is always a new import, with the new
// library it will publish.
func (a *AccountTx) ReserveImport(im Import) (Import, bool, error) {
	cur, err := scanImport(a.w.tx.QueryRowContext(a.w.ctx, `SELECT `+importColumns+` FROM imports
		WHERE account_id = ? AND status IN ('uploading', 'processing')`, a.id))
	switch {
	case err == nil && cur.Fingerprint == im.Fingerprint && cur.Kind == im.Kind && cur.Replaces == im.Replaces:
		return cur, false, nil
	case err == nil:
		return cur, false, ErrImportExists
	case !errors.Is(err, ErrNotFound):
		return Import{}, false, err
	}
	head, err := a.Head()
	if err != nil {
		return Import{}, false, err
	}
	if im.Replaces {
		im.LogID = contract.NewUUID()
	} else {
		pub, err := scanImport(a.w.tx.QueryRowContext(a.w.ctx, `SELECT `+importColumns+` FROM imports
			WHERE account_id = ? AND status = 'published' AND log_id = ?`, a.id, head.LogID))
		switch {
		case err == nil && pub.Fingerprint == im.Fingerprint && pub.Kind == im.Kind:
			return pub, false, nil
		case err == nil:
			return pub, false, ErrImportExists
		case !errors.Is(err, ErrNotFound):
			return Import{}, false, err
		}
		empty, err := a.Empty()
		if err != nil {
			return Import{}, false, err
		}
		if !empty {
			return Import{}, false, ErrAccountNotEmpty
		}
		im.LogID = ""
	}
	var incarnation string
	if err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT COALESCE((SELECT value FROM server_meta WHERE key = 'incarnation'), '')`).Scan(&incarnation); err != nil {
		return Import{}, false, err
	}
	now := a.w.nowMillis()
	im.AccountID, im.Status, im.Epoch, im.Incarnation, im.CreatedAt, im.UpdatedAt = a.id, "uploading", head.Epoch, incarnation, now, now
	_, err = a.w.tx.ExecContext(a.w.ctx, `INSERT INTO imports (account_id, import_id, kind, fingerprint, size, file_name, status, epoch, incarnation,
		created_at, updated_at, replaces, log_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULLIF(?, ''))`,
		a.id, im.ImportID, im.Kind, im.Fingerprint, im.Size, im.FileName, im.Status, im.Epoch, im.Incarnation, now, now, im.Replaces, im.LogID)
	return im, err == nil, err
}

// Import returns one of the account's imports.
func (a *AccountTx) Import(importID string) (Import, error) {
	return scanImport(a.w.tx.QueryRowContext(a.w.ctx, `SELECT `+importColumns+` FROM imports WHERE account_id = ? AND import_id = ?`, a.id, importID))
}

// ImportIDs lists the account's imports, whatever their status: deleting
// the account removes their files.
func (a *AccountTx) ImportIDs() ([]string, error) {
	rows, err := a.w.tx.QueryContext(a.w.ctx, `SELECT import_id FROM imports WHERE account_id = ? ORDER BY import_id`, a.id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// Import returns one of the account's imports.
func (a *AccountReader) Import(importID string) (Import, error) {
	return scanImport(a.r.tx.QueryRowContext(a.r.ctx, `SELECT `+importColumns+` FROM imports WHERE account_id = ? AND import_id = ?`, a.id, importID))
}

// importStateColumns are importColumns without the result, which can be as
// long as the library: its state is answered without it.
const importStateColumns = `account_id, import_id, kind, fingerprint, size, file_name, status, COALESCE(reason, ''), epoch, incarnation, progress,
	'', created_at, updated_at, ` + importReplaceColumns

// ImportState returns one of the account's imports without its result (a
// progress poll's read, whose cost never grows with the library).
func (a *AccountReader) ImportState(importID string) (Import, error) {
	return scanImport(a.r.tx.QueryRowContext(a.r.ctx, `SELECT `+importStateColumns+` FROM imports WHERE account_id = ? AND import_id = ?`, a.id, importID))
}

// CurrentImport returns the account's live import, else its latest failed
// one (ErrNotFound for none).
func (a *AccountReader) CurrentImport() (Import, error) {
	return scanImport(a.r.tx.QueryRowContext(a.r.ctx, `SELECT `+importColumns+` FROM imports WHERE account_id = ?
		ORDER BY status = 'failed', updated_at DESC, import_id LIMIT 1`, a.id))
}

// ImportHolds reports that an import holds the account: a plain import
// while it is reserved (the empty account is its until it publishes or
// fails, PROTOCOL §11.5), a replace while its fence holds (PROTOCOL §17.16).
// Every write into the account waits meanwhile; reads go on.
func (a *AccountTx) ImportHolds() (bool, error) {
	var held bool
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT EXISTS (SELECT 1 FROM imports WHERE account_id = ? AND status IN ('uploading', 'processing')
		AND (replaces = 0 OR phase IS NOT NULL))`, a.id).Scan(&held)
	return held, err
}

// ErrImportHolds refuses a commit into an account an import holds
// (ImportHolds): it waits (503 server_busy) until the import publishes or
// fails.
var ErrImportHolds = errors.New("storage: an import holds the account")

// fence refuses a write into the account's log or archive while an import
// holds it: every commit (AppendCommit) and every join a staged derivation
// holds for its commit (HoldJoins). A plain import's and a replace's own
// publication copy their staged commits and pass. A replay base or a
// derivation's staging file holds no account's live log.
func (a *AccountTx) fence() error {
	if a.IsBase() {
		return nil
	}
	if held, err := a.ImportHolds(); err != nil {
		return err
	} else if held {
		return ErrImportHolds
	}
	return nil
}

// ConfirmReplace records the browser installation that confirmed a
// replace (PROTOCOL §17.16).
func (a *AccountTx) ConfirmReplace(importID, installID string) error {
	return a.execOne(`UPDATE imports SET replacing_install = ? WHERE account_id = ? AND import_id = ? AND replaces = 1`, installID, a.id, importID)
}

// FenceReplace sets a processing replace's fence (PROTOCOL §17.16, step
// 3.1): from this transaction on, every write into the account waits, and
// the account's head is recorded as H_pre, the exact cut its pre-replace
// backup holds. A fence already set is returned as it is (a resumed
// publication).
func (a *AccountTx) FenceReplace(importID string) (Import, error) {
	im, err := a.Import(importID)
	if err != nil {
		return im, err
	}
	if im.Status != "processing" || !im.Replaces {
		return im, ErrImportChanged
	}
	if im.Phase != "" {
		return im, nil
	}
	head, err := a.Head()
	if err != nil {
		return im, err
	}
	pre, err := json.Marshal(logHead{LogID: head.LogID, Epoch: head.Epoch, Seq: head.Seq, Digest: hex.EncodeToString(head.Digest)})
	if err != nil {
		return im, err
	}
	if err := a.execOne(`UPDATE imports SET phase = ?, pre_head = ?, updated_at = ? WHERE account_id = ? AND import_id = ?`,
		ReplaceBackingUp, string(pre), a.w.nowMillis(), a.id, importID); err != nil {
		return im, err
	}
	im.Phase, im.PreHead = ReplaceBackingUp, &head
	return im, nil
}

// ReplaceBackedUp records a fenced replace's pre-replace backup (step 3.2):
// the replace publishes next.
func (a *AccountTx) ReplaceBackedUp(importID, backup string) error {
	return a.execOne(`UPDATE imports SET phase = ?, pre_backup = ?, updated_at = ? WHERE account_id = ? AND import_id = ? AND status = 'processing'
		AND phase = ?`, ReplacePublishing, backup, a.w.nowMillis(), a.id, importID, ReplaceBackingUp)
}

// SetImportStatus moves an import on; a failure releases the reservation.
func (a *AccountTx) SetImportStatus(importID, status, reason string) error {
	var r any
	if reason != "" {
		r = reason
	}
	return a.execOne(`UPDATE imports SET status = ?, reason = ?, updated_at = ? WHERE account_id = ? AND import_id = ?`,
		status, r, a.w.nowMillis(), a.id, importID)
}

// SetImportProgress records how many podcasts staging has applied.
func (a *AccountTx) SetImportProgress(importID string, n int) error {
	return a.execOne(`UPDATE imports SET progress = ?, updated_at = ? WHERE account_id = ? AND import_id = ?`, n, a.w.nowMillis(), a.id, importID)
}

// UnfinishedImports lists every import still uploading or processing, in
// every account (startup resumes or fails them, PROTOCOL §11.5).
func (s *Store) UnfinishedImports(ctx context.Context) ([]Import, error) {
	rows, err := s.reader.QueryContext(ctx, `SELECT `+importColumns+` FROM imports WHERE status IN ('uploading', 'processing') ORDER BY created_at, import_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Import
	for rows.Next() {
		im, err := scanImport(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, im)
	}
	return out, rows.Err()
}

// FailUnfinishedImports marks every import still uploading or processing as
// failed (interrupted_by_restore) and releases its reservation; a restore
// transition calls it (PROTOCOL §11).
func (w *WriteTx) FailUnfinishedImports() error {
	_, err := w.tx.ExecContext(w.ctx, `UPDATE imports SET status = 'failed', reason = 'interrupted_by_restore', updated_at = ?
		WHERE status IN ('uploading', 'processing')`, w.nowMillis())
	return err
}

// MirrorAccount creates, in a staging database, the account an import
// targets with its IDs and its log's head, so staged commits chain from that
// head (PROTOCOL §11.5).
func (w *WriteTx) MirrorAccount(accountID, namespace string, head Head) error {
	if _, err := w.tx.ExecContext(w.ctx, "INSERT INTO accounts (account_id, namespace, state, created_at) VALUES (?, ?, 'active', ?)",
		accountID, namespace, w.nowMillis()); err != nil {
		return err
	}
	_, err := w.tx.ExecContext(w.ctx, "INSERT INTO account_logs (account_id, log_id, epoch, head_seq, head_digest) VALUES (?, ?, ?, ?, ?)",
		accountID, head.LogID, head.Epoch, head.Seq, head.Digest)
	return err
}

// importTables are the library tables publication copies from the staging
// database, parents first (PROTOCOL §11.5). Every account-scoped table is in
// exactly one of importTables, lineageTables and accountTables
// (TestImportTablesCoverEveryAccountTable).
var importTables = []string{
	"causal_nodes", "causal_edges", "node_order", "facts", "superseded_receipts", "author_positions", "decisions", "log_commits", "seals",
	"podcasts", "generations", "podcast_aliases", "episodes", "contributions", "records", "secrets",
	"listening_sessions", "listening_facts", "queue_frontier", "queue_steps", "queue_events", "queue_keys", "causal_frontier",
	"fact_authors", "author_lineage", "session_continuations", "session_facts",
	"feed_responses", "catalog_items", "generation_population", "generation_joins", "refresh_schedule",
	"identity_occurrences", "identity_aliases", "identity_disputes", "identity_releases", "identity_release_additions", "episode_merges",
	"podcast_merges", "id_keys", "catalog_values", "no_media_evidence", "cut_uncovered", "record_changes",
}

// lineageTables are the state of the account's library that publication
// never copies: devices' transport, recoveries, compaction, the replay base
// and derivations. They belong to one library: a replace deletes them with
// the library (PROTOCOL §17.16).
var lineageTables = []string{"transport_slots", "push_parts", "recoveries", "recovery_frames", "recovery_jobs", "compaction_state",
	"compaction_runs", "node_compaction", "base_position", "base_waiting", "base_reads", "base_consumed", "base_advance", "commit_index",
	"derivations", "recovery_periods", "daily_history", "joined_facts", "joined_decisions", "joined_superseded_receipts"}

// accountTables are the account's own: its identity, administrative and
// authentication state and the imports themselves stay as the live database
// has them, whatever an import publishes; only the log head moves. The read
// model's capture clock and stamps are the live database's own: publication
// raises the clock's generation.
var accountTables = []string{"accounts", "account_logs", "account_logins", "installations", "auth_tokens", "ended_credentials", "credential_floors",
	"imports", "view_clock", "view_changes"}

// ErrImportChanged reports that the target account changed since staging
// began (its head moved, it gained a library, or the import is no longer
// processing), or that a replace's fence no longer holds its head: the
// import fails.
var ErrImportChanged = errors.New("storage: the account changed since the import was staged")

var publishMu sync.Mutex

// PublishImport makes a staged import the account's library in one
// transaction (PROTOCOL §5 atomicity; §11.5). base is the head staging
// began from. A plain import requires the account's head to be base, the
// account to be empty and the import to be processing; it copies the staged
// account's rows of every importTables table and its commits after base and
// moves the head to the staged head. A replace (PROTOCOL §17.16, step 3.3)
// requires its fence to hold the account at H_pre with its pre-replace
// backup taken, and base to be its new library's empty log: it deletes the
// account's library and its lineage state, gives the account the new
// library with the staged commits, revokes every installation and ends every
// credential with the cause replace:<import_id> (the confirming browser's
// sessions as rebind), and clears the fence. Either marks the import
// published with its result.
func (s *Store) PublishImport(ctx context.Context, staging, accountID, importID string, base Head, result string) error {
	if err := s.publishImport(ctx, staging, accountID, importID, base, result); err != nil {
		return err
	}
	// The publication wrote about the whole library to the log. The
	// checkpoint runs once the publication lock is free: a staged rebuild
	// waiting for it holds its account's exclusion (PROTOCOL §14).
	s.CheckpointWAL(ctx, "import")
	return nil
}

func (s *Store) publishImport(ctx context.Context, staging, accountID, importID string, base Head, result string) error {
	publishMu.Lock()
	defer publishMu.Unlock()
	if s.closed.Load() {
		return ErrClosed
	}
	// ATTACH is refused inside a transaction; the writer pool has one
	// connection, so the attachment holds for the write below.
	if _, err := s.writer.ExecContext(ctx, "ATTACH DATABASE ? AS staging", staging); err != nil {
		return fmt.Errorf("storage: attaching the staged import: %w", err)
	}
	defer s.writer.ExecContext(context.Background(), "DETACH DATABASE staging")
	return s.Write(ctx, func(tx *WriteTx) error {
		if _, err := tx.tx.ExecContext(ctx, "PRAGMA defer_foreign_keys = ON"); err != nil {
			return err
		}
		var mainVersion, stagedVersion int
		if err := tx.tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(version), 0) FROM main.schema_migrations").Scan(&mainVersion); err != nil {
			return err
		}
		if err := tx.tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(version), 0) FROM staging.schema_migrations").Scan(&stagedVersion); err != nil {
			return err
		}
		if mainVersion != stagedVersion {
			return fmt.Errorf("%w: staged with schema %d, live %d", ErrImportChanged, stagedVersion, mainVersion)
		}
		tx.markChanged(accountID) // the account's log advances: wake its listeners (PROTOCOL §12)
		acct := tx.Account(accountID)
		head, err := acct.Head()
		if err != nil {
			return err
		}
		im, err := acct.Import(importID)
		if err != nil {
			return err
		}
		if im.Status != "processing" {
			return ErrImportChanged
		}
		if im.Replaces {
			if im.Phase != ReplacePublishing || im.PreHead == nil || !sameHead(head, *im.PreHead) || base.LogID != im.LogID || base.Seq != 0 ||
				base.Epoch != head.Epoch {
				return ErrImportChanged
			}
		} else {
			if !sameHead(head, base) {
				return ErrImportChanged
			}
			if empty, err := acct.Empty(); err != nil {
				return err
			} else if !empty {
				return ErrImportChanged
			}
		}
		var staged Head
		if err := tx.tx.QueryRowContext(ctx, `SELECT log_id, epoch, head_seq, head_digest FROM staging.account_logs WHERE account_id = ?`, accountID).
			Scan(&staged.LogID, &staged.Epoch, &staged.Seq, &staged.Digest); err != nil {
			return fmt.Errorf("storage: the staged import has no account: %w", err)
		}
		if staged.LogID != base.LogID || staged.Epoch != base.Epoch || staged.Seq < base.Seq {
			return ErrImportChanged
		}
		// The copy is a bulk rewrite of the account's view inputs.
		if err := tx.SuspendViewCapture(accountID); err != nil {
			return err
		}
		// The library a replace replaces goes, with its lineage's state; a
		// plain import's empty account keeps its devices' transport and
		// loses only a replay base's state. Either base's file a start
		// removes.
		if im.Replaces {
			for _, table := range slices.Backward(slices.Concat(importTables, lineageTables)) {
				if _, err := tx.tx.ExecContext(ctx, `DELETE FROM main.`+table+` WHERE account_id = ?`, accountID); err != nil {
					return fmt.Errorf("storage: clearing %s: %w", table, err)
				}
			}
			tx.keepHeldBack(accountID, HeldBack{}) // its entries went with the library
		} else if err := acct.DropBaseState(); err != nil {
			return err
		}
		for _, table := range importTables {
			q := `INSERT INTO main.` + table + ` SELECT * FROM staging.` + table + ` WHERE account_id = ?`
			args := []any{accountID}
			if table == "log_commits" || table == "seals" {
				q += ` AND seq > ?`
				args = append(args, base.Seq)
			}
			if _, err := tx.tx.ExecContext(ctx, q, args...); err != nil {
				return fmt.Errorf("storage: publishing %s: %w", table, err)
			}
		}
		// A new library starts without a derivation (PROTOCOL §17.15), and
		// its change positions with its first commit (§17.11).
		if err := acct.execOne(`UPDATE account_logs SET log_id = ?, head_seq = ?, head_digest = ?, derived_epoch = CASE WHEN ? THEN NULL ELSE derived_epoch END,
			derived_seq = CASE WHEN ? THEN NULL ELSE derived_seq END, changes_from = CASE WHEN ? THEN 0 ELSE changes_from END WHERE account_id = ?`,
			staged.LogID, staged.Seq, staged.Digest, im.Replaces, im.Replaces, im.Replaces, accountID); err != nil {
			return err
		}
		if im.Replaces {
			// The devices' transport was the earlier library's.
			if _, err := tx.tx.ExecContext(ctx, `UPDATE installations SET consumed_seq = 0 WHERE account_id = ?`, accountID); err != nil {
				return err
			}
			if err := acct.signOutForReplace(importID, im.ReplacingInstall); err != nil {
				return err
			}
		}
		return acct.execOne(`UPDATE imports SET status = 'published', result = ?, log_id = ?, phase = NULL, updated_at = ? WHERE account_id = ? AND import_id = ?`,
			result, staged.LogID, s.nowMillis(), accountID, importID)
	})
}

// sameHead reports whether two heads are the same commit of the same log.
func sameHead(a, b Head) bool {
	return a.LogID == b.LogID && a.Epoch == b.Epoch && a.Seq == b.Seq && bytes.Equal(a.Digest, b.Digest)
}

// signOutForReplace ends the account's access for a replace's publication
// (PROTOCOL §17.15, §17.16): the confirming browser's sessions end as a
// re-binding (cause rebind), which an undo never puts back; then every
// installation is revoked and every other device token and web session ended
// with the cause replace:<import_id>, which an undo by restore puts back
// while the login is unchanged. Each removal is journalled and raises the
// auth revision.
func (a *AccountTx) signOutForReplace(importID, replacingInstall string) error {
	cause := "replace:" + importID
	if replacingInstall != "" {
		if err := a.DeleteInstallationCredentialsOfKind(replacingInstall, "web", "rebind"); err != nil {
			return err
		}
	}
	installs, err := a.Installations()
	if err != nil {
		return err
	}
	for _, i := range installs {
		if i.RevokedAt == nil {
			if err := a.RevokeInstallationFor(i.InstallID, cause); err != nil {
				return err
			}
		}
	}
	// Sessions of browsers that signed in and never registered.
	ended, err := a.w.endCredentials(cause, `account_id = ? AND install_id IS NULL`, a.id)
	if err != nil {
		return err
	}
	for _, e := range ended {
		a.w.markAuthChange(authEntry{Account: a.id, Hash: e.Hash, Kind: e.Kind, Cause: cause, Ended: []endedRef{e}})
	}
	return nil
}

// SetMeta writes a server_meta value (a staging database records the head
// its import began from).
func (w *WriteTx) SetMeta(key, value string) error {
	_, err := w.tx.ExecContext(w.ctx, `INSERT INTO server_meta (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value`, key, value)
	return err
}

// Meta reads a server_meta value ("" when absent).
func (s *Store) Meta(ctx context.Context, key string) (string, error) {
	var v string
	err := s.reader.QueryRowContext(ctx, `SELECT COALESCE((SELECT value FROM server_meta WHERE key = ?), '')`, key).Scan(&v)
	return v, err
}

// DecisionsOfType returns the account's decisions of one type, canonical
// bytes in rank order.
func (a *AccountReader) DecisionsOfType(decisionType string) ([][]byte, error) {
	rows, err := a.r.tx.QueryContext(a.r.ctx, `SELECT decision FROM decisions WHERE account_id = ? AND decision_type = ? ORDER BY epoch, seq, decision_id`,
		a.id, decisionType)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out [][]byte
	for rows.Next() {
		var d []byte
		if err := rows.Scan(&d); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// Namespace returns the account's namespace.
func (a *AccountReader) Namespace() (string, error) {
	var ns string
	err := a.r.tx.QueryRowContext(a.r.ctx, `SELECT namespace FROM accounts WHERE account_id = ?`, a.id).Scan(&ns)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNoAccount
	}
	return ns, err
}
