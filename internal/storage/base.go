package storage

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/private"
)

// The replay base (PROTOCOL §17.13): the state a recovery-mode replay of an
// account's archive has after every entry at or before F, in its own file
// per library, bases/<account_id>/<log_id>.db. A base file is a database of
// this schema that holds only the account's derived rows and its replay
// state (base_*); its archive is the main file, attached as "arch". A base
// store reads the archive only through the accessors below, which name
// arch's tables: every other read of an archive table (or of the log) in a
// base store's transaction fails, because a fence of temporary views
// shadows those tables (fenceArchive), so a replay that reads the archive
// any other way never builds a base.

// basesDir is the data directory's folder of replay bases.
const basesDir = "bases"

// archiveFenced are the tables a base store's transactions may not read
// except through an archive accessor: the archive, the log and its commit
// index, the no-media evidence compaction keeps, and everything about
// devices, credentials, recoveries and imports (none of it replay state).
var archiveFenced = []string{"facts", "superseded_receipts", "transport_slots", "installations", "account_logs", "log_commits", "commit_index",
	"no_media_evidence", "seals", "recoveries", "recovery_periods", "recovery_jobs", "recovery_frames", "push_parts", "imports", "secrets", "auth_tokens", "account_logins",
	"ended_credentials", "credential_floors"}

// fenceName is the table the fence's views select from: it never exists,
// so reading a fenced table fails with its name.
const fenceName = "archive_read_outside_a_recording_accessor"

// ErrBaseArchiveRead reports a base store's read of a fenced table outside
// an archive accessor.
var ErrBaseArchiveRead = errors.New("storage: a replay base read the archive outside a recording accessor")

// archive names a table of the store's archive: the main file's own, or
// for a base store the attached main file's.
func (a *AccountTx) archive(table string) string {
	if a.held && heldTables[table] {
		return "temp.held_" + table
	}
	if table == "decisions" && a.decisionArchive != "" {
		return a.decisionArchive
	}
	if a.w.store.archive != "" {
		return a.w.store.archive + "." + table
	}
	return "main." + table
}

// IsBase reports whether the transaction's store is a replay base.
func (a *AccountTx) IsBase() bool { return a.w.store.archive != "" }

// fenceArchive shadows the fenced tables in a base store's connection
// (idempotent: the views live as long as the connection).
func (w *WriteTx) fenceArchive() error {
	if w.store.archive == "" {
		return nil
	}
	if _, err := w.tx.ExecContext(w.ctx, `CREATE TEMP TABLE IF NOT EXISTS `+fenceName+` (x)`); err != nil {
		return err
	}
	for _, t := range archiveFenced {
		if _, err := w.tx.ExecContext(w.ctx, `CREATE TEMP VIEW IF NOT EXISTS `+t+` AS SELECT * FROM `+fenceName); err != nil {
			return fmt.Errorf("storage: fencing %s: %w", t, err)
		}
	}
	_, err := w.tx.ExecContext(w.ctx, `DROP TABLE temp.`+fenceName)
	return err
}

// fenceError turns a fenced read's SQLite error into ErrBaseArchiveRead.
func fenceError(err error) error {
	if err != nil && strings.Contains(err.Error(), fenceName) {
		return fmt.Errorf("%w: %v", ErrBaseArchiveRead, err)
	}
	return err
}

// BasePath is the base file of an account's library.
func (s *Store) BasePath(accountID, logID string) string {
	return filepath.Join(s.dir, basesDir, accountID, logID+".db")
}

// HasBaseFile reports whether the library's base file exists.
func (s *Store) HasBaseFile(accountID, logID string) bool {
	_, err := os.Stat(s.BasePath(accountID, logID))
	return err == nil
}

// OpenBase opens the base file of an account's library (an empty one when
// it does not exist yet) as a base store over this store's main file.
func (s *Store) OpenBase(ctx context.Context, accountID, logID string) (*Store, error) {
	if s.archive != "" || s.dbPath == "" {
		return nil, errors.New("storage: a base opens over a main file")
	}
	dir := filepath.Join(s.dir, basesDir, accountID)
	if err := private.RealDir(filepath.Join(s.dir, basesDir)); err != nil {
		return nil, err
	}
	if err := private.RealDir(dir); err != nil {
		return nil, err
	}
	return s.openBaseFile(ctx, dir, logID+".db")
}

// CloneBase copies the base file of an account's library into dir (a
// copy-on-write clone where the file system makes one, else a full copy:
// cloned says which) and opens the copy as a base store over this store's
// main file. The caller closes it and removes dir.
func (s *Store) CloneBase(ctx context.Context, accountID, logID, dir string) (st *Store, cloned bool, err error) {
	if err := os.RemoveAll(dir); err != nil {
		return nil, false, err
	}
	if err := private.RealDir(dir); err != nil {
		return nil, false, err
	}
	src := s.BasePath(accountID, logID)
	if fi, err := os.Stat(src + "-wal"); err == nil && fi.Size() > 0 {
		return nil, false, errors.New("storage: the base file is open (it has a write-ahead log)")
	}
	dst := filepath.Join(dir, logID+".db")
	if cloned, err = cloneFile(src, dst); err != nil {
		return nil, false, err
	}
	st, err = s.openBaseFile(ctx, dir, logID+".db")
	return st, cloned, err
}

func (s *Store) openBaseFile(ctx context.Context, dir, name string) (*Store, error) {
	id, err := s.ServerID(ctx)
	if err != nil {
		return nil, err
	}
	st, err := open(ctx, config{dataDir: dir, dbName: name, mode: modeStaging, base: true, serverID: id, keys: s.receiptKeys, now: s.now})
	if err != nil {
		return nil, err
	}
	// Read-only: a base's write transactions must never take the main file's
	// write lock (BEGIN IMMEDIATE begins a write on every writable attached
	// database).
	archive := (&url.URL{Scheme: "file", Path: s.dbPath, RawQuery: "mode=ro"}).String()
	if _, err := st.writer.ExecContext(ctx, "ATTACH DATABASE ? AS arch", archive); err != nil {
		st.Close()
		return nil, fmt.Errorf("storage: attaching the archive to a base: %w", err)
	}
	st.archive = "arch"
	st.archiveStore = s
	return st, nil
}

// CloseBase closes a base store and folds its write-ahead log into the file
// (so the file alone is the base, ready to be cloned).
func (s *Store) CloseBase(ctx context.Context) error {
	if s.archive == "" {
		return errors.New("storage: not a base store")
	}
	_, cerr := s.writer.ExecContext(ctx, "PRAGMA main.wal_checkpoint(TRUNCATE)") // the base's own file, never the archive's
	err := s.Close()
	if err == nil {
		err = cerr
	}
	return err
}

// cloneFile copies src to dst, as a copy-on-write clone when the file system
// supports one (reported by cloned), else byte for byte; dst is private and
// made durable.
func cloneFile(src, dst string) (cloned bool, err error) {
	_ = os.Remove(dst)
	if forceCopy.Load() {
		err = errors.New("copies forced")
	} else {
		err = clonePlatform(src, dst)
	}
	if err == nil {
		if err := os.Chmod(dst, 0o600); err != nil {
			return false, err
		}
		return true, syncFile(dst)
	}
	in, err := os.Open(src)
	if err != nil {
		return false, err
	}
	defer in.Close()
	out, err := private.OpenFile(dst, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return false, err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return false, err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return false, err
	}
	return false, out.Close()
}

// ClonesSupported reports whether the file system holding the data
// directory dir makes copy-on-write clones: without them the restore
// checkpoint and each derivation's staging file are full copies (the
// service page says so).
func ClonesSupported(dir string) bool { return canClone(dir) }

// canClone reports whether the file system holding dir makes copy-on-write
// clones (a probe: a small file cloned and removed).
func canClone(dir string) bool {
	if forceCopy.Load() {
		return false
	}
	src, err := os.CreateTemp(dir, restoreTempPrefix+"clone-*")
	if err != nil {
		return false
	}
	src.Close()
	defer os.Remove(src.Name())
	dst := src.Name() + ".clone"
	defer os.Remove(dst)
	return clonePlatform(src.Name(), dst) == nil
}

// forceCopy makes cloneFile copy byte for byte (tests: a file system
// without clones).
var forceCopy atomic.Bool

// ForceCopiesForTest makes every clone of a checkpoint a byte copy (true)
// or a clone where the file system makes one (false).
func ForceCopiesForTest(on bool) { forceCopy.Store(on) }

// ---- the base's state (the base_* tables of a store's own file)

// BaseEntry is an entry the replay holds for its causal past.
type BaseEntry struct {
	ID   string
	Kind string // "fact" or "decision"
}

// BaseRead is one row of the read set (PROTOCOL §17.13).
type BaseRead struct {
	Kind   string // "dep" or "subject"
	Key    string // dep: the dependency's ID; subject: SubjectKey(type, subject)
	Reader string // the entry that read
	Value  string // dep: "absent" or "not_reached"; subject: "<decision ID>:<hash>" or "none"
	Target *Revision
}

// SubjectKey is a subject read's key.
func SubjectKey(decisionType, subject string) string { return decisionType + "\x00" + subject }

// BaseState is a replay base's state at its position.
type BaseState struct {
	LogID, Namespace string
	At               Revision // F (the zero revision for an empty base)
	Digest           []byte   // the commit at F's digest (nil at zero)
	Last             Revision // the last commit the replay ran
	Waiting          []BaseEntry
	Reads            []BaseRead
	Consumed         map[string]Revision
}

// BaseState reads the base state the store's own file records for the
// account (false: none).
func (a *AccountTx) BaseState() (BaseState, bool, error) {
	ctx, tx := a.w.ctx, a.w.tx
	st := BaseState{Consumed: map[string]Revision{}}
	err := tx.QueryRowContext(ctx, `SELECT log_id, namespace, epoch, seq, digest, last_epoch, last_seq FROM main.base_position WHERE account_id = ?`, a.id).
		Scan(&st.LogID, &st.Namespace, &st.At.Epoch, &st.At.Seq, &st.Digest, &st.Last.Epoch, &st.Last.Seq)
	if errors.Is(err, sql.ErrNoRows) {
		return BaseState{}, false, nil
	} else if err != nil {
		return BaseState{}, false, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT entry_id, kind FROM main.base_waiting WHERE account_id = ? ORDER BY ord`, a.id)
	if err != nil {
		return BaseState{}, false, err
	}
	for rows.Next() {
		var e BaseEntry
		if err := rows.Scan(&e.ID, &e.Kind); err != nil {
			rows.Close()
			return BaseState{}, false, err
		}
		st.Waiting = append(st.Waiting, e)
	}
	rows.Close()
	if st.Reads, err = a.baseReads(`WHERE account_id = ?`, a.id); err != nil {
		return BaseState{}, false, err
	}
	rows, err = tx.QueryContext(ctx, `SELECT decision_id, epoch, seq FROM main.base_consumed WHERE account_id = ?`, a.id)
	if err != nil {
		return BaseState{}, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var r Revision
		if err := rows.Scan(&id, &r.Epoch, &r.Seq); err != nil {
			return BaseState{}, false, err
		}
		st.Consumed[id] = r
	}
	return st, true, rows.Err()
}

func (a *AccountTx) baseReads(where string, args ...any) ([]BaseRead, error) {
	rows, err := a.w.tx.QueryContext(a.w.ctx, `SELECT kind, key, reader, value, target_epoch, target_seq FROM main.base_reads `+where+
		` ORDER BY kind, key, reader`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []BaseRead
	for rows.Next() {
		var r BaseRead
		var te, ts sql.NullInt64
		if err := rows.Scan(&r.Kind, &r.Key, &r.Reader, &r.Value, &te, &ts); err != nil {
			return nil, err
		}
		if te.Valid {
			r.Target = &Revision{Epoch: te.Int64, Seq: ts.Int64}
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// BaseWaits reports whether the replay base holds an entry for its causal
// past (base_waiting, as the store's own file records it): its body stays
// until the replay runs it (PROTOCOL §17.3).
func (a *AccountTx) BaseWaits(id string) (bool, error) {
	var n int
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT EXISTS (SELECT 1 FROM main.base_waiting WHERE account_id = ? AND entry_id = ?)`, a.id, id).Scan(&n)
	return n == 1, err
}

// SubjectReads are the recorded subject reads of a (decision_type,
// subject) in the store's own file (the floor guard's case c).
func (a *AccountTx) SubjectReads(decisionType, subject string) ([]BaseRead, error) {
	return a.baseReads(`WHERE account_id = ? AND kind = 'subject' AND key = ?`, a.id, SubjectKey(decisionType, subject))
}

// PutBaseState replaces the base state the store's own file records for
// the account.
func (a *AccountTx) PutBaseState(st BaseState) error {
	if err := a.DropBaseState(); err != nil {
		return err
	}
	ctx, tx := a.w.ctx, a.w.tx
	if _, err := tx.ExecContext(ctx, `INSERT INTO main.base_position (account_id, log_id, namespace, epoch, seq, digest, last_epoch, last_seq)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, a.id, st.LogID, st.Namespace, st.At.Epoch, st.At.Seq, st.Digest, st.Last.Epoch, st.Last.Seq); err != nil {
		return err
	}
	for i, e := range st.Waiting {
		if _, err := tx.ExecContext(ctx, `INSERT INTO main.base_waiting (account_id, ord, entry_id, kind) VALUES (?, ?, ?, ?)`, a.id, i, e.ID, e.Kind); err != nil {
			return err
		}
	}
	for _, r := range st.Reads {
		var te, ts any
		if r.Target != nil {
			te, ts = r.Target.Epoch, r.Target.Seq
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO main.base_reads (account_id, kind, key, reader, value, target_epoch, target_seq)
			VALUES (?, ?, ?, ?, ?, ?, ?)`, a.id, r.Kind, r.Key, r.Reader, r.Value, te, ts); err != nil {
			return err
		}
	}
	ids := make([]string, 0, len(st.Consumed))
	for id := range st.Consumed {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		r := st.Consumed[id]
		if _, err := tx.ExecContext(ctx, `INSERT INTO main.base_consumed (account_id, decision_id, epoch, seq) VALUES (?, ?, ?, ?)`,
			a.id, id, r.Epoch, r.Seq); err != nil {
			return err
		}
	}
	return nil
}

// DropBaseState removes the account's base state from the store's own file
// (its advance row included).
func (a *AccountTx) DropBaseState() error {
	for _, t := range []string{"base_position", "base_waiting", "base_reads", "base_consumed", "base_advance"} {
		if _, err := a.w.tx.ExecContext(a.w.ctx, `DELETE FROM main.`+t+` WHERE account_id = ?`, a.id); err != nil {
			return err
		}
	}
	return nil
}

// BaseAdvance reads the account's running advance (false: none).
func (a *AccountTx) BaseAdvance() (from, to Revision, ok bool, err error) {
	err = a.w.tx.QueryRowContext(a.w.ctx, `SELECT from_epoch, from_seq, to_epoch, to_seq FROM main.base_advance WHERE account_id = ?`, a.id).
		Scan(&from.Epoch, &from.Seq, &to.Epoch, &to.Seq)
	if errors.Is(err, sql.ErrNoRows) {
		return Revision{}, Revision{}, false, nil
	}
	return from, to, err == nil, err
}

// PutBaseAdvance records an advance as running.
func (a *AccountTx) PutBaseAdvance(from, to Revision) error {
	_, err := a.w.tx.ExecContext(a.w.ctx, `INSERT OR REPLACE INTO main.base_advance (account_id, from_epoch, from_seq, to_epoch, to_seq)
		VALUES (?, ?, ?, ?, ?)`, a.id, from.Epoch, from.Seq, to.Epoch, to.Seq)
	return err
}

// ClearBaseAdvance ends the account's running advance.
func (a *AccountTx) ClearBaseAdvance() error {
	_, err := a.w.tx.ExecContext(a.w.ctx, `DELETE FROM main.base_advance WHERE account_id = ?`, a.id)
	return err
}

// ---- archive accessors (a base store reads arch's tables; any store may call them)

// Before reports whether r is at or before f in receipt order.
func (r Revision) AtOrBefore(f Revision) bool { return !r.After(f) }

// FactPositionsBetween returns the receipt positions of the archived facts
// with (epoch, seq) after after and at or before through (nil: no bound),
// in receipt order.
func (a *AccountTx) FactPositionsBetween(after, through *Revision) ([]FactPosition, error) {
	q, args := positionRange(after, through)
	rows, err := a.w.tx.QueryContext(a.w.ctx, `SELECT op_id, epoch, seq, receipt_index FROM `+a.archive("facts")+` WHERE account_id = ?`+q+
		` ORDER BY epoch, seq, receipt_index, op_id`, append([]any{a.id}, args...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []FactPosition
	for rows.Next() {
		var p FactPosition
		if err := rows.Scan(&p.OpID, &p.Epoch, &p.Seq, &p.Index); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// DecisionsBetween returns the archived decisions with (epoch, seq) after
// after and at or before through (nil: no bound).
func (a *AccountTx) DecisionsBetween(after, through *Revision) ([]DecisionRow, error) {
	q, args := positionRange(after, through)
	return a.archivedDecisions(`WHERE account_id = ?`+q, append([]any{a.id}, args...)...)
}

// DecisionsBySubject returns the archive's decisions of a type and subject,
// in rank order (epoch, seq, decision_id).
func (a *AccountTx) DecisionsBySubject(decisionType, subject string) ([]DecisionRow, error) {
	return a.archivedDecisions(`WHERE account_id = ? AND decision_type = ? AND subject = ? ORDER BY epoch, seq, decision_id`, a.id, decisionType, subject)
}

// ArchiveDecision returns one of the archive's decisions.
func (a *AccountTx) ArchiveDecision(decisionID string) (DecisionRow, error) {
	list, err := a.archivedDecisions(`WHERE account_id = ? AND decision_id = ?`, a.id, decisionID)
	if err != nil {
		return DecisionRow{}, err
	}
	if len(list) == 0 {
		return DecisionRow{}, ErrNotFound
	}
	return list[0], nil
}

func (a *AccountTx) archivedDecisions(where string, args ...any) ([]DecisionRow, error) {
	rows, err := a.w.tx.QueryContext(a.w.ctx, `SELECT decision_id, decision_type, subject, epoch, seq, normalized_time, decision
		FROM `+a.archive("decisions")+` `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DecisionRow
	for rows.Next() {
		var d DecisionRow
		if err := rows.Scan(&d.DecisionID, &d.DecisionType, &d.Subject, &d.Epoch, &d.Seq, &d.NormalizedTime, &d.Decision); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

func positionRange(after, through *Revision) (string, []any) {
	var q string
	var args []any
	if after != nil {
		q += ` AND (epoch > ? OR (epoch = ? AND seq > ?))`
		args = append(args, after.Epoch, after.Epoch, after.Seq)
	}
	if through != nil {
		q += ` AND (epoch < ? OR (epoch = ? AND seq <= ?))`
		args = append(args, through.Epoch, through.Epoch, through.Seq)
	}
	return q, args
}

// AcceptingInstallation returns the installation whose transport slot
// accepted a fact (false: none, a recovered fact).
func (a *AccountTx) AcceptingInstallation(opID string) (Installation, bool, error) {
	var install string
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT install_id FROM `+a.archive("transport_slots")+
		` WHERE account_id = ? AND op_id = ? AND result = 'accepted'`, a.id, opID).Scan(&install)
	if errors.Is(err, sql.ErrNoRows) {
		return Installation{}, false, nil
	} else if err != nil {
		return Installation{}, false, err
	}
	inst, err := scanInstallation(a.w.tx.QueryRowContext(a.w.ctx, `SELECT `+installationColumns+` FROM `+a.archive("installations")+
		` WHERE account_id = ? AND install_id = ?`, a.id, install))
	if errors.Is(err, ErrNotFound) {
		return Installation{}, false, nil
	}
	return inst, err == nil, err
}

// ProvisionalTime is the earliest normalized time of a fact's superseded
// admitting receipts, when its current receipt rejects it and one of them
// admitted it (PROTOCOL §6.11: a node without effects; false otherwise).
func (a *AccountTx) ProvisionalTime(opID string) (int64, bool, error) {
	var t sql.NullInt64
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT MIN(s.normalized_time) FROM `+a.archive("facts")+` f
		JOIN `+a.archive("superseded_receipts")+` s ON s.account_id = f.account_id AND s.op_id = f.op_id
		WHERE f.account_id = ? AND f.op_id = ? AND f.outcome = 'rejected' AND s.admitted = 1`,
		a.id, opID).Scan(&t)
	if err != nil {
		return 0, false, err
	}
	return t.Int64, t.Valid, nil
}

// CommitHeader is a commit's header as the archive keeps it.
type CommitHeader struct {
	Epoch  int64
	Digest []byte
	Time   int64 // its commit time (ms)
}

// CommitHeader returns the header of the archive's commit seq: from the
// log, or below the log floor from the commit index (false: neither has
// it). It is the one reader of the account's own chain for every check that
// links to it (a base's position, a backup's head, a seal's predecessor).
func (a *AccountTx) CommitHeader(seq int64) (CommitHeader, bool, error) {
	for _, table := range []string{"log_commits", "commit_index"} {
		var c CommitHeader
		err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT epoch, digest, committed_at FROM `+a.archive(table)+` WHERE account_id = ? AND seq = ?`, a.id, seq).
			Scan(&c.Epoch, &c.Digest, &c.Time)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		return c, err == nil, err
	}
	return CommitHeader{}, false, nil
}

// commits is the FROM clause of the archive's commits as far as their
// headers are kept: the log's, and below the log floor the commit index's.
func (a *AccountTx) commits() string {
	return `(SELECT account_id, seq, epoch, committed_at FROM ` + a.archive("log_commits") + `
		UNION ALL SELECT account_id, seq, epoch, committed_at FROM ` + a.archive("commit_index") + `)`
}

// ArchiveHead is the archive's log head (a base store's main file's).
func (a *AccountTx) ArchiveHead() (Head, error) {
	var h Head
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT log_id, epoch, head_seq, head_digest FROM `+a.archive("account_logs")+` WHERE account_id = ?`, a.id).
		Scan(&h.LogID, &h.Epoch, &h.Seq, &h.Digest)
	if errors.Is(err, sql.ErrNoRows) {
		return Head{}, ErrNoAccount
	}
	return h, err
}

// CopyAccountRow copies the archive's account row into a base store's own
// file (its derived rows reference it).
func (a *AccountTx) CopyAccountRow() error {
	if !a.IsBase() {
		return errors.New("storage: not a base store")
	}
	_, err := a.w.tx.ExecContext(a.w.ctx, `INSERT OR IGNORE INTO main.accounts SELECT * FROM arch.accounts WHERE account_id = ?`, a.id)
	return err
}

// ---- reconciling bases with the main file

// ReconcileBases makes the main file's base records and the base files
// agree, once at start (PROTOCOL §17.13, "Crash safety"; §17.15): a base
// file whose account or library the main file no longer has is set aside;
// an advance (or a first build) that the main file recorded as running,
// whose base file committed its new position but whose main-file step a
// stop cut short, is completed when that position lies on the account's
// chain; an advance whose base file did not commit is forgotten (the base
// file still holds the recorded position; the advance runs again); and
// anything else (a base file at a position the main file does not record,
// as after going back to an earlier release and forward again) is set
// aside with a warning, and a recorded base without its file is forgotten:
// the account derives from its whole archive. A file set aside goes to
// bases.pre-restore-<UTC>/, as a restore's replaced bases do: no stale base
// is ever read, and none is deleted.
func (s *Store) ReconcileBases(ctx context.Context) error {
	// A database of an earlier schema (a test's shorter migration chain) has
	// no bases.
	if ok, err := hasTable(ctx, s.writer, "base_position"); err != nil || !ok {
		return err
	}
	root := filepath.Join(s.dir, basesDir)
	aside := filepath.Join(s.dir, basesDir+".pre-restore-"+s.now().UTC().Format("20060102-150405"))
	type record struct {
		has, running bool
		logID        string
		at, from, to Revision
	}
	records := map[string]*record{}
	logs := map[string]string{}
	if err := s.Read(ctx, func(r *ReadTx) error {
		rows, err := r.tx.QueryContext(ctx, `SELECT a.account_id, a.log_id, p.log_id, p.epoch, p.seq, v.from_epoch, v.from_seq, v.to_epoch, v.to_seq
			FROM account_logs a LEFT JOIN base_position p ON p.account_id = a.account_id LEFT JOIN base_advance v ON v.account_id = a.account_id`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var account, logID string
			var plog sql.NullString
			var pe, ps, fe, fs, te, ts sql.NullInt64
			if err := rows.Scan(&account, &logID, &plog, &pe, &ps, &fe, &fs, &te, &ts); err != nil {
				return err
			}
			logs[account] = logID
			rec := &record{has: plog.Valid, logID: plog.String, at: Revision{Epoch: pe.Int64, Seq: ps.Int64}, running: fe.Valid,
				from: Revision{Epoch: fe.Int64, Seq: fs.Int64}, to: Revision{Epoch: te.Int64, Seq: ts.Int64}}
			records[account] = rec
		}
		return rows.Err()
	}); err != nil {
		return err
	}
	if err := s.reconcileCheckpoints(ctx, aside); err != nil {
		return err
	}
	// Files of accounts or libraries the main file does not have.
	if dirs, err := os.ReadDir(root); err == nil {
		for _, d := range dirs {
			account := d.Name()
			files, _ := os.ReadDir(filepath.Join(root, account))
			for _, f := range files {
				name := f.Name()
				if strings.HasSuffix(name, ".lock") || name == lockName {
					continue
				}
				if l, ok := logs[account]; !ok || !strings.HasPrefix(name, l+".db") {
					if err := setAside(filepath.Join(root, account, name), filepath.Join(aside, account)); err != nil {
						return err
					}
				}
			}
		}
	}
	for account, logID := range logs {
		rec := records[account]
		if !s.HasBaseFile(account, logID) {
			if rec.has {
				slog.Warn("replay base: the main file records a base whose file is missing; the account derives from its whole archive", "account", account)
			}
			if rec.has || rec.running {
				if err := s.dropBaseRecord(ctx, account); err != nil {
					return err
				}
			}
			continue
		}
		st, err := s.readBaseFile(ctx, account, logID)
		if err == nil && rec.has && rec.logID == st.LogID && st.At == rec.at {
			// The same position: the file is the main file's base only with the
			// same namespace and commit digest, on the account's chain.
			same, cerr := s.baseFileIsRecorded(ctx, account, st)
			if cerr != nil {
				return cerr
			}
			if !same {
				err = errors.New("storage: the base file's namespace or commit is not the one the main file records on the chain")
			}
		}
		if err == nil && rec.has && rec.logID == st.LogID && st.At == rec.at {
			if rec.running {
				// The advance did not commit in the base file: it runs again.
				if err := s.Write(ctx, func(tx *WriteTx) error { return tx.Account(account).ClearBaseAdvance() }); err != nil {
					return err
				}
			}
			continue
		}
		if err == nil && rec.running && st.At == rec.to && (rec.has && rec.at == rec.from || !rec.has && rec.from == (Revision{})) {
			if ok, err := s.completeBaseRecord(ctx, account, st); err != nil {
				return err
			} else if ok {
				continue
			}
		}
		slog.Warn("replay base: the base file is not at a position the main file can take; it is set aside and the account derives from its whole archive",
			"account", account, "aside", filepath.Base(aside), "error", err)
		for _, sfx := range []string{"", "-wal", "-shm", "-journal"} {
			if err := setAside(s.BasePath(account, logID)+sfx, filepath.Join(aside, account)); err != nil {
				return err
			}
		}
		if rec.has || rec.running {
			if err := s.dropBaseRecord(ctx, account); err != nil {
				return err
			}
		}
	}
	return nil
}

// setAside moves the file at path, if there is one, into the folder dir
// (made private), under its own name.
func setAside(path, dir string) error {
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if err := private.Dir(filepath.Dir(dir)); err != nil {
		return err
	}
	if err := private.Dir(dir); err != nil {
		return err
	}
	return os.Rename(path, filepath.Join(dir, filepath.Base(path)))
}

func (s *Store) dropBaseRecord(ctx context.Context, account string) error {
	return s.Write(ctx, func(tx *WriteTx) error { return tx.Account(account).DropBaseState() })
}

// readBaseFile reads a base file's state.
func (s *Store) readBaseFile(ctx context.Context, account, logID string) (BaseState, error) {
	b, err := s.OpenBase(ctx, account, logID)
	if err != nil {
		return BaseState{}, err
	}
	defer b.CloseBase(context.Background())
	var st BaseState
	var ok bool
	err = b.Write(ctx, func(tx *WriteTx) error {
		var err error
		st, ok, err = tx.Account(account).BaseState()
		return err
	})
	if err == nil && !ok {
		err = errors.New("storage: the base file records no base")
	}
	return st, err
}

// baseFileIsRecorded reports whether a base file's state is the base the
// main file records for the account (library, namespace, position and
// digest) and lies on the account's chain.
func (s *Store) baseFileIsRecorded(ctx context.Context, account string, st BaseState) (bool, error) {
	same := false
	err := s.Write(ctx, func(tx *WriteTx) error {
		acct := tx.Account(account)
		rec, ok, err := acct.BaseState()
		if err != nil || !ok {
			return err
		}
		if rec.LogID != st.LogID || rec.Namespace != st.Namespace || rec.At != st.At || !bytes.Equal(rec.Digest, st.Digest) {
			return nil
		}
		same, err = acct.BaseOnChain(st)
		return err
	})
	return same, err
}

// completeBaseRecord completes an advance's main-file step from the base
// file's state: its library and namespace are the account's and the commit
// at its position is on the account's chain (false otherwise: the file
// cannot be taken).
func (s *Store) completeBaseRecord(ctx context.Context, account string, st BaseState) (bool, error) {
	ok := false
	err := s.Write(ctx, func(tx *WriteTx) error {
		acct := tx.Account(account)
		if on, err := acct.BaseOnChain(st); err != nil || !on {
			return err
		}
		if err := acct.PutBaseState(st); err != nil {
			return err
		}
		ok = true
		return nil
	})
	return ok, err
}

// BaseOnChain reports whether a base state belongs to the account's current
// library: the same log and namespace, a position at or before the head, and
// the commit at that position on the account's chain.
func (a *AccountTx) BaseOnChain(st BaseState) (bool, error) {
	head, err := a.Head()
	if err != nil {
		return false, err
	}
	ns, err := a.Namespace()
	if err != nil {
		return false, err
	}
	if head.LogID != st.LogID || ns != st.Namespace || st.At.After(Revision{Epoch: head.Epoch, Seq: head.Seq}) {
		return false, nil
	}
	if st.At.Seq == 0 {
		return st.At.Epoch == 0, nil
	}
	c, found, err := a.CommitHeader(st.At.Seq)
	if err != nil {
		return false, err
	}
	return found && c.Epoch == st.At.Epoch && bytes.Equal(c.Digest, st.Digest), nil
}

// BaseFrozen reports why the account's recovery floor may not move
// (PROTOCOL §17.6): its recovery after a restore is open (the recovery
// period, the one rule: a device's recovery session it never finished
// freezes nothing), or an upload's derivation is pending ("" when
// neither).
func (a *AccountTx) BaseFrozen() (string, error) {
	var open, jobs, pending int
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT (SELECT COUNT(*) FROM main.recovery_periods WHERE account_id = ?1 AND closed_at IS NULL),
		(SELECT COUNT(*) FROM main.recovery_jobs WHERE account_id = ?1), (SELECT COUNT(*) FROM main.derivations WHERE account_id = ?1)`, a.id).
		Scan(&open, &jobs, &pending)
	switch {
	case err != nil:
		return "", err
	case open > 0:
		return "a recovery is open", nil
	case jobs > 0 || pending > 0:
		return "a derivation is pending", nil
	}
	return "", nil
}

// BaseLog is the library whose replay base the main file records for the
// account ("" without one).
func (a *AccountReader) BaseLog() (string, error) {
	var logID string
	err := a.r.tx.QueryRowContext(a.r.ctx, `SELECT log_id FROM base_position WHERE account_id = ?`, a.id).Scan(&logID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return logID, err
}

// CommitPositions lists the account's commits in its log, oldest first.
func (s *Store) CommitPositions(ctx context.Context, accountID string) ([]Revision, error) {
	var out []Revision
	err := s.Read(ctx, func(r *ReadTx) error {
		rows, err := r.tx.QueryContext(ctx, `SELECT epoch, seq FROM log_commits WHERE account_id = ? ORDER BY seq`, accountID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var rev Revision
			if err := rows.Scan(&rev.Epoch, &rev.Seq); err != nil {
				return err
			}
			out = append(out, rev)
		}
		return rows.Err()
	})
	return out, err
}

// PruneFactBodiesForTest stands for compaction in tests of the replay base
// (PROTOCOL §17.13): every archived fact whose publication position is at
// or before through, except those in keep, loses its fact and receipt
// bodies (NULL, its receipt_hash kept), as compaction's would.
func (a *AccountTx) PruneFactBodiesForTest(through Revision, keep map[string]bool) (int, error) {
	rows, err := a.w.tx.QueryContext(a.w.ctx, `SELECT op_id FROM main.facts WHERE account_id = ? AND (pub_epoch < ? OR (pub_epoch = ? AND pub_seq <= ?))`,
		a.id, through.Epoch, through.Epoch, through.Seq)
	if err != nil {
		return 0, err
	}
	var ops []string
	for rows.Next() {
		var op string
		if err := rows.Scan(&op); err != nil {
			rows.Close()
			return 0, err
		}
		if !keep[op] {
			ops = append(ops, op)
		}
	}
	rows.Close()
	for _, op := range ops {
		if _, err := a.w.tx.ExecContext(a.w.ctx, `UPDATE main.facts SET fact = NULL, receipt = NULL WHERE account_id = ? AND op_id = ?`, a.id, op); err != nil {
			return 0, err
		}
	}
	return len(ops), nil
}

// LastCommitAtOrBefore is the account's last commit with commit time at or
// before t, among the commits whose headers are kept (false: none).
func (a *AccountTx) LastCommitAtOrBefore(t int64) (Revision, bool, error) {
	var r Revision
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT epoch, seq FROM `+a.commits()+` WHERE account_id = ? AND committed_at <= ? ORDER BY seq DESC LIMIT 1`,
		a.id, t).Scan(&r.Epoch, &r.Seq)
	if errors.Is(err, sql.ErrNoRows) {
		return Revision{}, false, nil
	}
	return r, err == nil, err
}

// LastCommitBefore is the chain's last commit before at in revision order
// (epoch, seq), among the commits whose headers are kept (false: none). at
// need not be on the chain.
func (a *AccountTx) LastCommitBefore(at Revision) (Revision, bool, error) {
	var r Revision
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT epoch, seq FROM `+a.commits()+` WHERE account_id = ? AND (epoch < ? OR (epoch = ? AND seq < ?))
		ORDER BY seq DESC LIMIT 1`, a.id, at.Epoch, at.Epoch, at.Seq).Scan(&r.Epoch, &r.Seq)
	if errors.Is(err, sql.ErrNoRows) {
		return Revision{}, false, nil
	}
	return r, err == nil, err
}

// FirstCommitAtOrAfter is the account's first commit with commit time at
// or after t, among the commits whose headers are kept (false: none).
func (a *AccountTx) FirstCommitAtOrAfter(t int64) (Revision, bool, error) {
	var r Revision
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT epoch, seq FROM `+a.commits()+` WHERE account_id = ? AND committed_at >= ? ORDER BY seq LIMIT 1`,
		a.id, t).Scan(&r.Epoch, &r.Seq)
	if errors.Is(err, sql.ErrNoRows) {
		return Revision{}, false, nil
	}
	return r, err == nil, err
}

// RejectedDependencyAfterDependent lists the account's admitted facts that
// depend (through their dependencies or their previous fact) on an archived
// rejected fact whose receipt is later than their own, or that a superseded
// receipt admitted (a node without effects, which they wait for): the
// entries whose place PROTOCOL §17.13's readiness rule can move, which a
// derivation made before the rule may have run earlier. One scan of the
// archive, at a first base's build (§17.17 step 4).
func (a *AccountTx) RejectedDependencyAfterDependent() ([]string, error) {
	return queryStrings(a.w.ctx, a.w.tx, `WITH deps AS (
			SELECT f.op_id, f.epoch, f.seq, f.receipt_index, d.value AS dep FROM main.facts f,
				json_each(json_extract(CAST(f.fact AS TEXT), '$.dependencies')) d
			WHERE f.account_id = ?1 AND f.outcome != 'rejected' AND length(f.fact) > 0
			UNION
			SELECT f.op_id, f.epoch, f.seq, f.receipt_index, json_extract(CAST(f.fact AS TEXT), '$.previous_op_id') FROM main.facts f
			WHERE f.account_id = ?1 AND f.outcome != 'rejected' AND length(f.fact) > 0
				AND json_extract(CAST(f.fact AS TEXT), '$.previous_op_id') IS NOT NULL)
		SELECT DISTINCT x.op_id FROM deps x JOIN main.facts r ON r.account_id = ?1 AND r.op_id = x.dep AND r.outcome = 'rejected'
		WHERE r.epoch > x.epoch OR (r.epoch = x.epoch AND (r.seq > x.seq OR (r.seq = x.seq AND (r.receipt_index > x.receipt_index
			OR (r.receipt_index = x.receipt_index AND r.op_id > x.op_id)))))
			OR EXISTS (SELECT 1 FROM main.superseded_receipts s WHERE s.account_id = ?1 AND s.op_id = r.op_id
				AND s.admitted = 1)
		ORDER BY x.op_id`, a.id)
}
