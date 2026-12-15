package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/compactenc"
)

// Compaction's storage (PROTOCOL §17.4, §17.5): the account's compaction
// state and runs, the nodes crossing F, the extracted rows and the body
// deletions. internal/ops drives a run.

// CompactionState is an account's compaction state. An account without one
// has never been compacted.
type CompactionState struct {
	Horizon     int64    // the published horizon T: the late gate (§17.7)
	FloorSeq    int64    // the log floor: the first kept log commit (0 before any was deleted)
	FloorDigest []byte   // the digest of commit FloorSeq − 1
	F           [2]int64 // the recovery floor the last run compacted through
	FirstAt     int64    // when the first run opened
	LastAt      int64    // when the last run finished (0: none yet)
	Folded      int64    // the last run's compacted nodes
	Freed       int64    // the last run's freed body bytes
	Kept        int64    // nodes whose row check failed: their bodies are kept in full
	Mismatches  int64    // the last run's sample refold mismatches
}

func compactionState(ctx context.Context, q rowQuerier, account string) (CompactionState, bool, error) {
	var s CompactionState
	err := q.QueryRowContext(ctx, `SELECT horizon, floor_seq, floor_digest, f_epoch, f_seq, first_at, last_at, folded, freed, kept, sample_mismatches
		FROM compaction_state WHERE account_id = ?`, account).Scan(&s.Horizon, &s.FloorSeq, &s.FloorDigest, &s.F[0], &s.F[1], &s.FirstAt, &s.LastAt,
		&s.Folded, &s.Freed, &s.Kept, &s.Mismatches)
	if errors.Is(err, sql.ErrNoRows) || err != nil && strings.Contains(err.Error(), "no such table: compaction_state") {
		return CompactionState{}, false, nil // never compacted, or a database at an earlier schema
	}
	return s, err == nil, err
}

// CompactionState returns the account's compaction state.
func (a *AccountTx) CompactionState() (CompactionState, bool, error) {
	return compactionState(a.w.ctx, a.w.tx, a.id)
}

// CompactionState returns the account's compaction state in this snapshot.
func (a *AccountReader) CompactionState() (CompactionState, bool, error) {
	return compactionState(a.r.ctx, a.r.tx, a.id)
}

// CompactionHorizon is the account's published horizon (0 before its first
// compaction): a live fact whose normalized time is below it is late.
func (a *AccountTx) CompactionHorizon() (int64, error) {
	s, _, err := a.CompactionState()
	return s.Horizon, err
}

// CompactionRun is a run in progress (PROTOCOL §17.4): its horizon, the F and
// log floor it compacts through, its phase and cursor, and its counts.
type CompactionRun struct {
	Horizon   int64
	F         [2]int64
	LogFloor  int64
	Phase     string
	Cursor    string
	Folded    int64
	Freed     int64
	Kept      int64
	StartedAt int64
}

// CompactionRun returns the account's run in progress.
func (a *AccountTx) CompactionRun() (CompactionRun, bool, error) {
	var r CompactionRun
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT horizon, f_epoch, f_seq, log_floor, phase, cursor, folded, freed, kept, started_at
		FROM compaction_runs WHERE account_id = ?`, a.id).Scan(&r.Horizon, &r.F[0], &r.F[1], &r.LogFloor, &r.Phase, &r.Cursor, &r.Folded, &r.Freed,
		&r.Kept, &r.StartedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return CompactionRun{}, false, nil
	}
	return r, err == nil, err
}

// OpenCompactionRun is a run's step 1: it publishes the horizon and records
// the run, and changes nothing else.
func (a *AccountTx) OpenCompactionRun(r CompactionRun) error {
	if _, err := a.w.tx.ExecContext(a.w.ctx, `INSERT INTO compaction_state (account_id, horizon, first_at) VALUES (?, ?, ?)
		ON CONFLICT (account_id) DO UPDATE SET horizon = MAX(horizon, excluded.horizon)`, a.id, r.Horizon, r.StartedAt); err != nil {
		return err
	}
	_, err := a.w.tx.ExecContext(a.w.ctx, `INSERT INTO compaction_runs (account_id, horizon, f_epoch, f_seq, log_floor, phase, cursor, folded, freed, kept,
		started_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, a.id, r.Horizon, r.F[0], r.F[1], r.LogFloor, r.Phase, r.Cursor, r.Folded, r.Freed, r.Kept,
		r.StartedAt)
	return err
}

// SaveCompactionRun records a run's progress.
func (a *AccountTx) SaveCompactionRun(r CompactionRun) error {
	return a.execOne(`UPDATE compaction_runs SET phase = ?, cursor = ?, folded = ?, freed = ?, kept = ? WHERE account_id = ?`, r.Phase, r.Cursor, r.Folded,
		r.Freed, r.Kept, a.id)
}

// FinishCompactionRun ends a run: the state takes its F and its report.
func (a *AccountTx) FinishCompactionRun(r CompactionRun, mismatches, now int64) error {
	if err := a.execOne(`UPDATE compaction_state SET f_epoch = ?, f_seq = ?, last_at = ?, folded = ?, freed = ?, kept = kept + ?, sample_mismatches = ?
		WHERE account_id = ?`, r.F[0], r.F[1], now, r.Folded, r.Freed, r.Kept, mismatches, a.id); err != nil {
		return err
	}
	return a.execOne(`DELETE FROM compaction_runs WHERE account_id = ?`, a.id)
}

// CompactionCursor is a position in publication order: (epoch, seq, node).
type CompactionCursor struct {
	Epoch, Seq int64
	ID         string
}

// CompactionNode is a node (or a rejected fact) whose body may be compacted.
type CompactionNode struct {
	ID       string
	Fact     bool   // a fact; otherwise a decision
	Type     string // its fact or decision type
	Outcome  string // a fact's outcome
	PubEpoch int64
	PubSeq   int64
	Bytes    int64 // its body's bytes
}

// Cursor is the node's position in publication order.
func (n CompactionNode) Cursor() CompactionCursor {
	return CompactionCursor{n.PubEpoch, n.PubSeq, n.ID}
}

// CompactionCandidates returns, in publication order, the facts and decisions
// with a body published after the cursor and at or before f.
func (a *AccountTx) CompactionCandidates(after CompactionCursor, f [2]int64, limit int) ([]CompactionNode, error) {
	rows, err := a.w.tx.QueryContext(a.w.ctx, `SELECT id, is_fact, type, outcome, pub_epoch, pub_seq, bytes FROM (
		SELECT op_id AS id, 1 AS is_fact, type, outcome, pub_epoch, pub_seq, length(fact) + COALESCE(length(receipt), 0) AS bytes FROM facts
			WHERE account_id = ?1 AND fact IS NOT NULL AND (pub_epoch, pub_seq, op_id) > (?2, ?3, ?4) AND (pub_epoch, pub_seq) <= (?5, ?6)
		UNION ALL
		SELECT decision_id, 0, decision_type, '', pub_epoch, pub_seq, length(decision) FROM decisions
			WHERE account_id = ?1 AND decision IS NOT NULL AND (pub_epoch, pub_seq, decision_id) > (?2, ?3, ?4) AND (pub_epoch, pub_seq) <= (?5, ?6))
		ORDER BY pub_epoch, pub_seq, id LIMIT ?7`, a.id, after.Epoch, after.Seq, after.ID, f[0], f[1], limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []CompactionNode
	for rows.Next() {
		var n CompactionNode
		var isFact int
		if err := rows.Scan(&n.ID, &isFact, &n.Type, &n.Outcome, &n.PubEpoch, &n.PubSeq, &n.Bytes); err != nil {
			return nil, err
		}
		n.Fact = isFact == 1
		out = append(out, n)
	}
	return out, rows.Err()
}

// NodeContribution is one of a node's contributions as stored.
type NodeContribution struct {
	Scope, Effect string
	Encoding      int64
}

// NodeContributions returns a node's contributions still in the
// protocol-1 encoding, by scope, at most limit (limit <= 0: all) after scope
// after.
func (a *AccountTx) NodeContributions(node, after string, limit int) ([]NodeContribution, error) {
	if limit <= 0 {
		limit = -1
	}
	rows, err := a.w.tx.QueryContext(a.w.ctx, `SELECT scope, effect, encoding FROM contributions INDEXED BY contributions_by_node
		WHERE account_id = ? AND node_id = ? AND encoding = 0 AND scope > ? ORDER BY scope LIMIT ?`, a.id, node, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []NodeContribution
	for rows.Next() {
		var c NodeContribution
		if err := rows.Scan(&c.Scope, &c.Effect, &c.Encoding); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// NodeContributionCount is the number of a node's contributions, in either
// encoding.
func (a *AccountTx) NodeContributionCount(node string) (int64, error) {
	var n int64
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT COUNT(*) FROM contributions INDEXED BY contributions_by_node WHERE account_id = ? AND node_id = ?`,
		a.id, node).Scan(&n)
	return n, err
}

// DecodeContribution returns the canonical JSON a stored contribution
// stands for.
func (a *AccountTx) DecodeContribution(c NodeContribution) (string, error) {
	if c.Encoding == 0 {
		return c.Effect, nil
	}
	out, err := decodeEffects(a.w.ctx, a.w.tx, a.id, []string{c.Effect})
	if err != nil {
		return "", err
	}
	return out[0], nil
}

// SetContributionEncoded stores a protocol-1 contribution's compact
// encoding (a no-op for a row re-encoded or rewritten since it was read).
func (a *AccountTx) SetContributionEncoded(scope, node, original, encoded string) error {
	_, err := a.w.tx.ExecContext(a.w.ctx, `UPDATE contributions SET effect = ?, encoding = 1 WHERE account_id = ? AND scope = ? AND node_id = ?
		AND encoding = 0 AND effect = ?`, encoded, a.id, scope, node, original)
	return err
}

// PutNoMediaEvidence records the items an observation node saw without media.
func (a *AccountTx) PutNoMediaEvidence(node string, episodes []string) error {
	for _, e := range episodes {
		if _, err := a.w.tx.ExecContext(a.w.ctx, `INSERT OR IGNORE INTO no_media_evidence (account_id, node_id, episode_id) VALUES (?, ?, ?)`,
			a.id, node, e); err != nil {
			return err
		}
	}
	return nil
}

// NoMediaEvidence returns the items a compacted observation node saw without
// media, sorted.
func (a *AccountTx) NoMediaEvidence(node string) ([]string, error) {
	return queryStrings(a.w.ctx, a.w.tx, `SELECT episode_id FROM `+a.archive("no_media_evidence")+` WHERE account_id = ? AND node_id = ? ORDER BY episode_id`,
		a.id, node)
}

// NoMediaEvidence returns a node's no-media rows in this snapshot (a large
// node's verification outside the writer).
func (a *AccountReader) NoMediaEvidence(node string) ([]string, error) {
	return queryStrings(a.r.ctx, a.r.tx, `SELECT episode_id FROM no_media_evidence WHERE account_id = ? AND node_id = ? ORDER BY episode_id`, a.id, node)
}

// DeleteNoMediaEvidence deletes at most limit of a node's no-media rows (a
// large node whose check failed) and returns how many it deleted.
func (a *AccountTx) DeleteNoMediaEvidence(node string, limit int) (int, error) {
	res, err := a.w.tx.ExecContext(a.w.ctx, `DELETE FROM no_media_evidence WHERE rowid IN (SELECT rowid FROM no_media_evidence
		WHERE account_id = ? AND node_id = ? LIMIT ?)`, a.id, node, limit)
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	return int(n), err
}

// SupersededRow is a superseded receipt's row.
type SupersededRow struct {
	Epoch, Seq, Index int64
	Receipt           []byte
	Hash              string
	Admitted          bool
	Normalized        *int64
}

// SupersededRows returns a fact's superseded receipts' rows in receipt order.
func (a *AccountTx) SupersededRows(op string) ([]SupersededRow, error) {
	rows, err := a.w.tx.QueryContext(a.w.ctx, `SELECT epoch, seq, receipt_index, receipt, receipt_hash, admitted, normalized_time FROM superseded_receipts
		WHERE account_id = ? AND op_id = ? ORDER BY epoch, seq, receipt_index`, a.id, op)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SupersededRow
	for rows.Next() {
		var r SupersededRow
		var admitted int
		if err := rows.Scan(&r.Epoch, &r.Seq, &r.Index, &r.Receipt, &r.Hash, &admitted, &r.Normalized); err != nil {
			return nil, err
		}
		r.Admitted = admitted == 1
		out = append(out, r)
	}
	return out, rows.Err()
}

// CheckSupersededMetadata reports whether a superseded row's metadata is
// what its receipt says.
func CheckSupersededMetadata(r SupersededRow) (bool, error) {
	if r.Receipt == nil {
		return true, nil
	}
	admitted, normalized, err := receiptMetadata(r.Receipt)
	if err != nil {
		return false, err
	}
	if admitted != r.Admitted {
		return false, nil
	}
	switch n := normalized.(type) {
	case nil:
		return r.Normalized == nil, nil
	case int64:
		return r.Normalized != nil && *r.Normalized == n, nil
	}
	return false, nil
}

// SetReceiptHashes writes the receipt hashes of a fact and its superseded
// receipts where they are not yet written (rows from before they were).
func (a *AccountTx) SetReceiptHashes(op string, own string, superseded []SupersededRow) (int, error) {
	n := 0
	res, err := a.w.tx.ExecContext(a.w.ctx, `UPDATE facts SET receipt_hash = ? WHERE account_id = ? AND op_id = ? AND receipt_hash = ''`, own, a.id, op)
	if err != nil {
		return 0, err
	}
	k, _ := res.RowsAffected()
	n += int(k)
	for _, s := range superseded {
		if s.Hash != "" || s.Receipt == nil {
			continue
		}
		if _, err := a.w.tx.ExecContext(a.w.ctx, `UPDATE superseded_receipts SET receipt_hash = ? WHERE account_id = ? AND op_id = ? AND epoch = ? AND seq = ?
			AND receipt_index = ?`, ReceiptHash(s.Receipt), a.id, op, s.Epoch, s.Seq, s.Index); err != nil {
			return 0, err
		}
		n++
	}
	return n, nil
}

// FactReceiptHash returns a fact's stored receipt hash.
func (a *AccountTx) FactReceiptHash(op string) (string, error) {
	var h string
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT receipt_hash FROM `+a.archive("facts")+` WHERE account_id = ? AND op_id = ?`, a.id, op).Scan(&h)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	return h, err
}

// DeleteFactBody deletes a fact's body, receipt and superseded receipt
// bodies (their metadata stays), and returns the bytes freed.
func (a *AccountTx) DeleteFactBody(op string) (int64, error) {
	var freed int64
	if err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT COALESCE(length(fact), 0) + COALESCE(length(receipt), 0) FROM facts WHERE account_id = ? AND op_id = ?`,
		a.id, op).Scan(&freed); err != nil {
		return 0, err
	}
	var sup int64
	if err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT COALESCE(SUM(length(receipt)), 0) FROM superseded_receipts WHERE account_id = ? AND op_id = ?`,
		a.id, op).Scan(&sup); err != nil {
		return 0, err
	}
	if err := a.execOne(`UPDATE facts SET fact = NULL, receipt = NULL WHERE account_id = ? AND op_id = ?`, a.id, op); err != nil {
		return 0, err
	}
	if _, err := a.w.tx.ExecContext(a.w.ctx, `UPDATE superseded_receipts SET receipt = NULL WHERE account_id = ? AND op_id = ?`, a.id, op); err != nil {
		return 0, err
	}
	return freed + sup, nil
}

// DeleteDecisionBody deletes a decision's body and returns the bytes freed.
func (a *AccountTx) DeleteDecisionBody(id string) (int64, error) {
	var freed int64
	if err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT COALESCE(length(decision), 0) FROM decisions WHERE account_id = ? AND decision_id = ?`, a.id, id).
		Scan(&freed); err != nil {
		return 0, err
	}
	return freed, a.execOne(`UPDATE decisions SET decision = NULL WHERE account_id = ? AND decision_id = ?`, a.id, id)
}

// PutCutUncovered records the candidates a clear or a reset does not cover
// (PROTOCOL §17.12), at its admission.
func (a *AccountTx) PutCutUncovered(cut string, nodes []string) error {
	for _, n := range nodes {
		if _, err := a.w.tx.ExecContext(a.w.ctx, `INSERT OR IGNORE INTO cut_uncovered (account_id, cut, node_id) VALUES (?, ?, ?)`, a.id, cut, n); err != nil {
			return err
		}
	}
	return nil
}

// CutUncovered returns a cut's uncovered candidates, sorted.
func (a *AccountTx) CutUncovered(cut string) ([]string, error) {
	return queryStrings(a.w.ctx, a.w.tx, `SELECT node_id FROM cut_uncovered WHERE account_id = ? AND cut = ? ORDER BY node_id`, a.id, cut)
}

// ---- large nodes (PROTOCOL §17.4 step 3)

// NodeCompactionRow is a large node's extraction in progress.
type NodeCompactionRow struct {
	State    string // "encoding", "extracting", "verified" (a certificate is recorded), "compacted" or "dropping" (migration 0032)
	Rows     int64
	Hash     string // the running hash over the extracted rows in canonical order
	BodyHash string // the certificate's body hash
}

// NodeCompaction returns a large node's extraction state.
func (a *AccountTx) NodeCompaction(node string) (NodeCompactionRow, bool, error) {
	return nodeCompaction(a.w.ctx, a.w.tx, a.id, node)
}

// NodeCompaction returns a large node's extraction state in this snapshot.
func (a *AccountReader) NodeCompaction(node string) (NodeCompactionRow, bool, error) {
	return nodeCompaction(a.r.ctx, a.r.tx, a.id, node)
}

func nodeCompaction(ctx context.Context, q rowQuerier, account, node string) (NodeCompactionRow, bool, error) {
	var r NodeCompactionRow
	err := q.QueryRowContext(ctx, `SELECT state, rows, hash, body_hash FROM node_compaction WHERE account_id = ? AND node_id = ?`, account, node).
		Scan(&r.State, &r.Rows, &r.Hash, &r.BodyHash)
	if errors.Is(err, sql.ErrNoRows) {
		return NodeCompactionRow{}, false, nil
	}
	return r, err == nil, err
}

// PutNodeCompaction records a large node's extraction state.
func (a *AccountTx) PutNodeCompaction(node string, r NodeCompactionRow) error {
	_, err := a.w.tx.ExecContext(a.w.ctx, `INSERT INTO node_compaction (account_id, node_id, state, rows, hash, body_hash) VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT (account_id, node_id) DO UPDATE SET state = excluded.state, rows = excluded.rows, hash = excluded.hash, body_hash = excluded.body_hash`,
		a.id, node, r.State, r.Rows, r.Hash, r.BodyHash)
	return err
}

// DeleteNodeCompaction removes a large node's state once its rows are gone
// (its body is kept).
func (a *AccountTx) DeleteNodeCompaction(node string) error {
	_, err := a.w.tx.ExecContext(a.w.ctx, `DELETE FROM node_compaction WHERE account_id = ? AND node_id = ?`, a.id, node)
	return err
}

// Body is a fact's or decision's body as stored (nil once compacted).
type Body struct {
	Fact, Receipt, Decision []byte
	Type, Outcome           string // a fact's type and outcome
}

// Hash is the body's content hash (a large node's certificate).
func (b Body) Hash() string {
	if b.Decision != nil {
		return compactenc.ValueHash(b.Decision)
	}
	return compactenc.ValueHash(append(append(append([]byte{}, b.Fact...), 0), b.Receipt...))
}

func compactionBody(ctx context.Context, q rowQuerier, account, node string, fact bool) (Body, error) {
	var b Body
	var err error
	if fact {
		err = q.QueryRowContext(ctx, `SELECT fact, receipt, type, outcome FROM facts WHERE account_id = ? AND op_id = ?`, account, node).
			Scan(&b.Fact, &b.Receipt, &b.Type, &b.Outcome)
	} else {
		err = q.QueryRowContext(ctx, `SELECT decision FROM decisions WHERE account_id = ? AND decision_id = ?`, account, node).Scan(&b.Decision)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return Body{}, ErrNotFound
	}
	return b, err
}

// CompactionBody returns a node's body.
func (a *AccountTx) CompactionBody(node string, fact bool) (Body, error) {
	return compactionBody(a.w.ctx, a.w.tx, a.id, node, fact)
}

// CompactionBody returns a node's body in this snapshot (a large node's
// verification outside the writer).
func (a *AccountReader) CompactionBody(node string, fact bool) (Body, error) {
	return compactionBody(a.r.ctx, a.r.tx, a.id, node, fact)
}

// CommitEpoch returns the epoch of a log commit.
func (a *AccountTx) CommitEpoch(seq int64) (int64, error) {
	var e int64
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT epoch FROM log_commits WHERE account_id = ? AND seq = ?`, a.id, seq).Scan(&e)
	if errors.Is(err, sql.ErrNoRows) {
		h, herr := a.Head()
		if herr != nil {
			return 0, herr
		}
		return h.Epoch, nil // the head's next commit
	}
	return e, err
}

// ---- the log floor (PROTOCOL §17.5)

// LogFloorFor returns the first commit whose commit time is at or after t
// (head + 1 when there is none).
func (a *AccountTx) LogFloorFor(t int64) (int64, error) {
	var seq sql.NullInt64
	if err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT MIN(seq) FROM log_commits WHERE account_id = ? AND committed_at >= ?`, a.id, t).Scan(&seq); err != nil {
		return 0, err
	}
	if seq.Valid {
		return seq.Int64, nil
	}
	h, err := a.Head()
	if err != nil {
		return 0, err
	}
	return h.Seq + 1, nil
}

// DeleteLogBelowBudget deletes log commits below floor, oldest first, at
// most maxRows rows written or deleted and, after the first commit, at most
// maxBytes of their bytes, and moves the account's log floor to the commit
// after the last one it deleted, with that one's digest: after every batch
// the kept log starts at the recorded floor, so a stop between batches
// leaves a log that startup's head check accepts (PROTOCOL §17.5). The
// headers of the commits it deletes at or after keep go to the commit index
// (PROTOCOL §17.3), and the index's headers before keep are deleted, and so
// are the seals of commits before sealsFrom (the evidence store keeps them
// from F on, PROTOCOL §17.12). It reports the commits it deleted, the rows
// it wrote or deleted, and the commits' bytes.
func (a *AccountTx) DeleteLogBelowBudget(floor, keep, sealsFrom int64, maxRows, maxBytes int) (deleted, rows, bytes int, err error) {
	q, err := a.w.tx.QueryContext(a.w.ctx, `SELECT seq, length(commit_json), digest FROM log_commits WHERE account_id = ? AND seq < ? ORDER BY seq LIMIT ?`,
		a.id, floor, maxRows)
	if err != nil {
		return 0, 0, 0, err
	}
	var last int64
	var lastDigest []byte
	for q.Next() {
		var seq int64
		var size int
		var digest []byte
		if err := q.Scan(&seq, &size, &digest); err != nil {
			q.Close()
			return 0, 0, 0, err
		}
		cost := 1
		if seq >= keep {
			cost = 2 // its header is indexed
		}
		if deleted > 0 && (bytes+size > maxBytes || rows+cost > maxRows) {
			break
		}
		last, lastDigest, deleted, rows, bytes = seq, digest, deleted+1, rows+cost, bytes+size
	}
	q.Close()
	if err := q.Err(); err != nil {
		return 0, 0, 0, err
	}
	if deleted > 0 {
		if _, err := a.w.tx.ExecContext(a.w.ctx, `INSERT OR REPLACE INTO commit_index (account_id, seq, epoch, digest, committed_at)
			SELECT account_id, seq, epoch, digest, committed_at FROM log_commits WHERE account_id = ? AND seq >= ? AND seq <= ?`, a.id, keep, last); err != nil {
			return 0, 0, 0, err
		}
		if _, err := a.w.tx.ExecContext(a.w.ctx, `DELETE FROM log_commits WHERE account_id = ? AND seq <= ?`, a.id, last); err != nil {
			return 0, 0, 0, err
		}
		if _, err := a.w.tx.ExecContext(a.w.ctx, `UPDATE compaction_state SET floor_seq = ?, floor_digest = ? WHERE account_id = ? AND floor_seq < ?`,
			last+1, lastDigest, a.id, last+1); err != nil {
			return 0, 0, 0, fmt.Errorf("storage: moving the log floor to %d: %w", last+1, err)
		}
	}
	if room := maxRows - rows; room > 0 {
		res, err := a.w.tx.ExecContext(a.w.ctx, `DELETE FROM commit_index WHERE account_id = ?1 AND seq IN (SELECT seq FROM commit_index
			WHERE account_id = ?1 AND seq < ?2 ORDER BY seq LIMIT ?3)`, a.id, keep, room)
		if err != nil {
			return 0, 0, 0, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return 0, 0, 0, err
		}
		rows += int(n)
	}
	if room := maxRows - rows; room > 0 {
		res, err := a.w.tx.ExecContext(a.w.ctx, `DELETE FROM seals WHERE account_id = ?1 AND digest IN (SELECT digest FROM seals
			WHERE account_id = ?1 AND seq < ?2 LIMIT ?3)`, a.id, sealsFrom, room)
		if err != nil {
			return 0, 0, 0, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return 0, 0, 0, err
		}
		rows += int(n)
	}
	return deleted, rows, bytes, nil
}

// SetLogFloor records the log floor and the digest of the commit before it,
// before the commits below it are deleted.
func (a *AccountTx) SetLogFloor(floor int64) error {
	s, _, err := a.CompactionState()
	if err != nil {
		return err
	}
	if floor <= s.FloorSeq {
		return nil
	}
	d, err := a.CommitDigest(floor - 1)
	if err != nil {
		return fmt.Errorf("storage: the digest before the log floor %d: %w", floor, err)
	}
	return a.execOne(`UPDATE compaction_state SET floor_seq = ?, floor_digest = ? WHERE account_id = ?`, floor, d, a.id)
}

// logStart is where an account's kept log starts: the commit before its
// log floor, with its digest.
type logStart struct {
	seq    int64
	digest []byte
}

// logFloors returns every account's log start, for the accounts whose log
// was cut at a floor.
func logFloors(ctx context.Context, q rowQuerier) (map[string]logStart, error) {
	if ok, err := hasTable(ctx, q, "compaction_state"); err != nil || !ok {
		return map[string]logStart{}, err
	}
	rows, err := q.QueryContext(ctx, `SELECT account_id, floor_seq, floor_digest FROM compaction_state WHERE floor_seq > 0`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]logStart{}
	for rows.Next() {
		var id string
		var h logStart
		if err := rows.Scan(&id, &h.seq, &h.digest); err != nil {
			return nil, err
		}
		h.seq-- // the commit before the floor
		out[id] = h
	}
	return out, rows.Err()
}

// HasCompactedBodies reports whether any body of the account was compacted.
func (a *AccountTx) HasCompactedBodies() (bool, error) {
	var n int
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT EXISTS (SELECT 1 FROM facts WHERE account_id = ?1 AND fact IS NULL)
		OR EXISTS (SELECT 1 FROM decisions WHERE account_id = ?1 AND decision IS NULL)`, a.id).Scan(&n)
	return n > 0, err
}

// ---- diagnostics

// CompactedBodyCounts returns how many facts and decisions of the account
// are compacted, and the bytes their bodies still hold.
func (a *AccountReader) CompactedBodyCounts() (compacted, kept, liveBytes int64, err error) {
	err = a.r.tx.QueryRowContext(a.r.ctx, `SELECT (SELECT COUNT(*) FROM facts WHERE account_id = ?1 AND fact IS NULL)
		+ (SELECT COUNT(*) FROM decisions WHERE account_id = ?1 AND decision IS NULL),
		(SELECT COUNT(*) FROM facts WHERE account_id = ?1 AND fact IS NOT NULL) + (SELECT COUNT(*) FROM decisions WHERE account_id = ?1 AND decision IS NOT NULL),
		(SELECT COALESCE(SUM(length(fact) + length(receipt)), 0) FROM facts WHERE account_id = ?1)
		+ (SELECT COALESCE(SUM(length(decision)), 0) FROM decisions WHERE account_id = ?1)`, a.id).Scan(&compacted, &kept, &liveBytes)
	return compacted, kept, liveBytes, err
}

// LogicalStateForTesting is an account's state as its readers see it, for
// comparing a compacted account with its uncompacted twin: every derived
// and archive table's rows (DerivedState's and the archive's), with the
// compact forms decoded and the body columns, the encodings and the
// self-contained forms left out.
func (s *Store) LogicalStateForTesting(ctx context.Context, accountID string) (map[string][]string, error) {
	out := map[string][]string{}
	tables := append(append([]string{}, rebuildCleared...), rebuildSaved...)
	tables = append(tables, "facts", "superseded_receipts", "transport_slots", "author_positions")
	omit := map[string]bool{"fact": true, "receipt": true, "decision": true, "encoding": true, "m_fact": true, "m_receipt": true, "m_decision": true,
		"m_resolver": true, "m_import": true, "receipt_hash": true}
	err := s.Read(ctx, func(r *ReadTx) error {
		for _, table := range tables {
			rows, err := r.tx.QueryContext(ctx, `SELECT * FROM `+table+` WHERE account_id = ?`, accountID)
			if err != nil {
				return err
			}
			cols, err := rows.Columns()
			if err != nil {
				rows.Close()
				return err
			}
			var list []string
			var encoded []int // contributions: rows whose effect is compact
			var effects []string
			for rows.Next() {
				vals := make([]any, len(cols))
				ptrs := make([]any, len(cols))
				for i := range vals {
					ptrs[i] = &vals[i]
				}
				if err := rows.Scan(ptrs...); err != nil {
					rows.Close()
					return err
				}
				var parts []string
				compact := false
				for i, v := range vals {
					if cols[i] == "encoding" {
						compact = fmt.Sprint(v) == "1"
					}
				}
				for i, v := range vals {
					if omit[cols[i]] {
						continue
					}
					if table == "contributions" && cols[i] == "effect" && compact {
						encoded = append(encoded, len(list))
						effects = append(effects, fmt.Sprint(v))
						parts = append(parts, "effect=\x00")
						continue
					}
					switch x := v.(type) {
					case []byte:
						parts = append(parts, fmt.Sprintf("%s=%x", cols[i], x))
					case nil:
						parts = append(parts, cols[i]+"=NULL")
					default:
						parts = append(parts, fmt.Sprintf("%s=%v", cols[i], x))
					}
				}
				list = append(list, fmt.Sprint(parts))
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return err
			}
			if len(effects) > 0 {
				dec, err := decodeEffects(ctx, r.tx, accountID, effects)
				if err != nil {
					return err
				}
				for j, i := range encoded {
					list[i] = strings.Replace(list[i], "effect=\x00", "effect="+dec[j], 1)
				}
			}
			slices.Sort(list)
			out[table] = list
		}
		return nil
	})
	return out, err
}

// CompactedAfterForTesting counts the compacted bodies published after f.
func (a *AccountReader) CompactedAfterForTesting(f [2]int64) (int, error) {
	var n int
	err := a.r.tx.QueryRowContext(a.r.ctx, `SELECT (SELECT COUNT(*) FROM facts WHERE account_id = ?1 AND fact IS NULL AND (pub_epoch, pub_seq) > (?2, ?3))
		+ (SELECT COUNT(*) FROM decisions WHERE account_id = ?1 AND decision IS NULL AND (pub_epoch, pub_seq) > (?2, ?3))`, a.id, f[0], f[1]).Scan(&n)
	return n, err
}

// FactsOfTypeForTesting returns the IDs of the account's facts of a type
// whose canonical body (or, compacted, whose ID) contains contains, in
// receipt order.
func (a *AccountReader) FactsOfTypeForTesting(typ, contains string) ([]string, error) {
	return queryStrings(a.r.ctx, a.r.tx, `SELECT op_id FROM facts WHERE account_id = ? AND type = ? AND (fact IS NULL OR instr(CAST(fact AS TEXT), ?) > 0)
		ORDER BY epoch, seq, receipt_index, op_id`, a.id, typ, contains)
}

// FirstFactOfTypeForTesting is the first of FactsOfTypeForTesting ("" for none).
func (a *AccountReader) FirstFactOfTypeForTesting(typ, contains string) (string, error) {
	ids, err := a.FactsOfTypeForTesting(typ, contains)
	if err != nil || len(ids) == 0 {
		return "", err
	}
	return ids[0], nil
}

// CompactionRowsForTesting counts, independently of compaction's own
// budget, rows a compaction transaction writes: each table's rows (or, for
// contributions and bodies, those compacted), so the difference between two
// counts is at most the rows written between them.
func (s *Store) CompactionRowsForTesting(ctx context.Context, account string) (map[string]int64, error) {
	out := map[string]int64{}
	err := s.Read(ctx, func(r *ReadTx) error {
		for name, q := range map[string]string{
			"id_keys":           `SELECT COUNT(*) FROM id_keys WHERE account_id = ?`,
			"catalog_values":    `SELECT COUNT(*) FROM catalog_values WHERE account_id = ?`,
			"no_media_evidence": `SELECT COUNT(*) FROM no_media_evidence WHERE account_id = ?`,
			"node_compaction":   `SELECT COUNT(*) FROM node_compaction WHERE account_id = ?`,
			"contributions":     `SELECT COUNT(*) FROM contributions WHERE account_id = ? AND encoding = 1`,
			"facts":             `SELECT COUNT(*) FROM facts WHERE account_id = ? AND fact IS NULL`,
			"decisions":         `SELECT COUNT(*) FROM decisions WHERE account_id = ? AND decision IS NULL`,
			"log_commits":       `SELECT COUNT(*) FROM log_commits WHERE account_id = ?`,
		} {
			var n int64
			if err := r.tx.QueryRowContext(ctx, q, account).Scan(&n); err != nil {
				return err
			}
			out[name] = n
		}
		return nil
	})
	return out, err
}

// ChangeNoMediaRowForTesting changes one of a node's no-media rows, as a
// bug or a disk could (a large node's verification).
func (s *Store) ChangeNoMediaRowForTesting(ctx context.Context, account, node string) error {
	return s.Write(ctx, func(w *WriteTx) error {
		_, err := w.tx.ExecContext(w.ctx, `UPDATE no_media_evidence SET episode_id = episode_id || '-changed' WHERE rowid = (SELECT rowid
			FROM no_media_evidence WHERE account_id = ? AND node_id = ? ORDER BY episode_id LIMIT 1)`, account, node)
		return err
	})
}

// ViewClockForTesting returns an account's read-model clock (generation and
// tick).
func (r *ReadTx) ViewClockForTesting(account string) ([2]int64, error) {
	var c [2]int64
	err := r.tx.QueryRowContext(r.ctx, `SELECT generation, tick FROM view_clock WHERE account_id = ?`, account).Scan(&c[0], &c[1])
	if errors.Is(err, sql.ErrNoRows) {
		return [2]int64{}, nil
	}
	return c, err
}

// decodeFault, when set (tests), corrupts every decoded compact
// contribution: a decoder fault the row checks do not see.
var decodeFault func(string) string

// CorruptDecodedForTesting makes every decoded compact contribution replace
// from with to, until the returned function is called.
func CorruptDecodedForTesting(from, to string) func() {
	decodeFault = func(s string) string { return strings.ReplaceAll(s, from, to) }
	return func() { decodeFault = nil }
}

// SpaceForTesting reports the database's bytes per table and index (from
// SQLite's dbstat), its live bytes ((page_count − freelist_count) ×
// page_size) and its file size in pages × page size.
func (r *ReadTx) SpaceForTesting() (tables map[string]int64, live, file int64, err error) {
	tables = map[string]int64{}
	rows, err := r.tx.QueryContext(r.ctx, `SELECT name, SUM(pgsize) FROM dbstat GROUP BY name`)
	if err == nil {
		for rows.Next() {
			var name string
			var n int64
			if err := rows.Scan(&name, &n); err != nil {
				rows.Close()
				return nil, 0, 0, err
			}
			tables[name] = n
		}
		rows.Close()
	}
	var pages, free, size int64
	if err := r.tx.QueryRowContext(r.ctx, `SELECT (SELECT page_count FROM pragma_page_count), (SELECT freelist_count FROM pragma_freelist_count),
		(SELECT page_size FROM pragma_page_size)`).Scan(&pages, &free, &size); err != nil {
		return nil, 0, 0, err
	}
	return tables, (pages - free) * size, pages * size, nil
}

// VacuumedSpaceForTesting writes a vacuumed copy of the database (as a
// backup and compact-file write it) to path and reports its space as
// SpaceForTesting does.
func (s *Store) VacuumedSpaceForTesting(ctx context.Context, path string) (map[string]int64, int64, int64, error) {
	if err := s.copyInto(ctx, path); err != nil {
		return nil, 0, 0, err
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, 0, 0, err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, 0, 0, err
	}
	defer tx.Rollback()
	return (&ReadTx{tx: tx, ctx: ctx}).SpaceForTesting()
}
