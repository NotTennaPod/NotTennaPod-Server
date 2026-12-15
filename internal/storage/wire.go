package storage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Protocol 2's wire state (PROTOCOL §17.1, §17.8, §17.11): each
// installation's declared version and latest issued sync stamp, and the
// change positions of the account's records.

// GateWindow is how recently an installation must have been seen to hold an
// account's first compaction (PROTOCOL §17.1).
const GateWindow = 30 * 24 * 60 * 60 * 1000 // ms

// NoteProtocol records that an installation's authenticated request carried
// protocol version v: the installation's declared version only rises
// (PROTOCOL §17.1).
func (a *AccountTx) NoteProtocol(installID string, v int) error {
	_, err := a.w.tx.ExecContext(a.w.ctx, `UPDATE installations SET protocol = ? WHERE account_id = ? AND install_id = ? AND protocol < ?`,
		v, a.id, installID, v)
	return err
}

// IssuedStamp is the latest sync stamp the server issued to an installation:
// its library, head and time (PROTOCOL §17.8).
type IssuedStamp struct {
	LogID string
	Epoch int64
	Seq   int64
	Time  int64
}

// SyncNote is a request's stamp bookkeeping (PROTOCOL §17.8): the cursor
// the installation presented (nil: none), which acknowledges its latest
// stamp when at or after that stamp's head on the same log and epoch, and
// the stamp the request was issued (nil: none).
type SyncNote struct {
	Presented *Head
	Issued    *IssuedStamp
}

// Due reports whether the note changes anything for the installation as
// read: a stamp to record, or one the presented cursor acknowledges.
func (n SyncNote) Due(i Installation) bool {
	if n.Issued != nil {
		return true
	}
	c := n.Presented
	return c != nil && i.StampTime > 0 && i.StampLog == c.LogID && i.StampEpoch == c.Epoch && i.StampSeq <= c.Seq &&
		(i.LastSyncedAt == nil || *i.LastSyncedAt < i.StampTime)
}

// NoteSync writes a request's stamp bookkeeping: last_synced_at takes the
// latest stamp's time when the presented cursor acknowledges it, then the
// issued stamp becomes the latest. A stamp whose response was lost is
// never acknowledged: the cursor it would have carried is never presented.
func (a *AccountTx) NoteSync(installID string, n SyncNote) error {
	if c := n.Presented; c != nil {
		if _, err := a.w.tx.ExecContext(a.w.ctx, `UPDATE installations SET last_synced_at = stamp_time
			WHERE account_id = ? AND install_id = ? AND stamp_log = ? AND stamp_epoch = ? AND stamp_seq <= ? AND stamp_time > 0
				AND COALESCE(last_synced_at, 0) < stamp_time`, a.id, installID, c.LogID, c.Epoch, c.Seq); err != nil {
			return err
		}
	}
	if i := n.Issued; i != nil {
		if _, err := a.w.tx.ExecContext(a.w.ctx, `UPDATE installations SET stamp_log = ?, stamp_epoch = ?, stamp_seq = ?, stamp_time = ?
			WHERE account_id = ? AND install_id = ? AND stamp_time <= ?`, i.LogID, i.Epoch, i.Seq, i.Time, a.id, installID, i.Time); err != nil {
			return err
		}
	}
	return nil
}

// ProtocolGate is the account gate of PROTOCOL §17.1, for an account not
// yet compacted: "" once every installation seen in the last 30 days
// (GateWindow, before nowMillis) has declared protocol 2, otherwise what
// holds it, as the service page names it ("Waiting for: iPad (app 1.4) to
// update"). Revoked and superseded installations do not count.
func (a *AccountTx) ProtocolGate(nowMillis int64) (string, error) {
	return protocolGate(a.w.ctx, a.w.tx, a.id, nowMillis)
}

// ProtocolGate is AccountTx.ProtocolGate in a read snapshot.
func (a *AccountReader) ProtocolGate(nowMillis int64) (string, error) {
	return protocolGate(a.r.ctx, a.r.tx, a.id, nowMillis)
}

func protocolGate(ctx context.Context, q rowQuerier, accountID string, nowMillis int64) (string, error) {
	rows, err := q.QueryContext(ctx, `SELECT name, app_version FROM installations
		WHERE account_id = ? AND protocol < 2 AND last_seen_at >= ? AND revoked_at IS NULL AND superseded_by IS NULL
		ORDER BY created_at, install_id`, accountID, nowMillis-GateWindow)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name, version string
		if err := rows.Scan(&name, &version); err != nil {
			return "", err
		}
		if name == "" {
			name = "a device"
		}
		if version != "" {
			name += " (app " + version + ")"
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil || len(names) == 0 {
		return "", err
	}
	return "Waiting for: " + strings.Join(names, ", ") + " to update", nil
}

// ---- change positions (PROTOCOL §17.11)

// notePositions records the change positions of a commit's records: each
// key the commit writes or removes takes its seq. Every commit that changes
// a record lists it (that is how devices learn of it), so this is the one
// place positions are written.
func (a *AccountTx) notePositions(seq int64, records []any) error {
	if a.IsBase() {
		return nil // a replay base serves no snapshot
	}
	for _, r := range records {
		m, ok := r.(map[string]any)
		if !ok {
			return fmt.Errorf("storage: a commit's record is %T", r)
		}
		entity, _ := m["entity"].(string)
		id, _ := m["id"].(string)
		group, _ := m["field_group"].(string)
		if _, err := a.w.tx.ExecContext(a.w.ctx, `INSERT INTO record_changes (account_id, entity, entity_id, field_group, seq) VALUES (?, ?, ?, ?, ?)
			ON CONFLICT (account_id, entity, entity_id, field_group) DO UPDATE SET seq = excluded.seq`, a.id, entity, id, group, seq); err != nil {
			return err
		}
	}
	return nil
}

// ChangesFrom is the account's change-position start: the head at which its
// records' change positions began (PROTOCOL §17.11, §17.17).
func (a *AccountReader) ChangesFrom() (int64, error) {
	var n int64
	err := a.r.tx.QueryRowContext(a.r.ctx, `SELECT changes_from FROM account_logs WHERE account_id = ?`, a.id).Scan(&n)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrNoAccount
	}
	return n, err
}

// RecordKey names a record.
type RecordKey struct{ Entity, EntityID, FieldGroup string }

// Compare orders keys as records are ordered: bytewise by entity, ID and
// field group.
func (k RecordKey) Compare(o RecordKey) int {
	if c := strings.Compare(k.Entity, o.Entity); c != 0 {
		return c
	}
	if c := strings.Compare(k.EntityID, o.EntityID); c != 0 {
		return c
	}
	return strings.Compare(k.FieldGroup, o.FieldGroup)
}

// ChangedKeys returns, in key order, every key whose record a commit after
// since wrote or removed (PROTOCOL §17.11): what a delta from since carries.
func (a *AccountReader) ChangedKeys(since int64) ([]RecordKey, error) {
	rows, err := a.r.tx.QueryContext(a.r.ctx, `SELECT entity, entity_id, field_group FROM record_changes WHERE account_id = ? AND seq > ?
		ORDER BY entity, entity_id, field_group`, a.id, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RecordKey
	for rows.Next() {
		var k RecordKey
		if err := rows.Scan(&k.Entity, &k.EntityID, &k.FieldGroup); err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

// MergeKeys returns the sorted union of sorted keys and more (unsorted).
func MergeKeys(sorted []RecordKey, more []RecordKey) []RecordKey {
	out := append(slices.Clone(sorted), more...)
	slices.SortFunc(out, RecordKey.Compare)
	return slices.Compact(out)
}

// EachRecord calls fn for every live record in key order, restricted to
// field groups when groups is not empty, reading them in pages.
func (a *AccountReader) EachRecord(groups []string, fn func(RecordRow) error) error {
	want := map[string]bool{}
	for _, g := range groups {
		want[g] = true
	}
	var after RecordKey
	first := true
	for {
		rows, err := a.r.tx.QueryContext(a.r.ctx, `SELECT entity, entity_id, field_group, value, provenance FROM records
			WHERE account_id = ?1 AND (?2 OR (entity, entity_id, field_group) > (?3, ?4, ?5))
			ORDER BY entity, entity_id, field_group LIMIT 2000`, a.id, first, after.Entity, after.EntityID, after.FieldGroup)
		if err != nil {
			return err
		}
		var page []RecordRow
		for rows.Next() {
			var r RecordRow
			if err := rows.Scan(&r.Entity, &r.EntityID, &r.FieldGroup, &r.Value, &r.Provenance); err != nil {
				rows.Close()
				return err
			}
			page = append(page, r)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, r := range page {
			if len(want) == 0 || want[r.FieldGroup] {
				if err := fn(r); err != nil {
					return err
				}
			}
		}
		if len(page) < 2000 {
			return nil
		}
		last := page[len(page)-1]
		after, first = RecordKey{last.Entity, last.EntityID, last.FieldGroup}, false
	}
}

// Frontier returns the account's causal frontier, sorted bytewise.
func (a *AccountReader) Frontier() ([]string, error) {
	return queryStrings(a.r.ctx, a.r.tx, `SELECT node_id FROM causal_frontier WHERE account_id = ? ORDER BY node_id`, a.id)
}

// QueueKeys returns every scope's latest layout key write in a read
// snapshot, by scope.
func (a *AccountReader) QueueKeys() ([]KeyWrite, error) {
	rows, err := a.r.tx.QueryContext(a.r.ctx, `SELECT scope, queue_key, position_id, node_id, epoch, seq, idx FROM queue_keys WHERE account_id = ?
		ORDER BY scope`, a.id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []KeyWrite
	for rows.Next() {
		var k KeyWrite
		if err := rows.Scan(&k.Scope, &k.Key, &k.PositionID, &k.Node, &k.Epoch, &k.Seq, &k.Index); err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

// OnChain reports whether a commit (epoch, seq, digest) a device names is
// a commit of the account's current chain the server can verify (PROTOCOL
// §17.11): a header the server holds, in its log or its commit index, with
// that digest and that epoch (the commit's own), and still in the log, the
// commit before its floor, or at or after the recovery floor f. Genesis is
// no commit: a device that holds nothing gets a full snapshot.
func (a *AccountReader) OnChain(epoch, seq int64, digest []byte, f [2]int64) (bool, error) {
	var d []byte
	var e int64
	var indexed bool
	err := a.r.tx.QueryRowContext(a.r.ctx, `SELECT digest, epoch, 0 FROM log_commits WHERE account_id = ?1 AND seq = ?2
		UNION ALL SELECT digest, epoch, 1 FROM commit_index WHERE account_id = ?1 AND seq = ?2 LIMIT 1`, a.id, seq).Scan(&d, &e, &indexed)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil || !bytes.Equal(d, digest) || e != epoch {
		return false, err
	}
	if !indexed {
		return true, nil
	}
	cs, _, err := a.CompactionState()
	if err != nil {
		return false, err
	}
	return seq >= cs.FloorSeq-1 || e > f[0] || e == f[0] && seq >= f[1], nil
}

// ---- what the history checks read (PROTOCOL §17.9, §17.16)

// CommitTime is the commit time of commit seq in the log or the commit
// index (ErrNotFound when neither keeps it).
func (a *AccountTx) CommitTime(seq int64) (int64, error) {
	return commitTime(a.w.ctx, a.w.tx, a.id, seq)
}

// CommitTime is AccountTx.CommitTime in a read snapshot.
func (a *AccountReader) CommitTime(seq int64) (int64, error) {
	return commitTime(a.r.ctx, a.r.tx, a.id, seq)
}

func commitTime(ctx context.Context, q rowQuerier, accountID string, seq int64) (int64, error) {
	var t int64
	err := q.QueryRowContext(ctx, `SELECT committed_at FROM log_commits WHERE account_id = ?1 AND seq = ?2
		UNION ALL SELECT committed_at FROM commit_index WHERE account_id = ?1 AND seq = ?2 LIMIT 1`, accountID, seq).Scan(&t)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrNotFound
	}
	return t, err
}

// Downtime is the server's downtime between two times, from its running
// record (PROTOCOL §17.8; ReadTx.Downtime), in ms.
func (a *AccountTx) Downtime(from, to int64) (int64, error) {
	d, err := downtime(a.w.ctx, a.w.tx, from, to)
	return d.Milliseconds(), err
}

// Downtime is AccountTx.Downtime in a read snapshot.
func (a *AccountReader) Downtime(from, to int64) (int64, error) {
	d, err := a.r.Downtime(from, to)
	return d.Milliseconds(), err
}

// SealItem is commit seq's own seal as pull pages and state snapshots
// carry it (PROTOCOL §17.10, §17.11): {…, members}; false when the server
// keeps none (a commit before the seals were written, or before the
// smaller of F and the log floor).
func (a *AccountReader) SealItem(seq int64) (map[string]any, bool, error) {
	s, members, ok, err := a.SealOf(seq)
	if err != nil || !ok {
		return nil, false, err
	}
	v := s.Value()
	v["members"] = membersValue(members)
	return map[string]any{"seal": v}, true, nil
}

// Library is an account's current library as a device learns it at sign-in
// and on a protocol-2 lineage_unknown (PROTOCOL §17.16). A library a
// Replace published was created when it replaced the earlier one
// (ReplacedAt); any other was created with its account.
type Library struct {
	LogID      string
	CreatedAt  int64
	ReplacedAt *int64
}

// Value is the library as the wire carries it.
func (l Library) Value() map[string]any {
	v := map[string]any{"log_id": l.LogID, "created_at": l.CreatedAt}
	if l.ReplacedAt != nil {
		v["replaced_at"] = *l.ReplacedAt
	}
	return v
}

// Library returns the account's current library.
func (a *AccountTx) Library() (Library, error) { return library(a.w.ctx, a.w.tx, a.id) }

// Library is AccountTx.Library in a read snapshot.
func (a *AccountReader) Library() (Library, error) { return library(a.r.ctx, a.r.tx, a.id) }

func library(ctx context.Context, q rowQuerier, accountID string) (Library, error) {
	var l Library
	// A published replace's row is set when it publishes and never after.
	err := q.QueryRowContext(ctx, `SELECT l.log_id, COALESCE(i.updated_at, a.created_at), i.updated_at FROM account_logs l JOIN accounts a USING (account_id)
		LEFT JOIN imports i ON i.account_id = l.account_id AND i.log_id = l.log_id AND i.replaces = 1 AND i.status = 'published'
		WHERE l.account_id = ?`, accountID).Scan(&l.LogID, &l.CreatedAt, &l.ReplacedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Library{}, ErrNoAccount
	}
	return l, err
}

// EvidenceEntry is an archive entry published after a position: a fact
// (with its receipt and the superseded receipts kept beside it) or a
// decision, with its publication position.
type EvidenceEntry struct {
	Kind       string // "fact" or "decision"
	ID         string
	Cut        bool // an accepted removal, clear or reset (a fact), whose coverage follows it
	Epoch, Seq int64
	Body       []byte   // the fact, or the decision
	Receipt    []byte   // a fact's receipt
	Superseded [][]byte // a fact's superseded receipts, in receipt order
}

// EachEvidence calls fn for every fact and decision published after the
// position (PROTOCOL §17.11: the state snapshot's evidence), by publication
// position; within a commit facts by receipt position, then decisions.
func (a *AccountReader) EachEvidence(after [2]int64, fn func(EvidenceEntry) error) error {
	rows, err := a.r.tx.QueryContext(a.r.ctx, `SELECT 0, op_id, pub_epoch, pub_seq, receipt_index, `+acceptedCut+`
			FROM facts f WHERE account_id = ?1 AND (pub_epoch, pub_seq) > (?2, ?3) AND fact IS NOT NULL
		UNION ALL SELECT 1, decision_id, pub_epoch, pub_seq, 0, 0 FROM decisions
			WHERE account_id = ?1 AND (pub_epoch, pub_seq) > (?2, ?3) AND decision IS NOT NULL
		ORDER BY 3, 4, 1, 5, 2`, a.id, after[0], after[1])
	if err != nil {
		return err
	}
	var entries []EvidenceEntry
	for rows.Next() {
		var e EvidenceEntry
		var kind, index int64
		if err := rows.Scan(&kind, &e.ID, &e.Epoch, &e.Seq, &index, &e.Cut); err != nil {
			rows.Close()
			return err
		}
		e.Kind = map[int64]string{0: "fact", 1: "decision"}[kind]
		entries = append(entries, e)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, e := range entries {
		if e.Kind == "decision" {
			if e.Body, err = a.DecisionBytes(e.ID); err != nil {
				return err
			}
		} else {
			if e.Body, e.Receipt, err = a.FactBytes(e.ID); err != nil {
				return err
			}
			if e.Superseded, err = queryBlobs(a.r.ctx, a.r.tx, `SELECT receipt FROM superseded_receipts WHERE account_id = ? AND op_id = ?
				ORDER BY epoch, seq, receipt_index`, a.id, e.ID); err != nil {
				return err
			}
		}
		if err := fn(e); err != nil {
			return err
		}
	}
	return nil
}

func queryBlobs(ctx context.Context, q rowQuerier, query string, args ...any) ([][]byte, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out [][]byte
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return nil, err
		}
		if b != nil {
			out = append(out, b)
		}
	}
	return out, rows.Err()
}

// RecordCount is how many live records the account has.
func (a *AccountReader) RecordCount() (int64, error) {
	var n int64
	err := a.r.tx.QueryRowContext(a.r.ctx, `SELECT COUNT(*) FROM records WHERE account_id = ?`, a.id).Scan(&n)
	return n, err
}

// ---- cut coverage (PROTOCOL §17.12)

// acceptedCut is the one definition of a cut whose coverage the server
// serves (PROTOCOL §17.12), over a facts row aliased f: a clear or a reset
// its receipt admits, or a removal that applied somewhere (its contribution
// holds its covered list). A removal that applied nowhere (its episode
// unknown or closed) covers nothing and has no answer.
const acceptedCut = `(f.type IN ('history.clear', 'statistics.reset') AND f.outcome != 'rejected'
	OR f.type = 'history.remove' AND EXISTS (SELECT 1 FROM contributions c WHERE c.account_id = f.account_id AND c.node_id = f.op_id))`

// CutsPublished lists the accepted cuts (acceptedCut) that commit (epoch,
// seq) published, by op ID. A pull asks once per commit: the commit's facts
// are found by publication (facts_by_publication) and sorted here, so the
// query never walks the account's facts in op ID order instead.
func (a *AccountReader) CutsPublished(epoch, seq int64) ([]string, error) {
	ids, err := queryStrings(a.r.ctx, a.r.tx, `SELECT op_id FROM facts f WHERE account_id = ? AND pub_epoch = ? AND pub_seq = ? AND fact IS NOT NULL
		AND `+acceptedCut, a.id, epoch, seq)
	slices.Sort(ids)
	return ids, err
}

// publishedAt joins a node's publication position (as pe, ps): a fact's
// node's, or a decision's (an import's listening).
func publishedAt(node string) string {
	return ` LEFT JOIN facts f ON f.account_id = ?1 AND f.op_id = ` + node + `
		LEFT JOIN decisions d ON d.account_id = ?1 AND d.decision_id = ` + node
}

const pubPosition = `(COALESCE(f.node_pub_epoch, d.pub_epoch), COALESCE(f.node_pub_seq, d.pub_seq))`

// CutCoverage is the answer an accepted cut is served with (PROTOCOL
// §17.12): a removal's whole covered list, from its contribution, with the
// entries' times; a clear's or a reset's through and the candidates it does
// not cover published at or before through: those it left at its
// admission. (Its domain's entries published after it are never at or
// before through: a pull's through is at most the floor of a cursor
// before the cut's commit, and a snapshot's is F, before the evidence it
// serves.) ok is false for a fact that is no accepted cut.
func (a *AccountReader) CutCoverage(cut string, through Revision) (map[string]any, bool, error) {
	ctx, tx := a.r.ctx, a.r.tx
	var typ string
	err := tx.QueryRowContext(ctx, `SELECT type FROM facts f WHERE account_id = ? AND op_id = ? AND `+acceptedCut, a.id, cut).Scan(&typ)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	} else if err != nil {
		return nil, false, err
	}
	switch typ {
	case "history.remove":
		var effect string
		var encoding int64
		err := tx.QueryRowContext(ctx, `SELECT effect, encoding FROM contributions WHERE account_id = ? AND node_id = ? ORDER BY scope LIMIT 1`, a.id, cut).
			Scan(&effect, &encoding)
		if err != nil {
			return nil, false, err
		}
		if encoding == 1 {
			dec, err := decodeEffects(ctx, tx, a.id, []string{effect})
			if err != nil {
				return nil, false, err
			}
			effect = dec[0]
		}
		var e struct {
			Covered []string `json:"covered"`
		}
		if err := json.Unmarshal([]byte(effect), &e); err != nil {
			return nil, false, err
		}
		slices.Sort(e.Covered)
		covered := make([]any, 0, len(e.Covered))
		for _, n := range e.Covered {
			var t int64
			if err := tx.QueryRowContext(ctx, `SELECT normalized_time FROM causal_nodes WHERE account_id = ? AND node_id = ?`, a.id, n).Scan(&t); err != nil {
				return nil, false, fmt.Errorf("storage: the time of %s, which removal %s covers: %w", n, cut, err)
			}
			covered = append(covered, map[string]any{"node": n, "time": t})
		}
		return map[string]any{"cut": cut, "covered": covered}, true, nil
	case "history.clear", "statistics.reset":
		nodes, err := queryStrings(ctx, tx, `SELECT u.node_id FROM cut_uncovered u`+publishedAt("u.node_id")+` WHERE u.account_id = ?1 AND u.cut = ?4
			AND `+pubPosition+` <= (?2, ?3) ORDER BY u.node_id`, a.id, through.Epoch, through.Seq, cut)
		if err != nil {
			return nil, false, err
		}
		uncovered := make([]any, 0, len(nodes))
		for _, n := range nodes {
			uncovered = append(uncovered, n)
		}
		return map[string]any{"cut": cut, "through": []any{through.Epoch, through.Seq}, "uncovered": uncovered}, true, nil
	}
	return nil, false, nil
}
