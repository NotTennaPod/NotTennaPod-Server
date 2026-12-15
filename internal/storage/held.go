package storage

import (
	"database/sql"
	"errors"
	"math"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
)

// Held entries (PROTOCOL §17.14): what a recovery upload joins, and what an
// end step decides for a staged derivation, is held out of the archive
// (joined_facts, joined_decisions, joined_superseded_receipts) until the
// publication that derives it moves it in, in its commit. No reader of the
// archive sees a held entry; a transaction that holds them (HoldJoins) reads
// the archive with them, through views named by archive(): the joiner, to
// find what its own request joined, and the derivation's replay.

// heldTables are the archive tables whose held rows HoldJoins shows.
var heldTables = map[string]bool{"facts": true, "decisions": true, "superseded_receipts": true}

// AtPublication stands, in a held row, for the revision of the commit that
// publishes it, which only the publication knows.
var AtPublication = Revision{Epoch: math.MaxInt64, Seq: math.MaxInt64}

// HoldJoins makes the transaction's account read the archive with the held
// entries of its pending derivation and, in a main file, archive what it
// joins as held entries. A main file's views read its own tables, a replay
// base's the archive's (arch).
func (a *AccountTx) HoldJoins() error {
	if err := a.fence(); err != nil {
		return err
	}
	schema, decided := "main", ""
	if a.IsBase() {
		// A derivation's staging file holds the provisional resolutions its
		// end pass decided (StageDecisions).
		schema, decided = a.w.store.archive, ` UNION ALL SELECT `+decisionColumns+` FROM main.joined_decisions`
	}
	cols := `account_id, ` + factColumns + `, receipt_hash`
	for _, q := range []string{
		`CREATE TEMP VIEW IF NOT EXISTS held_facts AS SELECT ` + cols + ` FROM ` + schema + `.facts f
			WHERE NOT EXISTS (SELECT 1 FROM ` + schema + `.joined_facts j WHERE j.account_id = f.account_id AND j.op_id = f.op_id)
			UNION ALL SELECT ` + cols + ` FROM ` + schema + `.joined_facts`,
		`CREATE TEMP VIEW IF NOT EXISTS held_decisions AS SELECT ` + decisionColumns + ` FROM ` + schema + `.decisions
			UNION ALL SELECT ` + decisionColumns + ` FROM ` + schema + `.joined_decisions` + decided,
		`CREATE TEMP VIEW IF NOT EXISTS held_superseded_receipts AS SELECT ` + supersededColumns + ` FROM ` + schema + `.superseded_receipts
			UNION ALL SELECT ` + supersededColumns + ` FROM ` + schema + `.joined_superseded_receipts`,
	} {
		if _, err := a.w.tx.ExecContext(a.w.ctx, q); err != nil {
			return err
		}
	}
	a.held = true
	return nil
}

const (
	decisionColumns   = `account_id, decision_id, decision_type, subject, epoch, seq, normalized_time, decision, pub_epoch, pub_seq`
	supersededColumns = `account_id, op_id, epoch, seq, receipt_index, receipt, replaced_at, receipt_hash, admitted, normalized_time`
)

// StageDecisions keeps, in a derivation's staging file, the decisions its
// end pass made, which its replay reads with the archive (HoldJoins).
func (a *AccountTx) StageDecisions(rows []DecisionRow) error {
	if !a.IsBase() {
		return errors.New("storage: decisions are staged in a derivation's staging file")
	}
	for _, d := range rows {
		if _, err := a.w.tx.ExecContext(a.w.ctx, `INSERT INTO main.joined_decisions (`+decisionColumns+`) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			a.id, d.DecisionID, d.DecisionType, d.Subject, d.Epoch, d.Seq, d.NormalizedTime, d.Decision, d.PubEpoch, d.PubSeq); err != nil {
			return err
		}
	}
	return nil
}

// StopHolding ends HoldJoins without publishing what is held.
func (a *AccountTx) StopHolding() { a.held = false }

// holding reports whether the transaction archives what it joins as held
// entries (a main file's, after HoldJoins).
func (a *AccountTx) holding() bool { return a.held && !a.IsBase() }

// ownDecisions is the store's table of decisions: a main file's archive
// (with the held ones while holding), a replay base's the replay's own.
func (a *AccountTx) ownDecisions() string {
	if a.holding() {
		return "temp.held_decisions"
	}
	return "decisions"
}

// putHeldFact holds a fact as the publication leaves it.
func (a *AccountTx) putHeldFact(f FactRow) error {
	_, err := a.w.tx.ExecContext(a.w.ctx, `INSERT OR REPLACE INTO joined_facts (account_id, `+factColumns+`, receipt_hash)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, a.id, f.OpID, f.ContentHash, f.Fact, f.Receipt, f.Type, f.TypeVersion, f.Outcome,
		f.Frontier, f.Epoch, f.Seq, f.ReceiptIndex, f.PubEpoch, f.PubSeq, f.NodePubEpoch, f.NodePubSeq, ReceiptHash(f.Receipt))
	return err
}

// HeldFact reports whether a fact is held for the account's pending
// derivation (a push of it waits for the publication).
func (a *AccountTx) HeldFact(opID string) (bool, error) {
	var n int
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT EXISTS (SELECT 1 FROM joined_facts WHERE account_id = ? AND op_id = ?)`, a.id, opID).Scan(&n)
	return n == 1, err
}

// PublishHeld moves the account's held entries into the archive, in the
// commit at rev, and ends holding: a held fact takes its place (a new one,
// or the archived one it replaces), its decisions and kept receipts join
// the archive's.
func (a *AccountTx) PublishHeld(rev Revision) error {
	at := func(c string) string {
		return `IIF(` + c + `_epoch = ?2, ?3, ` + c + `_epoch), IIF(` + c + `_epoch = ?2, ?4, ` + c + `_seq)`
	}
	set := `content_hash = excluded.content_hash, fact = excluded.fact, receipt = excluded.receipt, type = excluded.type,
		type_version = excluded.type_version, outcome = excluded.outcome, frontier = excluded.frontier, epoch = excluded.epoch, seq = excluded.seq,
		receipt_index = excluded.receipt_index, pub_epoch = excluded.pub_epoch, pub_seq = excluded.pub_seq, node_pub_epoch = excluded.node_pub_epoch,
		node_pub_seq = excluded.node_pub_seq, receipt_hash = excluded.receipt_hash`
	for _, q := range []string{
		`INSERT INTO facts (account_id, ` + factColumns + `, receipt_hash)
			SELECT account_id, op_id, content_hash, fact, receipt, type, type_version, outcome, frontier, epoch, seq, receipt_index, ` + at("pub") + `,
				` + at("node_pub") + `, receipt_hash FROM joined_facts WHERE account_id = ?1 ORDER BY rowid
			ON CONFLICT (account_id, op_id) DO UPDATE SET ` + set,
		`INSERT INTO decisions (` + decisionColumns + `) SELECT account_id, decision_id, decision_type, subject, epoch, seq, normalized_time, decision,
			` + at("pub") + ` FROM joined_decisions WHERE account_id = ?1 ORDER BY rowid`,
		`INSERT OR IGNORE INTO superseded_receipts (` + supersededColumns + `) SELECT ` + supersededColumns + `
			FROM joined_superseded_receipts WHERE account_id = ?1 ORDER BY rowid`,
		`DELETE FROM joined_facts WHERE account_id = ?1`,
		`DELETE FROM joined_decisions WHERE account_id = ?1`,
		`DELETE FROM joined_superseded_receipts WHERE account_id = ?1`,
	} {
		if _, err := a.w.tx.ExecContext(a.w.ctx, q, a.id, AtPublication.Epoch, rev.Epoch, rev.Seq); err != nil {
			return err
		}
	}
	a.held = false
	return nil
}

// KeepJoinedBody keeps, with the account's pending derivation (marked
// first), what its commit carries for held entries: the recovered facts with
// their receipts and the decisions, after any kept before.
func (a *AccountTx) KeepJoinedBody(accepted, decisions []any) error {
	held, ok, err := a.joinedBody()
	if err != nil {
		return err
	} else if !ok {
		return errors.New("storage: held entries without a pending derivation")
	}
	held["accepted"] = append(held["accepted"], accepted...)
	held["decisions"] = append(held["decisions"], decisions...)
	body, err := contract.Canonical(map[string]any{"accepted": held["accepted"], "decisions": held["decisions"]})
	if err != nil {
		return err
	}
	return a.execOne(`UPDATE derivations SET joined = ? WHERE account_id = ?`, body, a.id)
}

// PublishJoined publishes, in the commit at rev, the account's held entries
// (PublishHeld), and returns what that commit carries for them.
func (a *AccountTx) PublishJoined(rev Revision) (accepted, decisions []any, err error) {
	held, ok, err := a.joinedBody()
	if err != nil {
		return nil, nil, err
	} else if !ok {
		return nil, nil, a.PublishHeld(rev)
	}
	if _, err := a.w.tx.ExecContext(a.w.ctx, `UPDATE derivations SET joined = NULL WHERE account_id = ?`, a.id); err != nil {
		return nil, nil, err
	}
	return held["accepted"], held["decisions"], a.PublishHeld(rev)
}

// joinedBody reads what the pending derivation keeps (false: none pending).
func (a *AccountTx) joinedBody() (map[string][]any, bool, error) {
	var raw []byte
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT joined FROM derivations WHERE account_id = ?`, a.id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	} else if err != nil {
		return nil, false, err
	}
	held := map[string][]any{}
	if raw == nil {
		return held, true, nil
	}
	v, err := contract.DecodeJSON(raw)
	if err != nil {
		return nil, false, err
	}
	obj, _ := v.(map[string]any)
	for _, k := range []string{"accepted", "decisions"} {
		held[k], _ = obj[k].([]any)
	}
	return held, true, nil
}

// HeldReachBase reports whether the account's held joins change what its
// replay base at b holds (what PROTOCOL §17.13's guards (a)–(c) refuse once
// the account is compacted): an entry at or before F, a receipt or a
// superseded receipt of a fact at or before F, or a decision on a subject an
// entry at or before F read. A derivation of them starts before F.
func (a *AccountTx) HeldReachBase(b BaseState) (bool, error) {
	before := func(t string) string {
		return `(` + t + `.epoch < ?2 OR (` + t + `.epoch = ?2 AND ` + t + `.seq <= ?3))`
	}
	factBefore := func(t string) string {
		return `EXISTS (SELECT 1 FROM facts f WHERE f.account_id = ` + t + `.account_id AND f.op_id = ` + t + `.op_id AND ` + before("f") + `)`
	}
	var n int
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT
		EXISTS (SELECT 1 FROM joined_facts j WHERE j.account_id = ?1 AND (`+before("j")+` OR `+factBefore("j")+`))
		OR EXISTS (SELECT 1 FROM joined_decisions d WHERE d.account_id = ?1 AND (`+before("d")+`
			OR EXISTS (SELECT 1 FROM base_reads r WHERE r.account_id = d.account_id AND r.kind = 'subject' AND r.key = d.decision_type || char(0) || d.subject)))
		OR EXISTS (SELECT 1 FROM joined_superseded_receipts s WHERE s.account_id = ?1 AND (`+before("s")+` OR `+factBefore("s")+`
			OR EXISTS (SELECT 1 FROM joined_facts j WHERE j.account_id = s.account_id AND j.op_id = s.op_id AND `+before("j")+`)))`,
		a.id, b.At.Epoch, b.At.Seq).Scan(&n)
	return n == 1, err
}
