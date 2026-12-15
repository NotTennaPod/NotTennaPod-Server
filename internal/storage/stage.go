package storage

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/private"
)

// A staged derivation (PROTOCOL §17.14): an account is derived in a staging
// file that starts from a checkpoint (a clone of the library's replay base,
// a clone of a restore checkpoint, or an empty base), replaying only the
// archive after it; the main file's writer is held only while the rows the
// derivation changed are written. The staging file is a base store (its
// archive is the main file, attached read-only as "arch"), so the replay
// reads the archive by key, never whole.
//
// Every row the staging file's derived tables gain, lose or change while the
// derivation runs is noted by key (temporary triggers on the staging
// connection write the keys to stage_touched_* tables of the staging file):
// the end pass keeps each refold's result from them. The publication
// compares every row of the account with the main file's, outside the
// writer, and writes the ones that differ (PROTOCOL §17.14). Rows keep
// their relative order (several readers order by rowid: identity evidence,
// catalog insertion rank, causal dependents): a row the main file lacks
// goes after every row it keeps, and rows after it in the staging file's
// order are written again after it.

// StageInfo says how a derivation's staging file was made.
type StageInfo struct {
	From   string        // "base", "checkpoint" or "empty"
	Cloned bool          // a copy-on-write clone (else a byte copy, or a new file)
	Took   time.Duration // making and opening the file
	Bytes  int64         // the checkpoint's size
}

// StageDerivation makes the staging file of an account's derivation in its
// staging folder, from the checkpoint file at from ("" for an empty base),
// and opens it as a base store over this store's main file. The caller
// closes it with CloseStage.
func (s *Store) StageDerivation(ctx context.Context, accountID, from, kind string) (*Store, StageInfo, error) {
	started := time.Now()
	info := StageInfo{From: kind}
	if s.archive != "" || s.dbPath == "" {
		return nil, info, errors.New("storage: a derivation stages over a main file")
	}
	dir := s.RebuildStagingDir(accountID)
	if err := os.RemoveAll(dir); err != nil {
		return nil, info, err
	}
	if err := private.RealDir(filepath.Join(s.dir, rebuildStagingDir)); err != nil {
		return nil, info, err
	}
	if err := private.RealDir(dir); err != nil {
		return nil, info, err
	}
	const name = "derivation.db"
	if from != "" {
		if fi, err := os.Stat(from + "-wal"); err == nil && fi.Size() > 0 {
			return nil, info, fmt.Errorf("storage: the checkpoint %s is open (it has a write-ahead log)", filepath.Base(from))
		}
		fi, err := os.Stat(from)
		if err != nil {
			return nil, info, fmt.Errorf("storage: the derivation's checkpoint: %w", err)
		}
		info.Bytes = fi.Size()
		if info.Cloned, err = cloneFile(from, filepath.Join(dir, name)); err != nil {
			return nil, info, err
		}
	}
	st, err := s.openBaseFile(ctx, dir, name)
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, info, err
	}
	st.stage = &stageState{account: accountID}
	info.Took = time.Since(started)
	return st, info, nil
}

// CloseStage closes a derivation's staging store and removes its folder.
func (s *Store) CloseStage(accountID string, st *Store) error {
	err := st.Close()
	if rerr := os.RemoveAll(s.RebuildStagingDir(accountID)); err == nil {
		err = rerr
	}
	return err
}

// stageState is a staging store's bookkeeping of its derivation.
type stageState struct {
	account string
}

// stagedTable is a table a staged derivation publishes.
type stagedTable struct {
	name   string
	cols   []string // every column, in order
	keys   []string // the columns that identify a row: its primary key (identity_occurrences: its unique key)
	parent bool     // a row the main file keeps is never moved: other tables reference it, or no reader depends on its order
}

// stagedTables are the tables a staged derivation publishes, children
// before parents (the order of deletion; insertion runs the other way).
var stagedTables = append(slices.Clone(rebuildCleared), "records")

// stageParents are the published tables other tables reference (their
// deletion cascades).
var stageParents = map[string]bool{"causal_nodes": true, "podcasts": true, "listening_sessions": true, "session_continuations": true}

// stageOrdered are the published tables whose rows' relative order a reader
// depends on (it orders by rowid): identity evidence and releases, causal
// dependents, a catalog item's insertion rank. Every other table's rows are
// read by key, so a row is never moved only to keep its place.
var stageOrdered = map[string]bool{"identity_occurrences": true, "identity_releases": true, "identity_release_additions": true,
	"causal_edges": true, "catalog_items": true}

// stageRewritten are the published tables with a unique index besides their
// key (a node's rank, a listening fact's restored fact): a row that changes
// is deleted and inserted again, after every deletion, so rows that trade
// values never meet one another's.
var stageRewritten = map[string]bool{"node_order": true, "listening_facts": true}

var (
	stagedSchemaOnce sync.Once
	stagedSchema     []stagedTable
	stagedSchemaErr  error
)

// stagedTableSchema reads the published tables' columns and keys (once:
// every store has the same schema).
func (w *WriteTx) stagedTableSchema() ([]stagedTable, error) {
	stagedSchemaOnce.Do(func() {
		for _, name := range stagedTables {
			t := stagedTable{name: name, parent: stageParents[name] || !stageOrdered[name]}
			rows, err := w.tx.QueryContext(w.ctx, `SELECT name, pk FROM pragma_table_info(?) ORDER BY cid`, name)
			if err != nil {
				stagedSchemaErr = err
				return
			}
			type col struct {
				name string
				pk   int
			}
			var cols []col
			for rows.Next() {
				var c col
				if err := rows.Scan(&c.name, &c.pk); err != nil {
					rows.Close()
					stagedSchemaErr = err
					return
				}
				cols = append(cols, c)
				t.cols = append(t.cols, c.name)
			}
			rows.Close()
			pk := slices.Clone(cols)
			pk = slices.DeleteFunc(pk, func(c col) bool { return c.pk == 0 })
			slices.SortFunc(pk, func(a, b col) int { return a.pk - b.pk })
			for _, c := range pk {
				t.keys = append(t.keys, c.name)
			}
			if name == "identity_occurrences" {
				t.keys = []string{"account_id", "podcast_id", "guid", "enclosure", "pub_date"} // identity_occurrences_key
			}
			if len(t.keys) == 0 || t.keys[0] != "account_id" {
				stagedSchemaErr = fmt.Errorf("storage: %s has no key a staged derivation can publish by", name)
				return
			}
			stagedSchema = append(stagedSchema, t)
		}
	})
	return stagedSchema, stagedSchemaErr
}

// TrackStage notes, for the rest of the staging store's connection's life,
// every row its derived tables gain, lose or change (in this transaction
// and every later one). Only a staging store tracks.
func (a *AccountTx) TrackStage() error {
	st := a.w.store.stage
	if st == nil {
		return errors.New("storage: not a derivation's staging store")
	}
	tables, err := a.w.stagedTableSchema()
	if err != nil {
		return err
	}
	ctx, tx := a.w.ctx, a.w.tx
	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS main.stage_dirty (scope TEXT PRIMARY KEY) WITHOUT ROWID`); err != nil {
		return err
	}
	for _, t := range tables {
		if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS main.stage_touched_`+t.name+` (`+strings.Join(t.keys, ", ")+`)`); err != nil {
			return err
		}
		vals := func(row string) string {
			out := make([]string, len(t.keys))
			for i, k := range t.keys {
				out[i] = row + "." + k
			}
			return strings.Join(out, ", ")
		}
		into := `INSERT INTO main.stage_touched_` + t.name + ` VALUES `
		for _, q := range []string{
			`CREATE TEMP TRIGGER IF NOT EXISTS stage_` + t.name + `_insert AFTER INSERT ON main.` + t.name + ` BEGIN ` + into + `(` + vals("NEW") + `); END`,
			`CREATE TEMP TRIGGER IF NOT EXISTS stage_` + t.name + `_update AFTER UPDATE ON main.` + t.name + ` BEGIN ` + into + `(` + vals("OLD") + `); ` +
				into + `(` + vals("NEW") + `); END`,
			`CREATE TEMP TRIGGER IF NOT EXISTS stage_` + t.name + `_delete AFTER DELETE ON main.` + t.name + ` BEGIN ` + into + `(` + vals("OLD") + `); END`,
		} {
			if _, err := tx.ExecContext(ctx, q); err != nil {
				return fmt.Errorf("storage: tracking %s: %w", t.name, err)
			}
		}
	}
	return nil
}

// NoteStageDirty adds scopes to the staging file's dirty set (the scopes
// the derivation's replay wrote).
func (a *AccountTx) NoteStageDirty(scopes []string) error {
	for _, s := range scopes {
		if _, err := a.w.tx.ExecContext(a.w.ctx, `INSERT OR IGNORE INTO main.stage_dirty (scope) VALUES (?)`, s); err != nil {
			return err
		}
	}
	return nil
}

// StageDirty is the staging file's dirty set, sorted.
func (a *AccountTx) StageDirty() ([]string, error) {
	return queryStrings(a.w.ctx, a.w.tx, `SELECT scope FROM main.stage_dirty ORDER BY scope`)
}

// StagedRow is one row of a published table, its columns in the table's
// order.
type StagedRow []any

// StagedTablePlan is what the publication writes to one table of the main
// file: rows deleted (by key), updated in place, and inserted in order.
type StagedTablePlan struct {
	Table   string
	Deletes []StagedRow // the key columns' values
	Updates []StagedRow // whole rows
	Inserts []StagedRow // whole rows, in the staging file's order
}

// StagePlan is a staged derivation's publication: the main file's rows it
// changes, table by table, and how many rows it read to find them.
type StagePlan struct {
	Tables  []StagedTablePlan
	Touched int // touched keys compared
	Moved   int // rows written again only to keep their order
}

// Rows counts the rows the plan writes.
func (p *StagePlan) Rows() int {
	n := 0
	for _, t := range p.Tables {
		n += len(t.Deletes) + len(t.Updates) + len(t.Inserts)
	}
	return n
}

// Records returns the records the plan writes (changed) and deletes
// (removed), as the commit publishing it carries them.
func (p *StagePlan) Records() (changed, removed []RecordRow) {
	for _, t := range p.Tables {
		if t.Table != "records" {
			continue
		}
		// records: account_id, entity, entity_id, field_group, value, provenance
		row := func(r StagedRow) RecordRow {
			return RecordRow{Entity: asString(r[1]), EntityID: asString(r[2]), FieldGroup: asString(r[3]), Value: asString(r[4]), Provenance: asString(r[5])}
		}
		inserted := map[[3]string]bool{}
		for _, r := range t.Inserts {
			rr := row(r)
			inserted[[3]string{rr.Entity, rr.EntityID, rr.FieldGroup}] = true
			changed = append(changed, rr)
		}
		for _, r := range t.Updates {
			changed = append(changed, row(r))
		}
		for _, r := range t.Deletes {
			k := [3]string{asString(r[1]), asString(r[2]), asString(r[3])}
			if !inserted[k] {
				removed = append(removed, RecordRow{Entity: k[0], EntityID: k[1], FieldGroup: k[2]})
			}
		}
	}
	return changed, removed
}

func asString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	case nil:
		return ""
	}
	return fmt.Sprint(v)
}

// StagePlan compares every row of the account in the staging file with the
// main file's (as this transaction's snapshot of it sees them) and returns
// what the publication writes. With only set, a table without order is
// compared over the keys only names for it (the rows that can differ:
// StageKeys).
func (a *AccountTx) StagePlan(only StageKeys) (*StagePlan, error) {
	tables, err := a.w.stagedTableSchema()
	if err != nil {
		return nil, err
	}
	plan := &StagePlan{}
	for _, t := range tables {
		if t.name == "node_order" {
			tp, compared, err := a.planNodeOrder(t)
			if err != nil {
				return nil, fmt.Errorf("storage: planning node_order: %w", err)
			}
			plan.Touched += compared
			plan.Tables = append(plan.Tables, tp)
			continue
		}
		if only != nil && t.parent {
			tp, err := a.planKeys(t, only[t.name])
			if err != nil {
				return nil, fmt.Errorf("storage: planning %s: %w", t.name, err)
			}
			plan.Touched += len(only[t.name])
			plan.Tables = append(plan.Tables, tp)
			continue
		}
		tp, compared, moved, err := a.planTable(t)
		if err != nil {
			return nil, fmt.Errorf("storage: planning %s: %w", t.name, err)
		}
		plan.Touched += compared
		plan.Moved += moved
		plan.Tables = append(plan.Tables, tp)
	}
	return plan, nil
}

// StageKeys are keys of published tables, by table.
type StageKeys map[string][]StagedRow

// Add adds o's keys.
func (k StageKeys) Add(o StageKeys) {
	for t, keys := range o {
		k[t] = append(k[t], keys...)
	}
}

// Keys returns the keys of the rows the plan writes, by table.
func (p *StagePlan) Keys() StageKeys {
	tables, _ := stagedSchema, stagedSchemaErr
	cols := map[string]stagedTable{}
	for _, t := range tables {
		cols[t.name] = t
	}
	out := StageKeys{}
	for _, tp := range p.Tables {
		t := cols[tp.Table]
		out[tp.Table] = append(out[tp.Table], tp.Deletes...)
		for _, r := range append(slices.Clone(tp.Updates), tp.Inserts...) {
			out[tp.Table] = append(out[tp.Table], r.key(t))
		}
	}
	return out
}

// planKeys compares a table without order over keys: the rows that differ
// are written in place, inserted or deleted.
func (a *AccountTx) planKeys(t stagedTable, keys []StagedRow) (StagedTablePlan, error) {
	tp := StagedTablePlan{Table: t.name}
	ctx, tx := a.w.ctx, a.w.tx
	seen := map[string]bool{}
	for _, k := range keys {
		if seen[k.String()] {
			continue
		}
		seen[k.String()] = true
		var s, m StagedRow
		for _, side := range []struct {
			schema string
			row    *StagedRow
		}{{"main", &s}, {"arch", &m}} {
			where := make([]string, len(t.keys))
			for i, c := range t.keys {
				where[i] = c + " IS ?"
			}
			vals := make([]any, len(t.cols))
			ptrs := make([]any, len(vals))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			err := tx.QueryRowContext(ctx, `SELECT `+strings.Join(t.cols, ", ")+` FROM `+side.schema+`.`+t.name+` WHERE `+strings.Join(where, " AND "),
				[]any(k)...).Scan(ptrs...)
			if errors.Is(err, sql.ErrNoRows) {
				continue
			} else if err != nil {
				return tp, err
			}
			*side.row = vals
		}
		pair := []stagedPair{{sRow: s, mRow: m, sID: int64(len(s)), mID: int64(len(m))}}
		switch t.name {
		case "queue_steps":
			keepForms(t, pair)
		case "contributions":
			if err := a.keepEncodings(t, pair); err != nil {
				return tp, err
			}
		}
		s = pair[0].sRow
		switch {
		case s == nil && m != nil:
			tp.Deletes = append(tp.Deletes, m.key(t))
		case s != nil && m == nil:
			tp.Inserts = append(tp.Inserts, s)
		case s != nil && !s.equal(m):
			tp.Updates = append(tp.Updates, s)
		}
	}
	if stageRewritten[t.name] {
		for _, r := range tp.Updates {
			tp.Deletes = append(tp.Deletes, r.key(t))
			tp.Inserts = append(tp.Inserts, r)
		}
		tp.Updates = nil
	}
	return tp, nil
}

// stagedPair is a key's row in the staging file (s) and in the main file
// (m), with their rowids (0: absent).
type stagedPair struct {
	sRow, mRow StagedRow
	sID, mID   int64
}

// planTable compares every row of the account in either file and loads
// only the rows that need a write: in a table without order, those that
// differ; in an ordered one, the staging file's rows from the first that
// differs or that the main file holds out of order (the rows before it
// stay, in order, and the main file's last of them is the last kept), and
// the rows the staging file lacks.
func (a *AccountTx) planTable(t stagedTable) (StagedTablePlan, int, int, error) {
	ctx, tx := a.w.ctx, a.w.tx
	match := func(x, y string) string {
		out := make([]string, len(t.keys))
		for i, k := range t.keys {
			out[i] = x + "." + k + " IS " + y + "." + k
		}
		return strings.Join(out, " AND ")
	}
	cols := func(x string) string {
		out := make([]string, len(t.cols))
		for i, c := range t.cols {
			out[i] = x + "." + c
		}
		return strings.Join(out, ", ")
	}
	// The staging file's rows, each with the main file's row of its key,
	// and the main file's rows the staging file lacks: each file read once,
	// the other by key.
	joined := ` FROM main.` + t.name + ` s LEFT JOIN arch.` + t.name + ` m ON ` + match("m", "s") + ` WHERE s.account_id = ?1`
	nulls := strings.TrimSuffix(strings.Repeat("NULL, ", len(t.cols)), ", ")
	lacking := ` UNION ALL SELECT 0, ` + nulls + `, m.rowid, ` + cols("m") + ` FROM arch.` + t.name + ` m WHERE m.account_id = ?1
		AND NOT EXISTS (SELECT 1 FROM main.` + t.name + ` s WHERE ` + match("s", "m") + `)`
	args := []any{a.id}
	same := make([]string, len(t.cols))
	for i, c := range t.cols {
		same[i] = "s." + c + " IS m." + c
	}
	differs := `(m.rowid IS NULL OR NOT (` + strings.Join(same, " AND ") + `))`
	var lastKept int64
	q := `SELECT s.rowid, ` + cols("s") + `, COALESCE(m.rowid, 0), ` + cols("m") + joined
	if t.parent {
		q += ` AND ` + differs + lacking
	} else {
		from := int64(math.MaxInt64)
		err := tx.QueryRowContext(ctx, `WITH p AS (SELECT s.rowid AS sid, m.rowid AS mid, `+differs+` AS d`+joined+`),
			w AS (SELECT sid, mid, d, MAX(mid) OVER (ORDER BY sid ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS pm FROM p)
			SELECT sid, COALESCE(pm, 0) FROM w WHERE d OR mid < pm ORDER BY sid LIMIT 1`, args...).Scan(&from, &lastKept)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return StagedTablePlan{}, 0, 0, err
		}
		q += ` AND s.rowid >= ?2` + lacking
		args = append(args, from)
	}
	rows, err := tx.QueryContext(ctx, q+` ORDER BY 1`, args...)
	if err != nil {
		return StagedTablePlan{}, 0, 0, err
	}
	var pairs []stagedPair
	n := len(t.cols)
	for rows.Next() {
		vals := make([]any, 2*n+2)
		ptrs := make([]any, len(vals))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			rows.Close()
			return StagedTablePlan{}, 0, 0, err
		}
		p := stagedPair{sID: vals[0].(int64), mID: vals[n+1].(int64)}
		if p.sID != 0 {
			p.sRow = StagedRow(vals[1 : n+1])
		}
		if p.mID != 0 {
			p.mRow = StagedRow(vals[n+2:])
		}
		pairs = append(pairs, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return StagedTablePlan{}, 0, 0, err
	}
	switch t.name {
	case "queue_steps":
		keepForms(t, pairs)
	case "contributions":
		if err := a.keepEncodings(t, pairs); err != nil {
			return StagedTablePlan{}, 0, 0, err
		}
	}
	// The rows loaded, in the staging file's order: a row at its place (a
	// parent row, which is never moved since its deletion would cascade, or
	// one after every row the main file keeps before it) is written in place
	// when it differs; from the first row out of place on, the rows are
	// deleted and inserted again in order.
	tp := StagedTablePlan{Table: t.name}
	moved := 0
	inTail := false
	for _, p := range pairs {
		switch {
		case p.sID == 0:
			if p.mID != 0 {
				tp.Deletes = append(tp.Deletes, p.mRow.key(t))
			}
		case p.mID == 0:
			if !t.parent {
				inTail = true
			}
			tp.Inserts = append(tp.Inserts, p.sRow)
		case t.parent || (!inTail && p.mID > lastKept):
			if !t.parent {
				lastKept = p.mID
			}
			if !p.sRow.equal(p.mRow) {
				tp.Updates = append(tp.Updates, p.sRow)
			}
		default:
			inTail = true
			tp.Deletes = append(tp.Deletes, p.mRow.key(t))
			if p.sRow.equal(p.mRow) {
				moved++
			}
			tp.Inserts = append(tp.Inserts, p.sRow)
		}
	}
	if stageRewritten[t.name] {
		for _, r := range tp.Updates {
			tp.Deletes = append(tp.Deletes, r.key(t))
			tp.Inserts = append(tp.Inserts, r)
		}
		tp.Updates = nil
	}
	return tp, len(pairs), moved, nil
}

// String is a row's (or key's) values, for comparing keys.
func (r StagedRow) String() string {
	var b strings.Builder
	for i, v := range r {
		if i > 0 {
			b.WriteByte(0)
		}
		switch x := v.(type) {
		case nil:
			b.WriteString("\x01null")
		case []byte:
			b.WriteString("\x02")
			b.Write(x)
		default:
			fmt.Fprintf(&b, "%T:%v", x, x)
		}
	}
	return b.String()
}

// keepForms gives a staging file's queue steps the self-contained forms the
// main file's steps hold (PROTOCOL §17.3: compaction writes them in the main
// file only), the resolver's only with the same resolving decision, so a
// publication never takes a form away.
func keepForms(t stagedTable, pairs []stagedPair) {
	idx := func(c string) int { return slices.Index(t.cols, c) }
	decision := idx("decision_id")
	for i, p := range pairs {
		if p.sRow == nil || p.mRow == nil {
			continue
		}
		row := slices.Clone(p.sRow)
		for _, c := range []string{"m_fact", "m_receipt", "m_decision", "m_import"} {
			if j := idx(c); row[j] == nil {
				row[j] = p.mRow[j]
			}
		}
		if j := idx("m_resolver"); row[j] == nil && sameValue(row[decision], p.mRow[decision]) {
			row[j] = p.mRow[j]
		}
		pairs[i].sRow = row
	}
}

// keepEncodings gives a staging file's contribution the main file's row
// where the main file holds the same effect in its compact encoding
// (PROTOCOL §17.3: compaction re-encodes the main file's rows only), so a
// publication keeps the encoding and writes only an effect that changed.
func (a *AccountTx) keepEncodings(t stagedTable, pairs []stagedPair) error {
	effect, encoding := slices.Index(t.cols, "effect"), slices.Index(t.cols, "encoding")
	var idx []int
	var enc []string
	for i, p := range pairs {
		if p.sRow == nil || p.mRow == nil {
			continue
		}
		if e, _ := p.mRow[encoding].(int64); e == 1 {
			if se, _ := p.sRow[encoding].(int64); se == 0 {
				idx = append(idx, i)
				enc = append(enc, asString(p.mRow[effect]))
			}
		}
	}
	if len(enc) == 0 {
		return nil
	}
	dec, err := decodeEffectsIn(a.w.ctx, a.w.tx, a.archive(""), a.id, enc)
	if err != nil {
		return err
	}
	for j, i := range idx {
		if dec[j] == asString(pairs[i].sRow[effect]) {
			row := slices.Clone(pairs[i].sRow)
			row[effect], row[encoding] = pairs[i].mRow[effect], pairs[i].mRow[encoding]
			pairs[i].sRow = row
		}
	}
	return nil
}

func (r StagedRow) key(t stagedTable) StagedRow {
	out := make(StagedRow, len(t.keys))
	for i, k := range t.keys {
		out[i] = r[slices.Index(t.cols, k)]
	}
	return out
}

func (r StagedRow) equal(o StagedRow) bool {
	if len(r) != len(o) {
		return false
	}
	for i := range r {
		if !sameValue(r[i], o[i]) {
			return false
		}
	}
	return true
}

func sameValue(x, y any) bool {
	switch a := x.(type) {
	case []byte:
		b, ok := y.([]byte)
		return ok && bytes.Equal(a, b)
	case nil:
		return y == nil
	}
	if _, ok := y.([]byte); ok {
		return false
	}
	return x == y
}

// ErrStagedArchive refuses a publication that would delete an archived
// decision's causal node from the main file (its row would go with it).
var ErrStagedArchive = errors.New("storage: a staged derivation would delete an archived decision")

// PublishStagePlan writes a staged derivation's plan into the main file, in
// the caller's transaction: deletions children first, then updates in place,
// then insertions parents first, each table's in order. It reports the
// stored feed responses and refresh schedules that went with a podcast the
// derivation no longer has.
func (a *AccountTx) PublishStagePlan(plan *StagePlan) (lost int, err error) {
	if a.IsBase() {
		return 0, errors.New("storage: a plan is published into a main file")
	}
	tables, err := a.w.stagedTableSchema()
	if err != nil {
		return 0, err
	}
	byName := map[string]stagedTable{}
	for _, t := range tables {
		byName[t.name] = t
	}
	if err := a.DeferForeignKeys(); err != nil {
		return 0, err
	}
	ctx, tx := a.w.ctx, a.w.tx
	where := func(t stagedTable) string {
		out := make([]string, len(t.keys))
		for i, k := range t.keys {
			out[i] = k + " IS ?"
		}
		return strings.Join(out, " AND ")
	}
	for _, tp := range plan.Tables {
		t := byName[tp.Table]
		if len(tp.Deletes) == 0 {
			continue
		}
		stmt, err := tx.PrepareContext(ctx, `DELETE FROM main.`+t.name+` WHERE `+where(t))
		if err != nil {
			return 0, err
		}
		for _, k := range tp.Deletes {
			if t.name == "causal_nodes" {
				var archived int
				if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM main.decisions WHERE account_id = ? AND decision_id = ?)`, k[0], k[1]).
					Scan(&archived); err != nil {
					stmt.Close()
					return 0, err
				}
				if archived == 1 {
					stmt.Close()
					return 0, fmt.Errorf("%w: %v", ErrStagedArchive, k[1])
				}
			}
			if t.name == "podcasts" {
				var n int
				if err := tx.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM main.feed_responses WHERE account_id = ?1 AND podcast_id = ?2) +
					(SELECT COUNT(*) FROM main.refresh_schedule WHERE account_id = ?1 AND podcast_id = ?2)`, k[0], k[1]).Scan(&n); err != nil {
					stmt.Close()
					return 0, err
				}
				lost += n
			}
			if _, err := stmt.ExecContext(ctx, []any(k)...); err != nil {
				stmt.Close()
				return 0, fmt.Errorf("storage: publishing %s: %w", t.name, err)
			}
		}
		stmt.Close()
	}
	for _, tp := range plan.Tables {
		t := byName[tp.Table]
		if len(tp.Updates) == 0 {
			continue
		}
		set := make([]string, len(t.cols))
		for i, c := range t.cols {
			set[i] = c + " = ?"
		}
		stmt, err := tx.PrepareContext(ctx, `UPDATE main.`+t.name+` SET `+strings.Join(set, ", ")+` WHERE `+where(t))
		if err != nil {
			return 0, err
		}
		for _, r := range tp.Updates {
			args := append(slices.Clone([]any(r)), []any(r.key(t))...)
			if _, err := stmt.ExecContext(ctx, args...); err != nil {
				stmt.Close()
				return 0, fmt.Errorf("storage: publishing %s: %w", t.name, err)
			}
		}
		stmt.Close()
	}
	for i := len(plan.Tables) - 1; i >= 0; i-- {
		tp := plan.Tables[i]
		t := byName[tp.Table]
		if len(tp.Inserts) == 0 {
			continue
		}
		marks := strings.TrimSuffix(strings.Repeat("?, ", len(t.cols)), ", ")
		stmt, err := tx.PrepareContext(ctx, `INSERT INTO main.`+t.name+` (`+strings.Join(t.cols, ", ")+`) VALUES (`+marks+`)`)
		if err != nil {
			return 0, err
		}
		for _, r := range tp.Inserts {
			if _, err := stmt.ExecContext(ctx, []any(r)...); err != nil {
				stmt.Close()
				return 0, fmt.Errorf("storage: publishing %s: %w", t.name, err)
			}
		}
		stmt.Close()
	}
	// A podcast published again keeps its stored responses: deleted with
	// it above only when the derivation no longer has it.
	return lost, nil
}

// StagedChange is one row a step of a derivation left changed in the
// staging file: the row as it stands (nil: absent) under its key.
type StagedChange struct {
	Table string
	Key   StagedRow
	Row   StagedRow
}

// StageMark is where each table's touched keys stood (StageChangesSince).
type StageMark map[string]int64

// StageMark returns where the staging file's touched keys stand now, for
// the tables named (nil: every published table).
func (a *AccountTx) StageMark(only []string) (StageMark, error) {
	tables, err := a.w.stagedTableSchema()
	if err != nil {
		return nil, err
	}
	m := StageMark{}
	for _, t := range tables {
		if only != nil && !slices.Contains(only, t.name) {
			continue
		}
		var n int64
		if err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT COALESCE(MAX(rowid), 0) FROM main.stage_touched_`+t.name).Scan(&n); err != nil {
			return nil, err
		}
		m[t.name] = n
	}
	return m, nil
}

// StageTouchedSince returns, by table, the keys the staging file noted
// since mark, except those noted in the ranges skip names (after a mark,
// up to another).
func (a *AccountTx) StageTouchedSince(mark StageMark, skip [][2]StageMark) (StageKeys, error) {
	tables, err := a.w.stagedTableSchema()
	if err != nil {
		return nil, err
	}
	out := StageKeys{}
	for _, t := range tables {
		rows, err := a.w.tx.QueryContext(a.w.ctx, `SELECT rowid, `+strings.Join(t.keys, ", ")+` FROM main.stage_touched_`+t.name+` WHERE rowid > ?`,
			mark[t.name])
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id int64
			k := make(StagedRow, len(t.keys))
			ptrs := []any{&id}
			for i := range k {
				ptrs = append(ptrs, &k[i])
			}
			if err := rows.Scan(ptrs...); err != nil {
				rows.Close()
				return nil, err
			}
			skipped := false
			for _, r := range skip {
				if id > r[0][t.name] && id <= r[1][t.name] {
					skipped = true
				}
			}
			if !skipped {
				out[t.name] = append(out[t.name], k)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// StageChangesSince returns the rows of the tables named (nil: every
// published table) touched since mark, as the staging file holds them now,
// table by table in publication order.
func (a *AccountTx) StageChangesSince(mark StageMark, only []string) ([]StagedChange, error) {
	tables, err := a.w.stagedTableSchema()
	if err != nil {
		return nil, err
	}
	var out []StagedChange
	for _, t := range tables {
		if only != nil && !slices.Contains(only, t.name) {
			continue
		}
		keys := strings.Join(t.keys, ", ")
		match := make([]string, len(t.keys))
		for i, k := range t.keys {
			match[i] = "s." + k + " IS k." + k
		}
		cols := make([]string, len(t.cols))
		for i, c := range t.cols {
			cols[i] = "s." + c
		}
		rows, err := a.w.tx.QueryContext(a.w.ctx, `WITH k AS (SELECT DISTINCT `+keys+` FROM main.stage_touched_`+t.name+` WHERE rowid > ?)
			SELECT `+stagePrefixed("k", t.keys)+`, s.rowid IS NOT NULL, `+strings.Join(cols, ", ")+` FROM k LEFT JOIN main.`+t.name+` s ON `+
			strings.Join(match, " AND ")+` ORDER BY COALESCE(s.rowid, 0)`, mark[t.name])
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			vals := make([]any, len(t.keys)+1+len(t.cols))
			ptrs := make([]any, len(vals))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				rows.Close()
				return nil, err
			}
			c := StagedChange{Table: t.name, Key: StagedRow(vals[:len(t.keys)])}
			if present, _ := vals[len(t.keys)].(int64); present == 1 {
				c.Row = StagedRow(vals[len(t.keys)+1:])
			}
			out = append(out, c)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func stagePrefixed(p string, cols []string) string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = p + "." + c
	}
	return strings.Join(out, ", ")
}

// ApplyStagedChanges sets the staging file's rows to changes (a result an
// earlier attempt computed): each row updated in place, inserted, or
// deleted.
func (a *AccountTx) ApplyStagedChanges(changes []StagedChange) error {
	tables, err := a.w.stagedTableSchema()
	if err != nil {
		return err
	}
	byName := map[string]stagedTable{}
	for _, t := range tables {
		byName[t.name] = t
	}
	for _, c := range changes {
		t, ok := byName[c.Table]
		if !ok {
			return fmt.Errorf("storage: no published table %s", c.Table)
		}
		where := make([]string, len(t.keys))
		for i, k := range t.keys {
			where[i] = k + " IS ?"
		}
		if c.Row == nil {
			if _, err := a.w.tx.ExecContext(a.w.ctx, `DELETE FROM main.`+t.name+` WHERE `+strings.Join(where, " AND "), []any(c.Key)...); err != nil {
				return err
			}
			continue
		}
		set := make([]string, len(t.cols))
		for i, col := range t.cols {
			set[i] = col + " = ?"
		}
		res, err := a.w.tx.ExecContext(a.w.ctx, `UPDATE main.`+t.name+` SET `+strings.Join(set, ", ")+` WHERE `+strings.Join(where, " AND "),
			append(slices.Clone([]any(c.Row)), []any(c.Key)...)...)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 1 {
			continue
		}
		marks := strings.TrimSuffix(strings.Repeat("?, ", len(t.cols)), ", ")
		if _, err := a.w.tx.ExecContext(a.w.ctx, `INSERT INTO main.`+t.name+` (`+strings.Join(t.cols, ", ")+`) VALUES (`+marks+`)`,
			[]any(c.Row)...); err != nil {
			return err
		}
	}
	return nil
}

// PublishedRowsForTest returns the account's rows of every table a staged
// derivation publishes, by table and key, each row's values with its rowid
// (tests: which rows a publication changed, and their order).
func (s *Store) PublishedRowsForTest(ctx context.Context, accountID string) (map[string]map[string]string, error) {
	out := map[string]map[string]string{}
	err := s.Write(ctx, func(tx *WriteTx) error {
		tables, err := tx.stagedTableSchema()
		if err != nil {
			return err
		}
		for _, t := range tables {
			rows, err := tx.tx.QueryContext(ctx, `SELECT rowid, `+strings.Join(t.cols, ", ")+` FROM main.`+t.name+` WHERE account_id = ? ORDER BY rowid`, accountID)
			if err != nil {
				return err
			}
			m := map[string]string{}
			for rows.Next() {
				vals := make([]any, len(t.cols)+1)
				ptrs := make([]any, len(vals))
				for i := range vals {
					ptrs[i] = &vals[i]
				}
				if err := rows.Scan(ptrs...); err != nil {
					rows.Close()
					return err
				}
				row := StagedRow(vals[1:])
				m[row.key(t).String()] = row.String()
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return err
			}
			out[t.name] = m
		}
		return nil
	})
	return out, err
}

// planNodeOrder plans node_order by order, not by rank: a rank is only ever
// compared with other ranks (PROTOCOL §6.9), and the main file may space
// the same order differently from the staging file (a full rebuild numbers
// afresh). In the staging file's order, the main file keeps the ranks of
// the longest sequence of its nodes already in that order, and every other
// node takes a rank between its neighbours there; a node the staging file
// lacks goes. When no rank is free between them, the account's whole order
// is written with the staging file's ranks.
func (a *AccountTx) planNodeOrder(t stagedTable) (StagedTablePlan, int, error) {
	tp := StagedTablePlan{Table: t.name}
	ctx, tx := a.w.ctx, a.w.tx
	gone, err := queryStrings(ctx, tx, `SELECT m.node_id FROM arch.node_order m WHERE m.account_id = ?1
		AND NOT EXISTS (SELECT 1 FROM main.node_order s WHERE s.account_id = ?1 AND s.node_id = m.node_id)`, a.id)
	if err != nil {
		return tp, 0, err
	}
	for _, id := range gone {
		tp.Deletes = append(tp.Deletes, StagedRow{a.id, id})
	}
	rows, err := tx.QueryContext(ctx, `SELECT s.node_id, m.rank FROM main.node_order s
		LEFT JOIN arch.node_order m ON m.account_id = ?1 AND m.node_id = s.node_id WHERE s.account_id = ?1 ORDER BY s.rank`, a.id)
	if err != nil {
		return tp, 0, err
	}
	type node struct {
		id     string
		main   int64
		inMain bool
	}
	var staged []node
	for rows.Next() {
		var n node
		var mr sql.NullInt64
		if err := rows.Scan(&n.id, &mr); err != nil {
			rows.Close()
			return tp, 0, err
		}
		n.main, n.inMain = mr.Int64, mr.Valid
		staged = append(staged, n)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return tp, 0, err
	}
	// The longest sequence of main ranks that increases (patience sorting).
	var tails []int
	prev := make([]int, len(staged))
	for k, n := range staged {
		prev[k] = -1
		if !n.inMain {
			continue
		}
		p, _ := slices.BinarySearchFunc(tails, n.main, func(x int, r int64) int { return cmp.Compare(staged[x].main, r) })
		if p > 0 {
			prev[k] = tails[p-1]
		}
		if p == len(tails) {
			tails = append(tails, k)
		} else {
			tails[p] = k
		}
	}
	keep := make([]bool, len(staged))
	if len(tails) > 0 {
		for k := tails[len(tails)-1]; k >= 0; k = prev[k] {
			keep[k] = true
		}
	}
	for k := 0; k < len(staged); {
		if keep[k] {
			k++
			continue
		}
		m := k
		for m < len(staged) && !keep[m] {
			m++
		}
		low := int64(0)
		if k > 0 {
			low = staged[k-1].main
		}
		step := int64(rankGap)
		if m < len(staged) {
			step = (staged[m].main - low) / int64(m-k+1)
		}
		if step < 1 {
			return a.planWholeNodeOrder(t)
		}
		for x := k; x < m; x++ {
			r := low + int64(x-k+1)*step
			if staged[x].inMain && staged[x].main == r {
				continue
			}
			if staged[x].inMain {
				// Out of place: deleted, and inserted again after every
				// deletion (ranks are unique).
				tp.Deletes = append(tp.Deletes, StagedRow{a.id, staged[x].id})
			}
			tp.Inserts = append(tp.Inserts, StagedRow{a.id, staged[x].id, r})
			staged[x].main = r
		}
		k = m
	}
	return tp, len(staged) + len(gone), nil
}

// planWholeNodeOrder writes the account's whole node_order with the staging
// file's ranks.
func (a *AccountTx) planWholeNodeOrder(t stagedTable) (StagedTablePlan, int, error) {
	tp := StagedTablePlan{Table: t.name}
	read := func(schema string) ([]StagedRow, error) {
		rows, err := a.w.tx.QueryContext(a.w.ctx, `SELECT account_id, node_id, rank FROM `+schema+`.node_order WHERE account_id = ? ORDER BY rank`, a.id)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []StagedRow
		for rows.Next() {
			r := make(StagedRow, 3)
			if err := rows.Scan(&r[0], &r[1], &r[2]); err != nil {
				return nil, err
			}
			out = append(out, r)
		}
		return out, rows.Err()
	}
	live, err := read("arch")
	if err != nil {
		return tp, 0, err
	}
	for _, r := range live {
		tp.Deletes = append(tp.Deletes, r[:2])
	}
	if tp.Inserts, err = read("main"); err != nil {
		return tp, 0, err
	}
	return tp, len(tp.Inserts), nil
}

// StagedRecords returns the staging file's records under keys (entity, ID,
// field group), each as it stands (nil: absent).
func (a *AccountTx) StagedRecords(keys [][3]string) ([]StagedChange, error) {
	var out []StagedChange
	seen := map[[3]string]bool{}
	for _, k := range keys {
		if seen[k] {
			continue
		}
		seen[k] = true
		c := StagedChange{Table: "records", Key: StagedRow{a.id, k[0], k[1], k[2]}}
		r, err := a.Record(k[0], k[1], k[2])
		switch {
		case err == nil:
			c.Row = StagedRow{a.id, r.Entity, r.EntityID, r.FieldGroup, r.Value, r.Provenance}
		case !errors.Is(err, ErrNotFound):
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

// RecordDerivedWrites notes, until StopRecordingDerivedWrites (or the end of
// the writer connection), the keys of the rows of the account's tables
// without order that the main file writes: temporary triggers on the writer
// connection, present only between a derivation's last attempt and its final
// one, which compares only what changed since (PROTOCOL §17.14 step 4).
func (w *WriteTx) RecordDerivedWrites(accountID string) error {
	tables, err := w.stagedTableSchema()
	if err != nil {
		return err
	}
	if _, err := w.tx.ExecContext(w.ctx, `CREATE TEMP TABLE IF NOT EXISTS derived_recording (account_id TEXT PRIMARY KEY) WITHOUT ROWID`); err != nil {
		return err
	}
	for _, t := range tables {
		if !recorded(t) {
			continue
		}
		vals := func(row string) string {
			out := make([]string, len(t.keys))
			for i, k := range t.keys {
				out[i] = row + "." + k
			}
			return strings.Join(out, ", ")
		}
		into := `INSERT INTO temp.derived_written_` + t.name + ` VALUES `
		when := func(row string) string {
			return ` WHEN EXISTS (SELECT 1 FROM temp.derived_recording r WHERE r.account_id = ` + row + `.account_id)`
		}
		for _, q := range []string{
			`CREATE TEMP TABLE IF NOT EXISTS derived_written_` + t.name + ` (` + strings.Join(t.keys, ", ") + `)`,
			`CREATE TEMP TRIGGER IF NOT EXISTS derived_written_` + t.name + `_insert AFTER INSERT ON main.` + t.name + when("NEW") + ` BEGIN ` + into +
				`(` + vals("NEW") + `); END`,
			`CREATE TEMP TRIGGER IF NOT EXISTS derived_written_` + t.name + `_update AFTER UPDATE ON main.` + t.name + when("NEW") + ` BEGIN ` + into +
				`(` + vals("OLD") + `); ` + into + `(` + vals("NEW") + `); END`,
			`CREATE TEMP TRIGGER IF NOT EXISTS derived_written_` + t.name + `_delete AFTER DELETE ON main.` + t.name + when("OLD") + ` BEGIN ` + into +
				`(` + vals("OLD") + `); END`,
		} {
			if _, err := w.tx.ExecContext(w.ctx, q); err != nil {
				return err
			}
		}
	}
	// A window opened afresh starts with nothing noted.
	for _, t := range tables {
		if recorded(t) {
			if _, err := w.tx.ExecContext(w.ctx, `DELETE FROM temp.derived_written_`+t.name+` WHERE account_id = ?`, accountID); err != nil {
				return err
			}
		}
	}
	_, err = w.tx.ExecContext(w.ctx, `INSERT OR IGNORE INTO temp.derived_recording (account_id) VALUES (?)`, accountID)
	return err
}

// recorded reports whether RecordDerivedWrites notes a table's writes: a
// table without order other than node_order (which a final attempt compares
// whole, as the ordered tables).
func recorded(t stagedTable) bool { return t.parent && t.name != "node_order" }

// DerivedWrites returns the keys RecordDerivedWrites noted for the account
// (false: none are being recorded, as on a connection that replaced the one
// that recorded them).
func (w *WriteTx) DerivedWrites(accountID string) (StageKeys, bool, error) {
	var n int
	if err := w.tx.QueryRowContext(w.ctx, `SELECT COUNT(*) FROM sqlite_temp_master WHERE type = 'table' AND name = 'derived_recording'`).Scan(&n); err != nil {
		return nil, false, err
	}
	if n == 0 {
		return nil, false, nil
	}
	if err := w.tx.QueryRowContext(w.ctx, `SELECT COUNT(*) FROM temp.derived_recording WHERE account_id = ?`, accountID).Scan(&n); err != nil || n == 0 {
		return nil, false, err
	}
	tables, err := w.stagedTableSchema()
	if err != nil {
		return nil, false, err
	}
	out := StageKeys{}
	for _, t := range tables {
		if !recorded(t) {
			continue
		}
		keys, err := queryKeys(w, `SELECT `+strings.Join(t.keys, ", ")+` FROM temp.derived_written_`+t.name+` WHERE account_id = ?`, len(t.keys), accountID)
		if err != nil {
			return nil, false, err
		}
		out[t.name] = keys
	}
	return out, true, nil
}

func queryKeys(w *WriteTx, q string, n int, args ...any) ([]StagedRow, error) {
	rows, err := w.tx.QueryContext(w.ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []StagedRow
	for rows.Next() {
		k := make(StagedRow, n)
		ptrs := make([]any, n)
		for i := range k {
			ptrs[i] = &k[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

// StopRecordingDerivedWrites ends RecordDerivedWrites for the account, and
// removes its triggers when no account is recorded.
func (w *WriteTx) StopRecordingDerivedWrites(accountID string) error {
	var n int
	if err := w.tx.QueryRowContext(w.ctx, `SELECT COUNT(*) FROM sqlite_temp_master WHERE type = 'table' AND name = 'derived_recording'`).Scan(&n); err != nil || n == 0 {
		return err
	}
	if _, err := w.tx.ExecContext(w.ctx, `DELETE FROM temp.derived_recording WHERE account_id = ?`, accountID); err != nil {
		return err
	}
	tables, err := w.stagedTableSchema()
	if err != nil {
		return err
	}
	for _, t := range tables {
		if recorded(t) {
			if _, err := w.tx.ExecContext(w.ctx, `DELETE FROM temp.derived_written_`+t.name+` WHERE account_id = ?`, accountID); err != nil {
				return err
			}
		}
	}
	if err := w.tx.QueryRowContext(w.ctx, `SELECT COUNT(*) FROM temp.derived_recording`).Scan(&n); err != nil || n > 0 {
		return err
	}
	for _, t := range tables {
		if !recorded(t) {
			continue
		}
		for _, q := range []string{`DROP TRIGGER IF EXISTS temp.derived_written_` + t.name + `_insert`, `DROP TRIGGER IF EXISTS temp.derived_written_` + t.name +
			`_update`, `DROP TRIGGER IF EXISTS temp.derived_written_` + t.name + `_delete`, `DROP TABLE IF EXISTS temp.derived_written_` + t.name} {
			if _, err := w.tx.ExecContext(w.ctx, q); err != nil {
				return err
			}
		}
	}
	_, err = w.tx.ExecContext(w.ctx, `DROP TABLE temp.derived_recording`)
	return err
}
