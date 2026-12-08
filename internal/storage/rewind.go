package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Rewind windows (PROTOCOL §6.11): a recovery derivation that starts from the
// restored database instead of an empty one.
//
// An account's derived state is a function of its archive in receipt order,
// and the state a restored database holds is that function of its archive.
// Everything a restore loses, and everything the account gains after it,
// sorts after the restored archive's last entry: lost entries keep their
// receipts' positions on the old timeline, and the account's next commit
// is at a new epoch. So the replay of the whole archive passes through the
// restored state, and from there replays only what came after it.
//
// A window keeps that state reachable. It opens when the server starts on an
// account whose log has no commit at its current epoch (a restore
// transition since its last commit, PROTOCOL §11.3); its base is the
// position of the archive's last entry then. While it is open, TEMP triggers
// on the writer connection copy each derived row of the account the first
// time a write changes it since (or note that it did not exist), so a
// derivation rewinds the account to the base by restoring those rows alone
// (RewindToBase) and replays only the archive's entries after the base:
// what a derivation costs follows what changed since the restore, never the
// library's size. A row is known by its table's key, which starts with its
// account, never by its rowid alone: SQLite gives a deleted row's rowid to
// the next row inserted, whatever its account. The rowid a row had is kept
// beside it and given back (insertion order is meaningful in some tables);
// when another row holds it now, the rewind refuses and the account is
// derived from its whole archive instead.
//
// A window closes when a write rewrites the account in bulk (a full
// rebuild's clearing, a staged or imported publication, the account's
// deletion: SuspendViewCapture), after RewindLifetime, and with the
// connection: the copies live in the writer connection's TEMP schema
// (outside the schema check), so a restart, or a connection the pool
// replaced, has none: the next start opens one again only for an account
// not written since the restore, and the others' later derivations rebuild
// them from their archives, as without a window.

// RewindLifetime is how long a rewind window stays open: recoveries after it
// rebuild the account from its archive.
const RewindLifetime = 30 * 24 * time.Hour

// rewindTables are the account tables a rewind restores: every table a
// rebuild clears, and the records it saves aside. Decisions are the archive:
// those up to the base stay as they are, those after it are copied aside and
// made again by the replay, as a rebuild does with all of them. Stored feed
// responses and refresh schedules are not derived from the archive: a rewind
// keeps them, as a rebuild does (RewindRestoreSaved).
var rewindTables = append(slices.Clone(rebuildCleared), "records")

// rewindColumns are a table's columns, as PRAGMA table_info names them.
func rewindColumns(ctx context.Context, tx *sql.Tx, table string) ([]string, error) {
	spec, err := rewindSpecOf(ctx, tx, table)
	return spec.cols, err
}

// rewindKeyExpressions are the keys of the rewound tables without a primary
// key: their unique index's expressions ($ is the row).
var rewindKeyExpressions = map[string][]string{
	"identity_occurrences": {`$."account_id"`, `$."podcast_id"`, `$."guid"`, `$."enclosure"`, `coalesce($."pub_date", -1)`},
}

// rewindSpec is a rewound table's columns and key: its primary key's columns
// (account_id first), or the expressions of its unique index.
type rewindSpec struct {
	table   string
	cols    []string // quoted
	keyCols []string // the quoted columns the key reads
	keyExpr []string // with $ for the row
}

// key returns the key's expressions for the row alias ("" for bare columns).
func (r rewindSpec) key(alias string) []string {
	out := make([]string, len(r.keyExpr))
	for i, e := range r.keyExpr {
		if alias == "" {
			out[i] = strings.ReplaceAll(e, "$.", "")
		} else {
			out[i] = strings.ReplaceAll(e, "$.", alias+".")
		}
	}
	return out
}

// same is the condition that rows a and b have the same key.
func (r rewindSpec) same(a, b string) string {
	ka, kb := r.key(a), r.key(b)
	out := make([]string, len(ka))
	for i := range ka {
		out[i] = ka[i] + " IS " + kb[i]
	}
	return "(" + strings.Join(out, " AND ") + ")"
}

func rewindSpecOf(ctx context.Context, tx *sql.Tx, table string) (rewindSpec, error) {
	spec := rewindSpec{table: table}
	rows, err := tx.QueryContext(ctx, `SELECT name, pk FROM pragma_table_info(?) ORDER BY cid`, table)
	if err != nil {
		return spec, err
	}
	defer rows.Close()
	pk := map[int]string{}
	for rows.Next() {
		var c string
		var n int
		if err := rows.Scan(&c, &n); err != nil {
			return spec, err
		}
		spec.cols = append(spec.cols, `"`+c+`"`)
		if n > 0 {
			pk[n] = `"` + c + `"`
		}
	}
	if err := rows.Err(); err != nil {
		return spec, err
	}
	if !slices.Contains(spec.cols, `"account_id"`) {
		return spec, fmt.Errorf("storage: rewind: table %s has no account_id", table)
	}
	if exprs, ok := rewindKeyExpressions[table]; ok {
		spec.keyExpr = exprs
		for _, c := range spec.cols {
			for _, e := range exprs {
				if strings.Contains(e, "$."+c) {
					spec.keyCols = append(spec.keyCols, c)
					break
				}
			}
		}
	} else {
		for i := 1; i <= len(pk); i++ {
			spec.keyCols = append(spec.keyCols, pk[i])
			spec.keyExpr = append(spec.keyExpr, "$."+pk[i])
		}
	}
	if len(spec.keyCols) == 0 || spec.keyCols[0] != `"account_id"` {
		return spec, fmt.Errorf("storage: rewind: table %s has no key starting with account_id", table)
	}
	return spec, nil
}

// rewindActive reports whether this connection holds the rewind triggers.
func (w *WriteTx) rewindActive() (bool, error) {
	var n int
	err := w.tx.QueryRowContext(w.ctx, `SELECT COUNT(*) FROM sqlite_temp_master WHERE type = 'table' AND name = 'rewind_window'`).Scan(&n)
	return n > 0, err
}

// installRewind creates the window table, one journal per rewound table and
// its triggers, in this connection's TEMP schema.
func (w *WriteTx) installRewind() error {
	if ok, err := w.rewindActive(); err != nil || ok {
		return err
	}
	ctx, tx := w.ctx, w.tx
	if _, err := tx.ExecContext(ctx, `CREATE TEMP TABLE rewind_window (account_id TEXT PRIMARY KEY, base_epoch INTEGER NOT NULL,
		base_seq INTEGER NOT NULL, opened_at INTEGER NOT NULL)`); err != nil {
		return err
	}
	for _, t := range rewindTables {
		spec, err := rewindSpecOf(ctx, tx, t)
		if err != nil {
			return err
		}
		cols, keyCols := spec.cols, spec.keyCols
		journal := `temp.rewind_` + t
		// rid is the rowid the row had; present 0 notes a row that did not
		// exist (only its key is kept).
		if _, err := tx.ExecContext(ctx, `CREATE TEMP TABLE rewind_`+t+` (rid INTEGER, present INTEGER NOT NULL, `+strings.Join(cols, ", ")+`)`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `CREATE UNIQUE INDEX temp.rewind_`+t+`_key ON rewind_`+t+` (`+strings.Join(spec.key(""), ", ")+`)`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `CREATE INDEX temp.rewind_`+t+`_account ON rewind_`+t+` (account_id, present)`); err != nil {
			return err
		}
		inWindow := func(row string) string {
			return row + `.account_id IN (SELECT account_id FROM temp.rewind_window)`
		}
		// The first change of a row since the window opened is kept (a
		// statement's own conflict clause would override OR IGNORE here, so
		// the journal is never asked to conflict).
		first := func(row string) string {
			return ` AND NOT EXISTS (SELECT 1 FROM ` + journal + ` j WHERE ` + spec.same("j", row) + `)`
		}
		keep := func(row string) string { // the row as it was
			return `INSERT INTO ` + journal + ` (rid, present, ` + strings.Join(cols, ", ") + `) VALUES (` + row + `.rowid, 1, ` +
				prefixed(row+".", cols) + `);`
		}
		absent := func(row string) string { // a key that had no row
			return `INSERT INTO ` + journal + ` (rid, present, ` + strings.Join(keyCols, ", ") + `) VALUES (` + row + `.rowid, 0, ` +
				prefixed(row+".", keyCols) + `);`
		}
		for _, q := range []string{
			`CREATE TEMP TRIGGER rewind_` + t + `_insert AFTER INSERT ON main.` + t + ` WHEN ` + inWindow("NEW") + first("NEW") + ` BEGIN
				` + absent("NEW") + ` END`,
			`CREATE TEMP TRIGGER rewind_` + t + `_update AFTER UPDATE ON main.` + t + ` WHEN ` + inWindow("OLD") + first("OLD") + ` BEGIN
				` + keep("OLD") + ` END`,
			// An update that changes a row's key also makes a key that had
			// no row.
			`CREATE TEMP TRIGGER rewind_` + t + `_rekey AFTER UPDATE ON main.` + t + ` WHEN ` + inWindow("NEW") + ` AND NOT ` + spec.same("NEW", "OLD") +
				first("NEW") + ` BEGIN
				` + absent("NEW") + ` END`,
			`CREATE TEMP TRIGGER rewind_` + t + `_delete AFTER DELETE ON main.` + t + ` WHEN ` + inWindow("OLD") + first("OLD") + ` BEGIN
				` + keep("OLD") + ` END`,
		} {
			if _, err := tx.ExecContext(ctx, q); err != nil {
				return fmt.Errorf("storage: rewind: %w", err)
			}
		}
	}
	return nil
}

// uninstallRewind drops the window table, the journals and their triggers.
func (w *WriteTx) uninstallRewind() error {
	ctx, tx := w.ctx, w.tx
	for _, t := range rewindTables {
		for _, ev := range []string{"insert", "update", "rekey", "delete"} {
			if _, err := tx.ExecContext(ctx, `DROP TRIGGER IF EXISTS temp.rewind_`+t+`_`+ev); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `DROP TABLE IF EXISTS temp.rewind_`+t); err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, `DROP TABLE IF EXISTS temp.rewind_window`)
	return err
}

// openRewindWindows keeps the held-back index of every account a recovery
// ran for (heldback.go), and opens a window for every account whose log has
// a commit and none at its current epoch (startup, after the detection),
// and whose derived state is settled (AccountTx.settled).
func (s *Store) openRewindWindows(ctx context.Context) error {
	return s.Write(ctx, func(w *WriteTx) error {
		if err := w.noteHeldBackAll(); err != nil {
			return err
		}
		candidates, err := queryStrings(w.ctx, w.tx, `SELECT l.account_id FROM account_logs l
			JOIN log_commits c ON c.account_id = l.account_id AND c.seq = l.head_seq
			WHERE l.head_seq > 0 AND c.epoch < l.epoch ORDER BY l.account_id`)
		if err != nil {
			return err
		}
		recovery, err := hasTable(w.ctx, w.tx, "superseded_receipts")
		if err != nil {
			return err
		}
		var accounts []string
		for _, id := range candidates {
			ok := !recovery // a schema that predates recovery holds nothing back
			if recovery {
				ok, err = w.Account(id).settled()
			}
			if err != nil {
				return err
			}
			if ok {
				accounts = append(accounts, id)
			}
		}
		if len(accounts) == 0 {
			return nil
		}
		if err := w.installRewind(); err != nil {
			return err
		}
		now := w.nowMillis()
		for _, id := range accounts {
			base, err := w.Account(id).lastArchivePosition()
			if err != nil {
				return err
			}
			if _, err := w.tx.ExecContext(w.ctx, `INSERT OR REPLACE INTO temp.rewind_window VALUES (?, ?, ?, ?)`, id, base.Epoch, base.Seq,
				now); err != nil {
				return err
			}
		}
		return nil
	})
}

// lastArchivePosition is the position (epoch, seq) of the archive's last
// fact or decision.
func (a *AccountTx) lastArchivePosition() (Revision, error) {
	var r Revision
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT epoch, seq FROM (
			SELECT epoch, seq FROM facts WHERE account_id = ?1
			UNION ALL SELECT epoch, seq FROM decisions WHERE account_id = ?1)
		ORDER BY epoch DESC, seq DESC LIMIT 1`, a.id).Scan(&r.Epoch, &r.Seq)
	if errors.Is(err, sql.ErrNoRows) {
		return Revision{}, nil
	}
	return r, err
}

// closeRewind closes the accounts' windows (a bulk rewrite: what a rewind
// would restore is no longer the journal's); the triggers go with the last
// window.
func (w *WriteTx) closeRewind(accounts ...string) error {
	if ok, err := w.rewindActive(); err != nil || !ok {
		return err
	}
	for _, id := range accounts {
		if _, err := w.tx.ExecContext(w.ctx, `DELETE FROM temp.rewind_window WHERE account_id = ?`, id); err != nil {
			return err
		}
		for _, t := range rewindTables {
			if _, err := w.tx.ExecContext(w.ctx, `DELETE FROM temp.rewind_`+t+` WHERE account_id = ?`, id); err != nil {
				return err
			}
		}
	}
	var n int
	if err := w.tx.QueryRowContext(w.ctx, `SELECT COUNT(*) FROM temp.rewind_window`).Scan(&n); err != nil {
		return err
	}
	if n == 0 {
		return w.uninstallRewind()
	}
	return nil
}

// RewindBase returns the account's open window's base: the position of the
// restored archive's last entry. ok is false without an open window (none
// opened, closed, expired, or the connection that held it is gone); an
// expired window is closed here.
func (a *AccountTx) RewindBase() (base Revision, ok bool, err error) {
	if active, err := a.w.rewindActive(); err != nil || !active {
		return Revision{}, false, err
	}
	var opened int64
	err = a.w.tx.QueryRowContext(a.w.ctx, `SELECT base_epoch, base_seq, opened_at FROM temp.rewind_window WHERE account_id = ?`, a.id).
		Scan(&base.Epoch, &base.Seq, &opened)
	if errors.Is(err, sql.ErrNoRows) {
		return Revision{}, false, nil
	} else if err != nil {
		return Revision{}, false, err
	}
	if a.w.nowMillis()-opened > RewindLifetime.Milliseconds() {
		return Revision{}, false, a.w.closeRewind(a.id)
	}
	return base, true, nil
}

// After reports whether a position sorts after the base.
func (r Revision) After(base Revision) bool {
	return r.Epoch > base.Epoch || (r.Epoch == base.Epoch && r.Seq > base.Seq)
}

// ErrRewindRefused refuses a rewind that cannot set the account back exactly:
// a restored row's rowid is another row's now (another account's, given it
// after this account's row went), or a causal node of the base was made
// again. The account is derived from its whole archive instead.
var ErrRewindRefused = errors.New("storage: rewind: the restored state cannot be set back exactly")

// recordKey matches records o and r of one account by key.
const recordKey = `o.entity = r.entity AND o.entity_id = r.entity_id AND o.field_group = r.field_group`

// RewindToBase rewinds the account's derived state to the window's base and
// prepares what the replay after it needs, as ClearDerived does for a
// rebuild: the records as they are published now (for the published
// records a derivation compares against, and PriorRecord), the decisions
// after the base (restored as the replay makes them again,
// RestoreDecision), and the stored feed responses and refresh schedules
// (restored for the podcasts the replay creates again). Queue_position
// records keep their values: the queue's full publication compares with
// the published ones (PriorRecord). The view capture records the rewind's
// changes as any write's. Only the account's own rows are read or written.
func (a *AccountTx) RewindToBase(base Revision) error {
	ctx, tx := a.w.ctx, a.w.tx
	if err := a.dropRebuildCopies(); err != nil {
		return err
	}
	// The published records the rewind or the replay may change: those
	// written since the base.
	copies := []string{
		`CREATE TEMP TABLE rebuild_records AS SELECT * FROM main.records WHERE 0`,
		`INSERT INTO temp.rebuild_records SELECT r.* FROM temp.rewind_records o JOIN main.records r ON r.account_id = o.account_id AND ` + recordKey + `
			WHERE o.account_id = ?1`,
		`CREATE INDEX temp.rebuild_records_key ON rebuild_records (entity, entity_id, field_group)`,
		`CREATE TEMP TABLE rebuild_rewound AS SELECT entity, entity_id, field_group FROM temp.rewind_records WHERE account_id = ?1`,
		`CREATE UNIQUE INDEX temp.rebuild_rewound_key ON rebuild_rewound (entity, entity_id, field_group)`,
		`CREATE TEMP TABLE rebuild_decisions AS SELECT * FROM main.decisions WHERE account_id = ?1 AND (epoch > ?2 OR (epoch = ?2 AND seq > ?3))`,
		`CREATE INDEX temp.rebuild_decisions_key ON rebuild_decisions (decision_id)`,
		`CREATE TEMP TABLE rebuild_feed_responses AS SELECT * FROM main.feed_responses WHERE account_id = ?1`,
		`CREATE TEMP TABLE rebuild_refresh_schedule AS SELECT * FROM main.refresh_schedule WHERE account_id = ?1`,
	}
	for _, q := range copies {
		if _, err := tx.ExecContext(ctx, q, a.id, base.Epoch, base.Seq); err != nil {
			return fmt.Errorf("storage: rewind: %w", err)
		}
	}
	specs := map[string]rewindSpec{}
	for _, t := range rewindTables {
		spec, err := rewindSpecOf(ctx, tx, t)
		if err != nil {
			return err
		}
		specs[t] = spec
	}
	// Rows created since the base go first, and rows deleted and created
	// again since (they come back in their place below), children first: a
	// cascade then finds nothing left. Then rows changed since are set back,
	// then rows deleted since come back in their place (parents first).
	// A causal node's removal would also take its archived decisions, which
	// no journal holds: a node of the base made again since is refused.
	for _, t := range rewindTables {
		spec := specs[t]
		if t == "causal_nodes" {
			var again int
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM temp.rewind_causal_nodes j JOIN main.causal_nodes m ON `+spec.same("m", "j")+`
				WHERE j.account_id = ?1 AND m.account_id = ?1 AND j.present = 1 AND m.rowid IS NOT j.rid)`, a.id).Scan(&again); err != nil {
				return err
			}
			if again != 0 {
				return fmt.Errorf("%w: a causal node of the base was made again", ErrRewindRefused)
			}
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM main.`+t+` WHERE rowid IN (SELECT m.rowid FROM temp.rewind_`+t+` j JOIN main.`+t+` m
			ON `+spec.same("m", "j")+` WHERE j.account_id = ?1 AND m.account_id = ?1 AND (j.present = 0 OR m.rowid IS NOT j.rid))`,
			a.id); err != nil {
			return fmt.Errorf("storage: rewinding %s: %w", t, err)
		}
	}
	for _, t := range rewindTables {
		spec := specs[t]
		set := make([]string, len(spec.cols))
		for i, c := range spec.cols {
			set[i] = c + " = j." + c
		}
		if _, err := tx.ExecContext(ctx, `UPDATE main.`+t+` AS m SET `+strings.Join(set, ", ")+` FROM temp.rewind_`+t+` j
			WHERE `+spec.same("m", "j")+` AND j.account_id = ?1 AND m.account_id = ?1 AND j.present = 1`, a.id); err != nil {
			return fmt.Errorf("storage: rewinding %s: %w", t, err)
		}
	}
	for i := len(rewindTables) - 1; i >= 0; i-- {
		t := rewindTables[i]
		spec := specs[t]
		missing := `FROM temp.rewind_` + t + ` j WHERE j.account_id = ?1 AND j.present = 1
			AND NOT EXISTS (SELECT 1 FROM main.` + t + ` m WHERE m.account_id = ?1 AND ` + spec.same("m", "j") + `)`
		var taken int
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 `+missing+` AND EXISTS (SELECT 1 FROM main.`+t+` m WHERE m.rowid = j.rid))`,
			a.id).Scan(&taken); err != nil {
			return fmt.Errorf("storage: rewinding %s: %w", t, err)
		}
		if taken != 0 {
			return fmt.Errorf("%w: a restored %s row's rowid is taken", ErrRewindRefused, t)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO main.`+t+` (rowid, `+strings.Join(spec.cols, ", ")+`) SELECT j.rid, `+prefixed("j.", spec.cols)+` `+
			missing, a.id); err != nil {
			return fmt.Errorf("storage: rewinding %s: %w", t, err)
		}
	}
	// The decisions after the base are made again by the replay (removing
	// their causal nodes above took most of them already).
	if _, err := tx.ExecContext(ctx, `DELETE FROM main.decisions WHERE account_id = ?1 AND (epoch > ?2 OR (epoch = ?2 AND seq > ?3))`,
		a.id, base.Epoch, base.Seq); err != nil {
		return err
	}
	return nil
}

// rewoundPrior is PriorRecord during a rewound derivation: the record as it
// was published before the derivation, as a rebuild's copy gives it. A
// record written since the base before this derivation is in the copy (or
// was not published); one first written during it was published as it was
// at the base: its journal copy, or absent when it did not exist then; any
// other is as it is now.
func (a *AccountTx) rewoundPrior(entity, id, group string) (RecordRow, error) {
	ctx, tx := a.w.ctx, a.w.tx
	r := RecordRow{Entity: entity, EntityID: id, FieldGroup: group}
	err := tx.QueryRowContext(ctx, `SELECT value, provenance FROM temp.rebuild_records WHERE account_id = ? AND entity = ? AND entity_id = ?
		AND field_group = ?`, a.id, entity, id, group).Scan(&r.Value, &r.Provenance)
	if err == nil || !errors.Is(err, sql.ErrNoRows) {
		return r, err
	}
	var present, before int
	var value, provenance sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT j.present, j.value, j.provenance, EXISTS (SELECT 1 FROM temp.rebuild_rewound w WHERE w.entity = j.entity
		AND w.entity_id = j.entity_id AND w.field_group = j.field_group) FROM temp.rewind_records j WHERE j.account_id = ? AND j.entity = ?
		AND j.entity_id = ? AND j.field_group = ?`, a.id, entity, id, group).Scan(&present, &value, &provenance, &before)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		// Not written since the base: as it is now.
		err = tx.QueryRowContext(ctx, `SELECT value, provenance FROM main.records WHERE account_id = ? AND entity = ? AND entity_id = ?
			AND field_group = ?`, a.id, entity, id, group).Scan(&r.Value, &r.Provenance)
		if errors.Is(err, sql.ErrNoRows) {
			return r, ErrNotFound
		}
		return r, err
	case err != nil:
		return r, err
	case before != 0, present == 0:
		// Written since the base before this derivation and not in the copy
		// (removed then), or absent at the base.
		return r, ErrNotFound
	}
	r.Value, r.Provenance = value.String, provenance.String
	return r, nil
}

func prefixed(p string, cols []string) string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = p + c
	}
	return strings.Join(out, ", ")
}

// RewindScopes returns the scopes a refold after a rewound derivation folds
// again, sorted: those whose contributions changed since the base (before or
// during this derivation), and those whose fold reads other rows that
// changed since: the episode scopes of a podcast whose generations changed
// (its live generation decides what each shows), an episode's scopes when
// its podcast changed, a podcast's scope when its aliases changed, and every
// podcast scope when a merge changed (a merge redirects along its chain).
// Each is a scope with contributions now: the full rebuild's refold folds
// those, and no other.
func (a *AccountTx) RewindScopes() ([]string, error) {
	ctx, tx := a.w.ctx, a.w.tx
	set := map[string]bool{}
	add := func(list []string, err error) error {
		for _, x := range list {
			set[x] = true
		}
		return err
	}
	if err := add(queryStrings(ctx, tx, `SELECT DISTINCT j.scope FROM temp.rewind_contributions j WHERE j.account_id = ?
		AND EXISTS (SELECT 1 FROM main.contributions m WHERE m.account_id = j.account_id AND m.scope = j.scope)`, a.id)); err != nil {
		return nil, err
	}
	scopesFrom := func(low, high string) ([]string, error) {
		return queryStrings(ctx, tx, `SELECT DISTINCT scope FROM contributions WHERE account_id = ? AND scope >= ? AND scope < ?`, a.id, low, high)
	}
	scopeIf := func(scope string) ([]string, error) { // the scope, if it has contributions
		return queryStrings(ctx, tx, `SELECT scope FROM contributions WHERE account_id = ? AND scope = ? LIMIT 1`, a.id, scope)
	}
	gens := map[string][]string{} // by podcast: its generations, then and now
	generations := func(podcast string) ([]string, error) {
		if g, ok := gens[podcast]; ok {
			return g, nil
		}
		g, err := queryStrings(ctx, tx, `SELECT generation_id FROM main.generations WHERE account_id = ?1 AND podcast_id = ?2
			UNION SELECT generation_id FROM temp.rewind_generations WHERE account_id = ?1 AND present = 1 AND podcast_id = ?2`, a.id, podcast)
		gens[podcast] = g
		return g, err
	}
	// The podcasts whose generations, or generation joins, changed.
	podcasts, err := queryStrings(ctx, tx, `SELECT podcast_id FROM temp.rewind_generations WHERE account_id = ?1 AND present = 1
		UNION SELECT g.podcast_id FROM temp.rewind_generations j JOIN main.generations g ON g.account_id = j.account_id
			AND g.generation_id = j.generation_id WHERE j.account_id = ?1
		UNION SELECT g.podcast_id FROM temp.rewind_generation_joins j JOIN main.generations g ON g.account_id = j.account_id
			AND g.generation_id IN (j.generation_id, j.into_generation) WHERE j.account_id = ?1
		UNION SELECT g.podcast_id FROM temp.rewind_generation_joins j JOIN temp.rewind_generations g ON g.account_id = j.account_id
			AND g.generation_id IN (j.generation_id, j.into_generation) AND g.present = 1 WHERE j.account_id = ?1`, a.id)
	if err != nil {
		return nil, err
	}
	for _, p := range podcasts {
		list, err := generations(p)
		if err != nil {
			return nil, err
		}
		for _, g := range list {
			if err := add(scopesFrom("episode:"+g+":", "episode:"+g+";")); err != nil {
				return nil, err
			}
		}
	}
	// The episodes whose podcast changed, or that were registered since:
	// their scopes in each generation of the podcasts they had and have.
	type moved struct{ episode, then, now string }
	rows, err := tx.QueryContext(ctx, `SELECT j.episode_id, COALESCE(j.podcast_id, ''), COALESCE(m.podcast_id, '') FROM temp.rewind_episodes j
		LEFT JOIN main.episodes m ON m.account_id = j.account_id AND m.episode_id = j.episode_id WHERE j.account_id = ?
		AND j.podcast_id IS NOT m.podcast_id`, a.id)
	if err != nil {
		return nil, err
	}
	var episodes []moved
	for rows.Next() {
		var m moved
		if err := rows.Scan(&m.episode, &m.then, &m.now); err != nil {
			rows.Close()
			return nil, err
		}
		episodes = append(episodes, m)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, m := range episodes {
		for _, p := range []string{m.then, m.now} {
			if p == "" {
				continue
			}
			list, err := generations(p)
			if err != nil {
				return nil, err
			}
			for _, g := range list {
				if err := add(scopeIf("episode:" + g + ":" + m.episode)); err != nil {
					return nil, err
				}
			}
		}
	}
	// Podcast scopes: aliases (by podcast), merges (all of them).
	var merged int
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM temp.rewind_podcast_merges WHERE account_id = ?)`, a.id).Scan(&merged); err != nil {
		return nil, err
	}
	if merged != 0 {
		if err := add(scopesFrom("podcast:", "podcast;")); err != nil {
			return nil, err
		}
	} else {
		aliased, err := queryStrings(ctx, tx, `SELECT podcast_id FROM temp.rewind_podcast_aliases WHERE account_id = ?1 AND present = 1
			UNION SELECT m.podcast_id FROM temp.rewind_podcast_aliases j JOIN main.podcast_aliases m ON m.account_id = j.account_id
				AND m.normalized_url = j.normalized_url WHERE j.account_id = ?1`, a.id)
		if err != nil {
			return nil, err
		}
		for _, p := range aliased {
			if err := add(scopeIf("podcast:" + p)); err != nil {
				return nil, err
			}
		}
	}
	out := make([]string, 0, len(set))
	for x := range set {
		out = append(out, x)
	}
	slices.Sort(out)
	return out, nil
}

// RewindRestoreSaved restores the stored feed responses and refresh
// schedules a rewind's or replay's removal of their podcast took, for the
// podcasts that exist again, and reports how many saved rows have no podcast
// now (RestoreSaved).
func (a *AccountTx) RewindRestoreSaved() (int, error) {
	lost := 0
	for _, table := range []string{"feed_responses", "refresh_schedule"} {
		cols, err := rewindColumns(a.w.ctx, a.w.tx, table)
		if err != nil {
			return 0, err
		}
		if _, err := a.w.tx.ExecContext(a.w.ctx, `INSERT INTO main.`+table+` (`+strings.Join(cols, ", ")+`) SELECT `+
			prefixed("t.", cols)+` FROM temp.rebuild_`+table+` t
			WHERE NOT EXISTS (SELECT 1 FROM main.`+table+` m WHERE m.account_id = t.account_id AND m.podcast_id = t.podcast_id)
			AND EXISTS (SELECT 1 FROM main.podcasts p WHERE p.account_id = t.account_id AND p.podcast_id = t.podcast_id)`); err != nil {
			return 0, err
		}
		var n int
		if err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT COUNT(*) FROM temp.rebuild_`+table+` t
			WHERE NOT EXISTS (SELECT 1 FROM main.podcasts p WHERE p.account_id = t.account_id AND p.podcast_id = t.podcast_id)`).Scan(&n); err != nil {
			return 0, err
		}
		lost += n
	}
	return lost, nil
}

// RewindRecordChanges compares the records after a rewound derivation with
// the published ones (RecordChanges): only records written since the base
// can differ.
func (a *AccountTx) RewindRecordChanges() (changed, removed []RecordRow, err error) {
	ctx, tx := a.w.ctx, a.w.tx
	// A record first written during this derivation was published as it was
	// at the base: its copy in the journal.
	cols, err := rewindColumns(ctx, tx, "records")
	if err != nil {
		return nil, nil, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO temp.rebuild_records SELECT `+prefixed("r.", cols)+` FROM temp.rewind_records r
		WHERE r.account_id = ?1 AND r.present = 1
		AND NOT EXISTS (SELECT 1 FROM temp.rebuild_rewound o WHERE `+recordKey+`)
		AND NOT EXISTS (SELECT 1 FROM temp.rebuild_records o WHERE `+recordKey+`)`, a.id); err != nil {
		return nil, nil, err
	}
	scan := func(q string) ([]RecordRow, error) {
		rows, err := tx.QueryContext(ctx, q, a.id)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []RecordRow
		for rows.Next() {
			var r RecordRow
			if err := rows.Scan(&r.Entity, &r.EntityID, &r.FieldGroup, &r.Value, &r.Provenance); err != nil {
				return nil, err
			}
			out = append(out, r)
		}
		return out, rows.Err()
	}
	changed, err = scan(`SELECT r.entity, r.entity_id, r.field_group, r.value, r.provenance FROM temp.rewind_records j
		JOIN main.records r ON r.account_id = j.account_id AND r.entity = j.entity AND r.entity_id = j.entity_id AND r.field_group = j.field_group
		LEFT JOIN temp.rebuild_records o ON ` + recordKey + `
		WHERE j.account_id = ?1 AND (o.entity IS NULL OR o.value IS NOT r.value OR o.provenance IS NOT r.provenance)
		ORDER BY r.entity, r.entity_id, r.field_group`)
	if err != nil {
		return nil, nil, err
	}
	removed, err = scan(`SELECT o.entity, o.entity_id, o.field_group, o.value, o.provenance FROM temp.rebuild_records o
		WHERE NOT EXISTS (SELECT 1 FROM main.records r WHERE r.account_id = ?1 AND ` + recordKey + `)
		ORDER BY o.entity, o.entity_id, o.field_group`)
	return changed, removed, err
}

// FactPositionsAfter returns the receipt positions of the archived facts
// after base, unordered.
func (a *AccountTx) FactPositionsAfter(base Revision) ([]FactPosition, error) {
	rows, err := a.w.tx.QueryContext(a.w.ctx, `SELECT op_id, epoch, seq, receipt_index FROM facts WHERE account_id = ?1
		AND (epoch > ?2 OR (epoch = ?2 AND seq > ?3))`, a.id, base.Epoch, base.Seq)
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

// DecisionsAfter returns the archived decisions after base (from the
// rewind's copy: RewindToBase), and the decisions up to base that compete
// with them (the same type and subject), unordered.
func (a *AccountTx) DecisionsAfter(base Revision) (after, competing []DecisionRow, err error) {
	scan := func(q string) ([]DecisionRow, error) {
		rows, err := a.w.tx.QueryContext(a.w.ctx, q, a.id, base.Epoch, base.Seq)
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
	if after, err = scan(`SELECT decision_id, decision_type, subject, epoch, seq, normalized_time, decision FROM temp.rebuild_decisions
		WHERE account_id = ?1 AND ?2 = ?2 AND ?3 = ?3`); err != nil {
		return nil, nil, err
	}
	competing, err = scan(`SELECT d.decision_id, d.decision_type, d.subject, d.epoch, d.seq, d.normalized_time, d.decision
		FROM (SELECT DISTINCT decision_type, subject FROM temp.rebuild_decisions) n
		JOIN main.decisions d ON d.account_id = ?1 AND d.decision_type = n.decision_type AND d.subject = n.subject
		WHERE NOT (d.epoch > ?2 OR (d.epoch = ?2 AND d.seq > ?3))`)
	return after, competing, err
}
