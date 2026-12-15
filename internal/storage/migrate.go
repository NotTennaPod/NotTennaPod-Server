package storage

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strconv"
	"strings"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

type migration struct {
	version  int
	name     string
	sql      string
	checksum string
}

var embeddedMigrations = loadMigrations()

// dataSteps are migrations' Go parts, run right after their SQL in the same
// transaction, for work SQL cannot do.
var dataSteps = map[string]func(*WriteTx) error{
	"0010_place_archived_facts.sql": placeArchivedFacts,
}

// migrationGuards are migrations' refusals: read-only checks of a database a
// pending migration must not upgrade. Open runs them before it changes the
// database's schema or rows (the capture repair, the migrations) or finishes
// a recorded restore, and a restore runs them on the backup before it
// records anything and on the database a recorded restore would make live
// (restore.go). A refused database keeps its schema and every row, and a
// recorded restore its progress; SQLite and start-up bookkeeping may still
// touch the files (a missing database or lock file created, the journal mode
// set, WAL sidecars checkpointed or removed).
var migrationGuards = map[string]func(context.Context, rowQuerier) error{
	"0031_no_server_resolved_adds.sql": checkServerResolvedAdds,
}

// bodyReading are the migrations whose steps read fact, receipt or decision
// bodies (PROTOCOL §17.3): they run before any account is compacted, and a
// database where compaction removed bodies refuses them
// (ErrCompactedMigration). 0010 precedes compaction's own migration.
var bodyReading = map[string]bool{
	"0010_place_archived_facts.sql": true,
}

// ErrCompactedMigration refuses a migration that reads bodies on a database
// where compaction removed some.
var ErrCompactedMigration = errors.New("storage: a pending migration reads the bodies compaction removed; the previous server version still opens this database")

// guardPendingMigrations runs the guards of the migrations a database has
// not applied yet (all of them for a database without schema_migrations),
// and refuses a body-reading migration on a database with compacted
// bodies.
func guardPendingMigrations(ctx context.Context, q rowQuerier, migrations []migration) error {
	applied := map[int]bool{}
	if ok, err := hasTable(ctx, q, "schema_migrations"); err != nil {
		return err
	} else if ok {
		rows, err := q.QueryContext(ctx, "SELECT version FROM schema_migrations")
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var v int
			if err := rows.Scan(&v); err != nil {
				return err
			}
			applied[v] = true
		}
		if err := rows.Err(); err != nil {
			return err
		}
	}
	for _, m := range migrations {
		if applied[m.version] {
			continue
		}
		if guard := migrationGuards[m.name]; guard != nil {
			if err := guard(ctx, q); err != nil {
				return err
			}
		}
		if bodyReading[m.name] {
			if err := checkNoCompactedBodies(ctx, q, m.name); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkNoCompactedBodies refuses a body-reading migration on a database
// where compaction removed bodies.
func checkNoCompactedBodies(ctx context.Context, q rowQuerier, name string) error {
	if ok, err := hasTable(ctx, q, "compaction_state"); err != nil || !ok {
		return err // before compaction's migration: no body was removed
	}
	var compacted bool
	if err := q.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM facts WHERE fact IS NULL) OR EXISTS (SELECT 1 FROM decisions WHERE decision IS NULL)
		OR EXISTS (SELECT 1 FROM superseded_receipts WHERE receipt IS NULL)`).Scan(&compacted); err != nil {
		return err
	}
	if compacted {
		return fmt.Errorf("%w: %s; its schema and rows are unchanged", ErrCompactedMigration, name)
	}
	return nil
}

// checkServerResolvedAdds refuses migration 0031 for a database that holds a
// queue.resolved_add decision, which this server no longer replays
// (PROTOCOL §7.6).
func checkServerResolvedAdds(ctx context.Context, q rowQuerier) error {
	if ok, err := hasTable(ctx, q, "decisions"); err != nil || !ok {
		return err
	}
	var n int
	if err := q.QueryRowContext(ctx, `SELECT COUNT(*) FROM decisions WHERE decision_type = 'queue.resolved_add'`).Scan(&n); err != nil {
		return err
	}
	if n > 0 {
		return fmt.Errorf("%w (%d of them); its schema and rows are unchanged and the previous server version still opens it", ErrServerResolvedAdds, n)
	}
	return nil
}

func loadMigrations() []migration {
	entries, err := fs.ReadDir(migrationFiles, "migrations")
	if err != nil {
		panic(err)
	}
	var out []migration
	for _, e := range entries {
		data, err := migrationFiles.ReadFile("migrations/" + e.Name())
		if err != nil {
			panic(err)
		}
		out = append(out, newMigration(e.Name(), string(data)))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].version < out[j].version })
	for i, m := range out {
		if m.version != i+1 {
			panic(fmt.Sprintf("storage: migrations must be numbered 1, 2, …: %s", m.name))
		}
	}
	return out
}

// newMigration parses "NNNN_description.sql".
func newMigration(name, sql string) migration {
	prefix, _, ok := strings.Cut(name, "_")
	version, err := strconv.Atoi(prefix)
	if !ok || err != nil || version < 1 {
		panic("storage: bad migration name " + name)
	}
	sum := sha256.Sum256([]byte(sql))
	return migration{version: version, name: name, sql: sql, checksum: hex.EncodeToString(sum[:])}
}

// migrate verifies applied migrations and applies pending ones, all in one write
// transaction: a failure leaves the previous schema intact (PROTOCOL §14).
func (s *Store) migrate(ctx context.Context, migrations []migration) error {
	return s.Write(ctx, func(tx *WriteTx) error {
		if _, err := tx.tx.ExecContext(ctx, schemaMigrationsDDL); err != nil {
			return fmt.Errorf("storage: creating schema_migrations: %w", err)
		}
		rows, err := tx.tx.QueryContext(ctx, "SELECT version, checksum FROM schema_migrations ORDER BY version")
		if err != nil {
			return err
		}
		applied := map[int]string{}
		for rows.Next() {
			var v int
			var sum string
			if err := rows.Scan(&v, &sum); err != nil {
				rows.Close()
				return err
			}
			applied[v] = sum
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		known := map[int]migration{}
		for _, m := range migrations {
			known[m.version] = m
		}
		for v, sum := range applied {
			m, ok := known[v]
			if !ok {
				return fmt.Errorf("%w: database has migration %d", ErrSchemaTooNew, v)
			}
			if m.checksum != sum {
				return fmt.Errorf("%w: %s", ErrMigrationEdited, m.name)
			}
		}
		for _, m := range migrations {
			if _, done := applied[m.version]; done {
				continue
			}
			if _, err := tx.tx.ExecContext(ctx, m.sql); err != nil {
				return fmt.Errorf("storage: migration %s failed: %w", m.name, err)
			}
			if step := dataSteps[m.name]; step != nil {
				if err := step(tx); err != nil {
					return fmt.Errorf("storage: migration %s failed: %w", m.name, err)
				}
			}
			if s.hooks.duringMigration != nil {
				if err := s.hooks.duringMigration(m.version); err != nil {
					return err
				}
			}
			if _, err := tx.tx.ExecContext(ctx, "INSERT INTO schema_migrations (version, checksum, applied_at) VALUES (?, ?, ?)",
				m.version, m.checksum, s.nowMillis()); err != nil {
				return err
			}
		}
		return recordPreMigration(ctx, tx.tx, s.preMigrated)
	})
}

// SchemaVersion returns the highest applied migration.
func (s *Store) SchemaVersion(ctx context.Context) (int, error) {
	var v int
	err := s.query().QueryRowContext(ctx, "SELECT COALESCE(MAX(version), 0) FROM schema_migrations").Scan(&v)
	return v, err
}
