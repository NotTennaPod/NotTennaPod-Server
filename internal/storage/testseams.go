package storage

import (
	"context"
	"database/sql"
	"fmt"
	"os"
)

// Seams for the read model's tests, which no server code calls (a source
// test in internal/views checks).

// RawReadForTesting gives the read model's test oracle
// (internal/views/reference) the read transaction itself, so that it runs
// its own frozen copies of the readers' queries and never shares SQL with
// the code it checks.
func RawReadForTesting(r *ReadTx) (context.Context, *sql.Tx) { return r.ctx, r.tx }

// RawWriteForTesting gives a test the write transaction itself, to put a
// database into a state only an earlier release or damage makes.
func RawWriteForTesting(w *WriteTx) (context.Context, *sql.Tx) { return w.ctx, w.tx }

// UnregisterEpisodeForTesting removes an episode's registration, a change
// to the read model's inputs that only bulk rewrites make in the server;
// the read model's randomized tests make it a routine one. It reports
// whether the episode was registered.
func (a *AccountTx) UnregisterEpisodeForTesting(episodeID string) (bool, error) {
	res, err := a.w.tx.ExecContext(a.w.ctx, `DELETE FROM episodes WHERE account_id = ? AND episode_id = ?`, a.id, episodeID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// VerifyReadForTesting runs fn in a read transaction on a connection of its
// own, outside the readers' pool: the read model's commit observer checks a
// commit while the store's write gate is held, and must not wait for a pool
// slot that a reader waiting on that write holds.
func (s *Store) VerifyReadForTesting(ctx context.Context, fn func(*ReadTx) error) error {
	if s.closed.Load() {
		return ErrClosed
	}
	s.verifyMu.Lock()
	if s.verify == nil {
		db, err := openDB(s.dbPath, true)
		if err != nil {
			s.verifyMu.Unlock()
			return err
		}
		db.SetMaxOpenConns(1)
		s.verify = db
	}
	db := s.verify
	s.verifyMu.Unlock()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("storage: begin verification read: %w", err)
	}
	defer tx.Rollback()
	return fn(&ReadTx{ctx: ctx, tx: tx})
}

// MarkCompactedForTesting opens the account's compaction state, as its
// first compaction's run record does (PROTOCOL §17.1), without compacting
// anything: the floor guard's tests set F with the base alone.
func (a *AccountTx) MarkCompactedForTesting(now int64) error {
	_, err := a.w.tx.ExecContext(a.w.ctx, `INSERT INTO compaction_state (account_id, first_at) VALUES (?, ?) ON CONFLICT (account_id) DO NOTHING`, a.id, now)
	return err
}

// MigratedSchemaForTesting runs the same migrations as a staged restore,
// before a server ID, incarnation, keys or any account exists. Closing
// the last connection checkpoints the database before it is copied.
func MigratedSchemaForTesting(dir string) ([]byte, error) {
	s, err := open(context.Background(), config{dataDir: dir, mode: modeRaw})
	if err != nil {
		return nil, err
	}
	if err := s.Close(); err != nil {
		return nil, err
	}
	return os.ReadFile(s.dbPath)
}
