package storage

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"
)

// The server's running record (PROTOCOL §17.8): server_alive's intervals.

// The record's cadence and gap (PROTOCOL §17.8).
const (
	AliveEvery = 5 * time.Minute
	AliveGap   = 15 * time.Minute
)

// MarkAlive extends the current running interval to now, or begins a new
// one when the last ended more than AliveGap ago (the server or its host
// was down or suspended). A clock set back extends nothing. The server calls
// it at start and every AliveEvery; nothing else does.
func (s *Store) MarkAlive(ctx context.Context) error {
	return s.Write(ctx, func(w *WriteTx) error {
		now := w.nowMillis()
		var start, end int64
		err := w.tx.QueryRowContext(w.ctx, `SELECT start, end FROM server_alive ORDER BY start DESC LIMIT 1`).Scan(&start, &end)
		switch {
		case errors.Is(err, sql.ErrNoRows) || err == nil && now-end > AliveGap.Milliseconds():
			_, err = w.tx.ExecContext(w.ctx, `INSERT INTO server_alive (start, end) VALUES (?1, ?1) ON CONFLICT (start) DO NOTHING`, now)
		case err == nil && now > end:
			_, err = w.tx.ExecContext(w.ctx, `UPDATE server_alive SET end = ? WHERE start = ?`, now, start)
		}
		return err
	})
}

// KeepAlive marks the server alive now and every AliveEvery until ctx ends,
// and on each tick closes the recoveries that have run their time
// (CloseRecoveries); a failed step is retried at the next tick.
func (s *Store) KeepAlive(ctx context.Context) {
	for {
		_ = s.MarkAlive(ctx)
		if _, err := s.CloseRecoveries(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("recovery: closing the recoveries that have run their time failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(AliveEvery):
		}
	}
}

// recordRestoredSpan writes the running interval a restore transition adds
// (PROTOCOL §17.8, §17.15): from the restored database's backup time (its
// last running record when it is no backup copy) to now. The record of that
// span was lost with the database, so it counts as running.
func (w *WriteTx) recordRestoredSpan() error {
	// A database of an earlier schema (an earlier server's restore) keeps none.
	if ok, err := hasTable(w.ctx, w.tx, "server_alive"); err != nil || !ok {
		return err
	}
	now := w.nowMillis()
	var from sql.NullInt64
	if err := w.tx.QueryRowContext(w.ctx, `SELECT COALESCE(
			(SELECT json_extract(value, '$.taken_at') FROM server_meta WHERE key = 'backup' AND json_valid(value)),
			(SELECT MAX(end) FROM server_alive))`).Scan(&from); err != nil {
		return err
	}
	start := now
	if from.Valid && from.Int64 < now {
		start = from.Int64
	}
	_, err := w.tx.ExecContext(w.ctx, `INSERT INTO server_alive (start, end) VALUES (?, ?) ON CONFLICT (start) DO UPDATE SET end = MAX(end, excluded.end)`,
		start, now)
	return err
}

// Downtime is the part of [from, to] (Unix milliseconds) that no running
// interval covers (PROTOCOL §17.8).
func (r *ReadTx) Downtime(from, to int64) (time.Duration, error) {
	return downtime(r.ctx, r.tx, from, to)
}

func downtime(ctx context.Context, q rowQuerier, from, to int64) (time.Duration, error) {
	if to <= from {
		return 0, nil
	}
	rows, err := q.QueryContext(ctx, `SELECT start, end FROM server_alive WHERE end >= ? AND start <= ? ORDER BY start`, from, to)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	covered, reach := int64(0), from
	for rows.Next() {
		var start, end int64
		if err := rows.Scan(&start, &end); err != nil {
			return 0, err
		}
		start, end = max(start, reach), min(end, to)
		if end > start {
			covered += end - start
			reach = end
		}
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	return time.Duration(to-from-covered) * time.Millisecond, nil
}
