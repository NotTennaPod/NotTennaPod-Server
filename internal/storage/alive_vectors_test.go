package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"testing"
)

// TestRunningRecordVectors runs the running-record cases of
// contract/vectors/absence.json (PROTOCOL §17.8): the server writes it from
// the case's heartbeats (MarkAlive at each, its clock at the heartbeat's
// time) and restores (the record put back as it stood at the backup's time,
// then the transition's lost span, recordRestoredSpan), and it must equal
// the case's record, normalized.
func TestRunningRecordVectors(t *testing.T) {
	data, err := os.ReadFile("../../contract/vectors/absence.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Cases []map[string]json.RawMessage `json:"cases"`
	}
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatal(err)
	}
	type restore struct {
		Backup  int64 `json:"backup_time"`
		Restore int64 `json:"restore_time"`
	}
	for i, c := range file.Cases {
		var in struct {
			Heartbeats [][2]int64 `json:"heartbeats"`
			Restores   []restore  `json:"restores"`
		}
		raw, ok := c["running_record"]
		if !ok {
			continue // an absence case: its record is given (internal/protocol's TestAbsenceVectors)
		}
		var want [][2]int64
		if err := json.Unmarshal(raw, &in); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(c["expected"], &want); err != nil {
			t.Fatal(err)
		}
		got := runningRecordOf(t, in.Heartbeats, func(yield func(backup, at int64)) {
			for _, r := range in.Restores {
				yield(r.Backup, r.Restore)
			}
		})
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("case %d: the running record %v, want %v", i, got, want)
		}
	}
}

// runningRecordOf writes a running record in a fresh store and returns it
// normalized (sorted, overlapping intervals joined).
func runningRecordOf(t *testing.T, heartbeats [][2]int64, restores func(func(backup, at int64))) [][2]int64 {
	t.Helper()
	ctx := context.Background()
	clock := &clockAt{}
	s := openTest(t, config{dataDir: t.TempDir(), now: clock.now})
	const every = 5 * 60 * 1000
	type event struct {
		at, backup int64
		restore    bool
	}
	var events []event
	for _, run := range heartbeats {
		for at := run[0]; at <= run[1]; at += every {
			events = append(events, event{at: at})
		}
	}
	restores(func(backup, at int64) { events = append(events, event{at: at, backup: backup, restore: true}) })
	sort.SliceStable(events, func(i, j int) bool {
		return events[i].at < events[j].at || events[i].at == events[j].at && !events[i].restore && events[j].restore
	})
	rows := func() [][2]int64 {
		r, err := s.reader.Query(`SELECT start, end FROM server_alive ORDER BY start`)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		var out [][2]int64
		for r.Next() {
			var iv [2]int64
			r.Scan(&iv[0], &iv[1])
			out = append(out, iv)
		}
		return out
	}
	// The record as it stood after each event, for a restore of a backup
	// taken then.
	type state struct {
		at   int64
		rows [][2]int64
	}
	var states []state
	for _, e := range events {
		clock.ms = e.at
		if !e.restore {
			if err := s.MarkAlive(ctx); err != nil {
				t.Fatal(err)
			}
		} else {
			var back [][2]int64
			for _, st := range states {
				if st.at <= e.backup {
					back = st.rows
				}
			}
			if err := s.Write(ctx, func(w *WriteTx) error {
				if _, err := w.tx.ExecContext(w.ctx, `DELETE FROM server_alive`); err != nil {
					return err
				}
				for _, iv := range back {
					if _, err := w.tx.ExecContext(w.ctx, `INSERT INTO server_alive (start, end) VALUES (?, ?)`, iv[0], iv[1]); err != nil {
						return err
					}
				}
				if _, err := w.tx.ExecContext(w.ctx, `INSERT OR REPLACE INTO server_meta (key, value) VALUES ('backup', json_object('taken_at', ?))`,
					e.backup); err != nil {
					return err
				}
				return w.recordRestoredSpan()
			}); err != nil {
				t.Fatal(err)
			}
		}
		states = append(states, state{e.at, rows()})
	}
	var out [][2]int64
	for _, iv := range rows() {
		if n := len(out); n > 0 && iv[0] <= out[n-1][1] {
			out[n-1][1] = max(out[n-1][1], iv[1])
			continue
		}
		out = append(out, iv)
	}
	return out
}
