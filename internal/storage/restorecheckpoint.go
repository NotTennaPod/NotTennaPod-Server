package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// The restore checkpoint (PROTOCOL §17.14, §17.15): a read-only clone of
// the main file as a restore transition left it, before any new commit,
// checkpoints/<epoch>.db, with each library's head before the transition
// (h_B) and whether it was settled beside it, checkpoints/<epoch>.json. A
// settled library's main file at h_B is an exact replay checkpoint, so a
// derivation whose every new entry lies after h_B starts there and replays
// only what came after it. One checkpoint is kept, the latest transition's:
// a later transition replaces it, a start sets aside one of another epoch,
// and it is deleted once every account's recovery has closed.

const checkpointsDir = "checkpoints"

// CheckpointLibrary is a library's line in a restore checkpoint: its head
// before the transition, h_B, and whether it was settled.
type CheckpointLibrary struct {
	AccountID string `json:"account_id"`
	LogID     string `json:"log_id"`
	Epoch     int64  `json:"epoch"`
	HeadSeq   int64  `json:"head_seq"`
	Settled   bool   `json:"settled"`
}

// checkpointRecord is checkpoints/<epoch>.json.
type checkpointRecord struct {
	Epoch int64 `json:"epoch"`
	// Superseded is the superseded receipts' last rowid in the checkpoint:
	// rows after it were added since.
	Superseded int64               `json:"superseded"`
	Libraries  []CheckpointLibrary `json:"libraries"`
}

// checkpointLibraries is the checkpoint's lines from a backup manifest's
// libraries.
func checkpointLibraries(libs []BackupLibrary) []CheckpointLibrary {
	out := make([]CheckpointLibrary, 0, len(libs))
	for _, l := range libs {
		out = append(out, CheckpointLibrary{AccountID: l.AccountID, LogID: l.LogID, Epoch: l.Epoch, HeadSeq: l.HeadSeq, Settled: l.Settled})
	}
	return out
}

// transitionLibraries is the checkpoint's lines for a transition without a
// manifest (a detected restore): the database's own heads, and settled as
// the manifest's rule finds it, read before the transition changes the
// epoch.
func (w *WriteTx) transitionLibraries() ([]CheckpointLibrary, error) {
	heads, err := readHeads(w.ctx, w.tx)
	if err != nil {
		return nil, err
	}
	var out []CheckpointLibrary
	for id, h := range heads {
		l := CheckpointLibrary{AccountID: id, LogID: h.LogID, Epoch: h.Epoch, HeadSeq: h.Seq}
		if ok, err := hasTable(w.ctx, w.tx, "base_position"); err != nil {
			return nil, err
		} else if ok {
			acct := w.Account(id)
			if b, has, err := acct.BaseState(); err != nil {
				return nil, err
			} else if has && b.LogID == h.LogID {
				if l.Settled, err = acct.settledAt(b); err != nil {
					return nil, err
				}
			}
		}
		out = append(out, l)
	}
	return out, nil
}

// keepRestoreCheckpoint keeps the restore checkpoint of the transition to
// epoch: the main file at path, which nothing writes meanwhile, cloned (a
// copy where the file system has no clones) with its libraries' lines
// beside it, and every other epoch's checkpoint deleted. A transition none
// of whose libraries is settled keeps none (no derivation could start
// there).
func keepRestoreCheckpoint(dataDir, path string, epoch int64, libs []CheckpointLibrary, syncDir func(string) error) error {
	dir := filepath.Join(dataDir, checkpointsDir)
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	settled := false
	for _, l := range libs {
		settled = settled || l.Settled
	}
	if !settled {
		return syncDir(dataDir)
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		return err
	}
	name := strconv.FormatInt(epoch, 10)
	if _, err := cloneFile(path, filepath.Join(dir, name+".db")); err != nil {
		return fmt.Errorf("storage: keeping the restore checkpoint: %w", err)
	}
	if err := os.Chmod(filepath.Join(dir, name+".db"), 0o400); err != nil {
		return err
	}
	superseded, err := lastSupersededRow(path)
	if err != nil {
		return err
	}
	rec, err := json.Marshal(checkpointRecord{Epoch: epoch, Superseded: superseded, Libraries: libs})
	if err != nil {
		return err
	}
	// The record is written last: a checkpoint without it is not used.
	if err := writeFileAtomic(filepath.Join(dir, name+".json"), rec); err != nil {
		return err
	}
	if err := syncDir(dir); err != nil {
		return err
	}
	return syncDir(dataDir)
}

// writeFileAtomic writes data to path through a temporary file, synced and
// renamed (0600).
func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

// readCheckpoint reads the restore checkpoint of epoch (false: none).
func readCheckpoint(dataDir string, epoch int64) (checkpointRecord, string, bool) {
	name := filepath.Join(dataDir, checkpointsDir, strconv.FormatInt(epoch, 10))
	data, err := os.ReadFile(name + ".json")
	if err != nil {
		return checkpointRecord{}, "", false
	}
	var rec checkpointRecord
	if json.Unmarshal(data, &rec) != nil || rec.Epoch != epoch {
		return checkpointRecord{}, "", false
	}
	if _, err := os.Stat(name + ".db"); err != nil {
		return checkpointRecord{}, "", false
	}
	return rec, name + ".db", true
}

// RestoreCheckpoint returns the restore checkpoint a derivation of the
// account can start from (PROTOCOL §17.14, "Where it starts"): the current
// epoch's checkpoint, in which the account's library was settled, and h_B,
// its head there, while the account's own recovery after that restore is
// open (F is frozen then, so F is at or before h_B and every body after h_B
// is kept); false when there is none, when that recovery has ended (F may
// have moved past h_B and compaction removed what follows it), or when
// something placed since
// the transition lies at or before h_B in receipt order (an entry joined or
// a receipt replaced at or before it, or a superseded receipt added at or
// before it).
func (a *AccountTx) RestoreCheckpoint() (path string, hB Revision, ok bool, err error) {
	if a.w.store.dir == "" || a.IsBase() {
		return "", Revision{}, false, nil
	}
	head, err := a.Head()
	if err != nil {
		return "", Revision{}, false, err
	}
	var open int
	if err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT EXISTS (SELECT 1 FROM recovery_periods WHERE account_id = ? AND epoch = ? AND closed_at IS NULL)`,
		a.id, head.Epoch).Scan(&open); err != nil || open == 0 {
		return "", Revision{}, false, err
	}
	rec, path, found := readCheckpoint(a.w.store.dir, head.Epoch)
	if !found {
		return "", Revision{}, false, nil
	}
	var lib *CheckpointLibrary
	for i := range rec.Libraries {
		if rec.Libraries[i].AccountID == a.id {
			lib = &rec.Libraries[i]
		}
	}
	if lib == nil || !lib.Settled || lib.LogID != head.LogID {
		return "", Revision{}, false, nil
	}
	hB = Revision{Epoch: lib.Epoch, Seq: lib.HeadSeq}
	placed, err := a.placedSince(hB, head.Epoch, rec.Superseded)
	if err != nil || placed {
		return "", Revision{}, false, err
	}
	return path, hB, true, nil
}

// placedSince reports whether the archive holds an entry placed since the
// transition to epoch whose receipt lies at or before hB: one published at
// the transition or later, one a recovery joined and holds for the
// derivation's publication (joined_facts, joined_decisions), or a
// superseded receipt added since (after the row superseded, or held) that
// lies at or before hB or belongs to a fact whose receipt does (a receipt
// an original replaced among them). What a fact's receipts admit is read
// by every replay at the fact's own position, whatever the superseded
// receipt's (nodeByReceipts), so such a receipt changes the state at hB.
func (a *AccountTx) placedSince(hB Revision, epoch, superseded int64) (bool, error) {
	before := func(t string) string {
		return `(` + t + `.epoch < ?2 OR (` + t + `.epoch = ?2 AND ` + t + `.seq <= ?3))`
	}
	factBefore := `EXISTS (SELECT 1 FROM facts f WHERE f.account_id = s.account_id AND f.op_id = s.op_id AND ` + before("f") + `)
		OR EXISTS (SELECT 1 FROM joined_facts f WHERE f.account_id = s.account_id AND f.op_id = s.op_id AND ` + before("f") + `)`
	var n int
	err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT
		EXISTS (SELECT 1 FROM facts f WHERE f.account_id = ?1 AND f.pub_epoch >= ?4 AND `+before("f")+`)
		OR EXISTS (SELECT 1 FROM decisions d WHERE d.account_id = ?1 AND d.pub_epoch >= ?4 AND `+before("d")+`)
		OR EXISTS (SELECT 1 FROM joined_facts f WHERE f.account_id = ?1 AND `+before("f")+`)
		OR EXISTS (SELECT 1 FROM joined_decisions d WHERE d.account_id = ?1 AND `+before("d")+`)
		OR EXISTS (SELECT 1 FROM superseded_receipts s WHERE s.account_id = ?1 AND s.rowid > ?5 AND (`+before("s")+` OR `+factBefore+`))
		OR EXISTS (SELECT 1 FROM joined_superseded_receipts s WHERE s.account_id = ?1 AND (`+before("s")+` OR `+factBefore+`))`,
		a.id, hB.Epoch, hB.Seq, epoch, superseded).Scan(&n)
	return n == 1, err
}

// reconcileCheckpoints sets aside, at start, a restore checkpoint whose
// epoch is not the accounts' current one (PROTOCOL §17.15): it was left by
// an earlier transition, or by a release that went back and forward again.
func (s *Store) reconcileCheckpoints(ctx context.Context, aside string) error {
	dir := filepath.Join(s.dir, checkpointsDir)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	var epoch int64
	if err := s.writer.QueryRowContext(ctx, `SELECT COALESCE(MAX(epoch), 0) FROM account_logs`).Scan(&epoch); err != nil {
		return err
	}
	keep := strconv.FormatInt(epoch, 10) + "."
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), keep) {
			continue
		}
		slog.Warn("restore checkpoint: one of another epoch is set aside", "file", e.Name(), "aside", filepath.Base(aside))
		if err := setAside(filepath.Join(dir, e.Name()), filepath.Join(aside, checkpointsDir)); err != nil {
			return err
		}
	}
	return nil
}

// RemoveRestoreCheckpoint deletes the restore checkpoint (every account's
// recovery has closed).
func (s *Store) RemoveRestoreCheckpoint() error {
	return os.RemoveAll(filepath.Join(s.dir, checkpointsDir))
}

// lastSupersededRow is the superseded receipts' last rowid in the database
// at path, which nothing writes meanwhile.
func lastSupersededRow(path string) (int64, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?"+url.Values{"mode": {"ro"}, "immutable": {"1"}, "_pragma": {"trusted_schema(0)"}}.Encode())
	if err != nil {
		return 0, err
	}
	defer db.Close()
	var n int64
	err = db.QueryRow(`SELECT COALESCE(MAX(rowid), 0) FROM superseded_receipts`).Scan(&n)
	return n, err
}
