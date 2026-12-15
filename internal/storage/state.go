package storage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/private"
)

// The restore metadata (PROTOCOL §11, with the auth revision of PROTOCOL §11.3):
// restore-state.json in the data directory, outside every backup and never rolled
// back. Every write goes to a temporary file that is synced, renamed into place,
// and the directory synced.

const stateName = "restore-state.json"

// Errors returned by Open and Restore.
var (
	ErrOtherServer    = errors.New("storage: this database belongs to another server")
	ErrKeysMismatch   = errors.New("storage: the receipt keys do not match")
	ErrStateDamaged   = errors.New("storage: restore-state.json is damaged")
	ErrRestoreRefused = errors.New("storage: restore refused")
	ErrKeysMissing    = errors.New("storage: the receipt keys are missing")
)

// errCrashed stops every later metadata write once a test hook has simulated a
// crash, as a dead process writes nothing more.
var errCrashed = errors.New("storage: simulated crash")

type restoreState struct {
	Version         int           `json:"version"`
	ServerID        string        `json:"server_id"`
	EpochHighWater  int64         `json:"epoch_high_water"`
	Incarnation     string        `json:"incarnation"`
	NextIncarnation string        `json:"next_incarnation,omitempty"`
	DBFile          *fileIdentity `json:"db_file,omitempty"`
	// Heads is every account's log head as last committed (PROTOCOL
	// §11.3), by account ID; nil in metadata written before heads were
	// recorded.
	Heads               map[string]logHead `json:"heads"`
	AuthRevision        int64              `json:"auth_revision"`
	PendingAuthRevision int64              `json:"pending_auth_revision,omitempty"`
	// AuthJournal lists the access removals by auth revision (PROTOCOL
	// §11.3), so a transition removes exactly the credentials a database
	// may have lost them for.
	AuthJournal    *authJournal     `json:"auth_journal,omitempty"`
	Restore        *restoreProgress `json:"restore,omitempty"`
	KeysExportedAt int64            `json:"keys_exported_at"`
}

// logHead is an account's log head as restore-state.json records it: a
// database that holds this commit (the same seq and digest) at this epoch or
// later lost nothing of the account (PROTOCOL §11.3).
type logHead struct {
	LogID  string `json:"log_id"`
	Epoch  int64  `json:"epoch"`
	Seq    int64  `json:"seq"`
	Digest string `json:"digest"` // lowercase hex
}

// authJournal is the access-removal journal (PROTOCOL §11.3). Every auth
// revision above From that removed access has its entries here, written in
// the same metadata write as the pending revision, before its transaction
// commits. Revisions at or below From are not covered.
type authJournal struct {
	From    int64       `json:"from"`
	Entries []authEntry `json:"entries"`
}

// authEntry is one access removal: every credential of the server (All),
// one credential (Hash), the credentials bound to an installation (Install,
// of Kind when set), or every credential of an account (Account alone).
// Cause names the change (PROTOCOL §17.15), Revoke marks an installation's
// revocation, and Ended lists the credentials it ended, so a transition that
// applies the entry records them as ended even where the restored database
// never held them (PROTOCOL §17.15).
type authEntry struct {
	Revision int64      `json:"revision"`
	All      bool       `json:"all,omitempty"`
	Account  string     `json:"account,omitempty"`
	Install  string     `json:"install,omitempty"`
	Kind     string     `json:"kind,omitempty"`
	Hash     string     `json:"hash,omitempty"` // lowercase hex
	Cause    string     `json:"cause,omitempty"`
	Revoke   bool       `json:"revoke,omitempty"`
	Ended    []endedRef `json:"ended,omitempty"`
}

// authJournalEntries bounds the journal: the oldest revisions go first, and
// From rises past them.
const authJournalEntries = 256

// restoreProgress is a restore procedure in progress (PROTOCOL §11.3). Everything a resumed
// run needs to reach the same result is fixed when the restore starts or when
// its step is recorded.
type restoreProgress struct {
	Step         string         `json:"step"`
	Backup       string         `json:"backup"`
	BackupSHA256 string         `json:"backup_sha256"` // the verified bytes; every staging checks its copy
	StartedAt    int64          `json:"started_at"`
	Incarnation  string         `json:"incarnation"`
	PreRestore   string         `json:"pre_restore"`
	Epoch        int64          `json:"epoch,omitempty"`
	AuthRevision int64          `json:"auth_revision,omitempty"`
	Report       *RestoreReport `json:"report,omitempty"`
	// NewMetadata: the restore made restore-state.json, so it knows no
	// access removal since the backup and every device signs in again.
	NewMetadata bool `json:"new_metadata,omitempty"`
	// Credentials is the transition's credential rule (credentialMode's
	// name, PROTOCOL §17.15) and Floor the credential floor it sets, fixed
	// with AuthRevision when the transition step is recorded.
	Credentials string `json:"credentials,omitempty"`
	Floor       int64  `json:"floor,omitempty"`
	// UndoReplace names, by account, the Replace library whose pre-replace
	// backup this restore undoes (its import ID; PROTOCOL §17.15).
	UndoReplace map[string]string `json:"undo_replace,omitempty"`
	// Folder: the backup is a folder (PROTOCOL §17.15), whose verified
	// manifest lists Libraries: each account's head, base and settled
	// state. A single-file backup from before protocol 2 has none.
	Folder    bool            `json:"folder,omitempty"`
	Libraries []BackupLibrary `json:"libraries,omitempty"`
}

// fileIdentity is the database file's identity (PROTOCOL §11.3): its inode
// and, where the filesystem records one, its birth time (nanoseconds since
// the epoch; 0 where unknown). The device number is kept as read, but never
// compared across starts: btrfs subvolumes, Docker's shared folders and
// other filesystems give the same file another device number after a reboot
// or remount. A restore-state.json written before the birth time has only
// the device and inode, and is compared by its inode.
type fileIdentity struct {
	Dev   uint64 `json:"dev"`
	Ino   uint64 `json:"ino"`
	Birth int64  `json:"birth,omitempty"`
}

// sameFile reports whether two identities, read at different starts, name the
// same file: the same inode, and the same birth time where both have one.
func (a fileIdentity) sameFile(b fileIdentity) bool {
	return a.Ino == b.Ino && (a.Birth == 0 || b.Birth == 0 || a.Birth == b.Birth)
}

func identityOf(path string) (fileIdentity, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return fileIdentity{}, err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return fileIdentity{}, fmt.Errorf("storage: no file identity for %s", path)
	}
	return fileIdentity{Dev: uint64(st.Dev), Ino: uint64(st.Ino), Birth: birthTime(path, st)}, nil
}

func (st *restoreState) clone() *restoreState {
	c := *st
	if st.DBFile != nil {
		id := *st.DBFile
		c.DBFile = &id
	}
	if st.Heads != nil {
		c.Heads = maps.Clone(st.Heads)
	}
	if st.AuthJournal != nil {
		j := authJournal{From: st.AuthJournal.From, Entries: slices.Clone(st.AuthJournal.Entries)}
		c.AuthJournal = &j
	}
	if st.Restore != nil {
		p := *st.Restore
		c.Restore = &p
	}
	return &c
}

// metaFile holds the metadata in memory and writes every change through to the
// file. Updates are serialized; a write that fails leaves the old value in
// memory.
type metaFile struct {
	dir     string
	hooks   *hooks
	mu      sync.Mutex
	st      *restoreState // nil while no file exists and none is being created
	crashed atomic.Bool
	// headsGen is the write transaction whose heads st.Heads holds
	// (Store.writeGen): an earlier one's, finishing later, never replaces
	// them.
	headsGen uint64
	// posted are the latest committed transaction's heads (post), which the
	// next heads write records: commits that land together share one
	// rewrite, the latest one's (PROTOCOL §17.15).
	postMu     sync.Mutex
	postedGen  uint64
	postedHead map[string]logHead
}

// post makes write transaction gen's heads, read just before its commit,
// the latest committed ones. Store.Write posts them before it releases the
// writer, so a write transaction always finds every earlier commit's heads
// posted.
func (m *metaFile) post(gen uint64, heads map[string]logHead) {
	m.postMu.Lock()
	defer m.postMu.Unlock()
	if gen > m.postedGen {
		m.postedGen, m.postedHead = gen, heads
	}
}

// loadMeta reads restore-state.json (nil state when missing) and removes
// temporaries of interrupted writes.
func loadMeta(dir string, h *hooks) (*metaFile, error) {
	private.RemoveStaleTemps(dir, stateName, receiptKeysName, keysSecretName, credentialKeyName)
	m := &metaFile{dir: dir, hooks: h}
	data, err := private.ReadFile(filepath.Join(dir, stateName))
	if errors.Is(err, os.ErrNotExist) {
		return m, nil
	}
	if err != nil {
		return nil, err
	}
	var st restoreState
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&st); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrStateDamaged, err)
	}
	if st.Version != 1 || st.ServerID == "" {
		return nil, fmt.Errorf("%w: version %d, server %q", ErrStateDamaged, st.Version, st.ServerID)
	}
	m.st = &st
	return m, nil
}

// state returns a copy of the current metadata (nil if none).
func (m *metaFile) state() *restoreState {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.st == nil {
		return nil
	}
	return m.st.clone()
}

// update applies fn to a copy of the metadata (a fresh version 1 record when
// none exists), writes it durably and then makes it current. phase names the
// write for test hooks.
func (m *metaFile) update(phase string, fn func(st *restoreState)) error {
	return m.updateIf(phase, func(st *restoreState) bool { fn(st); return true })
}

// updateIf is update for a change that may turn out unnecessary: nothing is
// written when fn returns false.
func (m *metaFile) updateIf(phase string, fn func(st *restoreState) bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.updateHeadsLocked(phase, 0, nil, fn)
}

// updateHeads is updateIf that also records the latest posted heads, unless
// they are recorded already; fn (which may be nil) changes them after, so an
// account it forgets stays forgotten. A write whose transaction's heads a
// later write already recorded writes nothing more, unless fn changes
// something.
func (m *metaFile) updateHeads(phase string, fn func(st *restoreState) bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.postMu.Lock()
	gen, heads := m.postedGen, m.postedHead
	m.postMu.Unlock()
	return m.updateHeadsLocked(phase, gen, heads, fn)
}

// updateHeadsLocked is updateHeads with m.mu held.
func (m *metaFile) updateHeadsLocked(phase string, gen uint64, heads map[string]logHead, fn func(st *restoreState) bool) error {
	next := &restoreState{Version: 1}
	if m.st != nil {
		next = m.st.clone()
	}
	newer := heads != nil && gen > m.headsGen
	changed := false
	if newer && !maps.Equal(next.Heads, heads) {
		next.Heads, changed = maps.Clone(heads), true
	}
	if fn != nil && fn(next) {
		changed = true
	}
	if !changed {
		if newer && m.st != nil {
			m.headsGen = gen
		}
		return nil
	}
	if next.ServerID == "" {
		return fmt.Errorf("storage: restore metadata without a server ID")
	}
	if err := m.write(phase, next); err != nil {
		return err
	}
	m.st = next
	if newer {
		m.headsGen = gen
	}
	return nil
}

func (m *metaFile) write(phase string, st *restoreState) error {
	if m.crashed.Load() {
		return errCrashed
	}
	if err := m.fault(m.hooks.beforeStateWrite, phase); err != nil {
		return err
	}
	data, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	if err := private.WriteFile(filepath.Join(m.dir, stateName), append(data, '\n')); err != nil {
		return fmt.Errorf("storage: writing %s: %w", stateName, err)
	}
	return m.fault(m.hooks.afterStateWrite, phase)
}

// fault runs a test hook; an error from it is a simulated crash.
func (m *metaFile) fault(h func(string) error, phase string) error {
	if h == nil {
		return nil
	}
	if err := h(phase); err != nil {
		m.crashed.Store(true)
		return fmt.Errorf("%w at %s: %w", errCrashed, phase, err)
	}
	return nil
}

// ---- database-side values in server_meta

const (
	metaIncarnation  = "incarnation"
	metaRestoreFlag  = "restore_metadata"
	metaAuthRevision = "auth_revision"
	metaBackup       = "backup"
)

type execQuerier interface {
	rowQuerier
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func getMeta(ctx context.Context, q rowQuerier, key string) (string, bool, error) {
	var v string
	err := q.QueryRowContext(ctx, "SELECT value FROM server_meta WHERE key = ?", key).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	return v, err == nil, err
}

func setMeta(ctx context.Context, q execQuerier, key, value string) error {
	_, err := q.ExecContext(ctx, "INSERT INTO server_meta (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value", key, value)
	return err
}

// dbFacts are what startup and the transition read from a database.
type dbFacts struct {
	serverID     string
	incarnation  string
	flag         bool // restore_metadata: the metadata file has existed
	marker       bool // a backup marker (PROTOCOL §11.3)
	authRevision int64
	maxEpoch     int64
}

func readDBFacts(ctx context.Context, q rowQuerier) (dbFacts, error) {
	var f dbFacts
	var err error
	if f.serverID, _, err = getMeta(ctx, q, "server_id"); err != nil {
		return f, err
	}
	if f.incarnation, _, err = getMeta(ctx, q, metaIncarnation); err != nil {
		return f, err
	}
	flag, _, err := getMeta(ctx, q, metaRestoreFlag)
	if err != nil {
		return f, err
	}
	f.flag = flag == "1"
	if _, f.marker, err = getMeta(ctx, q, metaBackup); err != nil {
		return f, err
	}
	if v, ok, err := getMeta(ctx, q, metaAuthRevision); err != nil {
		return f, err
	} else if ok {
		if f.authRevision, err = strconv.ParseInt(v, 10, 64); err != nil {
			return f, fmt.Errorf("%w: auth revision %q", ErrIntegrity, v)
		}
	}
	err = q.QueryRowContext(ctx, `SELECT MAX((SELECT COALESCE(MAX(epoch), 0) FROM account_logs), (SELECT COALESCE(MAX(epoch), 0) FROM log_commits))`).
		Scan(&f.maxEpoch)
	return f, err
}
