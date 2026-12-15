package storage

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/private"
)

// Backup folders (PROTOCOL §17.15). A backup is a folder: the main file
// (main.db.gz) and each library's replay base (base-<account>-<log>.db.gz),
// each written and signed as PROTOCOL §11.2's version 2 backup, and
// manifest.json, which lists every account's head, its base and whether its
// library was settled, and binds the files by size and SHA-256 under the
// backup MAC key. The main file and the bases are copied while no base
// advance can commit (Store.HoldBasePair), so every base is at the position
// the copied main file records for it. A backup from before protocol 2 is
// one file, and still restores.

const (
	backupMainName     = "main.db.gz"
	backupManifestName = "manifest.json"
	manifestFormat     = "nottennapod-backup-manifest"
	manifestMACLabel   = "nottennapod-backup-manifest\x00"
)

// Backup kinds (the manifest's kind).
const (
	BackupDaily           = "daily"
	BackupOnDemand        = "on_demand"
	BackupAnchor          = "anchor"
	BackupPreReplace      = "pre_replace"
	BackupFirstCompaction = "first_compaction"
)

// BackupFile is a file of a backup folder.
type BackupFile struct {
	File   string `json:"file"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// BackupLibrary is an account's entry in a backup's manifest: its head in
// the backup's read transaction, its base (none: a library without a base,
// restored with every body) and whether its library was settled.
type BackupLibrary struct {
	AccountID    string      `json:"account_id"`
	LogID        string      `json:"log_id"`
	Epoch        int64       `json:"epoch"`
	HeadSeq      int64       `json:"head_seq"`
	HeadDigest   string      `json:"head_digest"`
	BasePosition *[2]int64   `json:"base_position"`
	Base         *BackupFile `json:"base"`
	Settled      bool        `json:"settled"`
}

// Head is the library's head in receipt order, (epoch, head_seq).
func (l BackupLibrary) Head() Revision { return Revision{Epoch: l.Epoch, Seq: l.HeadSeq} }

// BaseAt is the library's base position (false: no base).
func (l BackupLibrary) BaseAt() (Revision, bool) {
	if l.BasePosition == nil {
		return Revision{}, false
	}
	return Revision{Epoch: l.BasePosition[0], Seq: l.BasePosition[1]}, true
}

// Manifest is a backup folder's manifest.json.
type Manifest struct {
	Format    string          `json:"format"`
	Version   int             `json:"version"`
	ServerID  string          `json:"server_id"`
	KeyID     string          `json:"key_id"`
	Kind      string          `json:"kind"`
	CreatedAt int64           `json:"created_at"`
	Main      BackupFile      `json:"main"`
	Libraries []BackupLibrary `json:"libraries"`
	MAC       string          `json:"mac"`
}

// value is the manifest as JSON values, without its MAC.
func (m Manifest) value() map[string]any {
	libs := make([]any, 0, len(m.Libraries))
	file := func(f *BackupFile) any {
		if f == nil {
			return nil
		}
		return map[string]any{"file": f.File, "size": f.Size, "sha256": f.SHA256}
	}
	for _, l := range m.Libraries {
		var pos any
		if l.BasePosition != nil {
			pos = []any{l.BasePosition[0], l.BasePosition[1]}
		}
		libs = append(libs, map[string]any{"account_id": l.AccountID, "log_id": l.LogID, "epoch": l.Epoch, "head_seq": l.HeadSeq,
			"head_digest": l.HeadDigest, "base_position": pos, "base": file(l.Base), "settled": l.Settled})
	}
	return map[string]any{"format": m.Format, "version": int64(m.Version), "server_id": m.ServerID, "key_id": m.KeyID, "kind": m.Kind,
		"created_at": m.CreatedAt, "main": file(&m.Main), "libraries": libs}
}

// mac is the manifest's MAC under the receipt key's backup MAC key.
func (m Manifest) mac(receiptKey []byte) ([]byte, error) {
	body, err := contract.Canonical(m.value())
	if err != nil {
		return nil, err
	}
	h := hmac.New(sha256.New, backupMACKey(receiptKey))
	h.Write([]byte(manifestMACLabel))
	h.Write(body)
	return h.Sum(nil), nil
}

// encode is manifest.json's bytes, signed with key.
func (m Manifest) encode(key ReceiptKey) ([]byte, error) {
	m.KeyID = key.ID
	mac, err := m.mac(key.Secret)
	if err != nil {
		return nil, err
	}
	v := m.value()
	v["key_id"] = key.ID
	v["mac"] = base64.StdEncoding.EncodeToString(mac)
	return json.MarshalIndent(v, "", "  ")
}

// errNotFolder: the path is not a backup folder.
var errNotFolder = errors.New("not a backup folder")

// IsBackupFolder reports whether path is a backup folder (a directory
// holding manifest.json).
func IsBackupFolder(path string) bool {
	fi, err := os.Stat(filepath.Join(path, backupManifestName))
	return err == nil && fi.Mode().IsRegular()
}

// BackupMainFile is the file holding a backup's main database: a folder's
// main.db.gz, or a single-file backup itself.
func BackupMainFile(path string) string {
	if fi, err := os.Stat(path); err == nil && fi.IsDir() {
		return filepath.Join(path, backupMainName)
	}
	return path
}

// ReadManifest reads and verifies a backup folder's manifest with the given
// receipt keys: its form, its server and its MAC. It reads none of the
// folder's other files.
func ReadManifest(folder, serverID string, keyByID map[string][]byte) (Manifest, error) {
	data, err := private.ReadFile(filepath.Join(folder, backupManifestName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Manifest{}, errNotFolder
		}
		return Manifest{}, err
	}
	var m Manifest
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return Manifest{}, fmt.Errorf("the backup's manifest is damaged: %v", err)
	}
	if m.Format != manifestFormat || m.Version != 1 {
		return Manifest{}, errors.New("the backup's manifest is not one this server reads")
	}
	if m.ServerID != serverID {
		return Manifest{}, fmt.Errorf("the backup belongs to server %s, not %s", m.ServerID, serverID)
	}
	key, ok := keyByID[m.KeyID]
	if !ok {
		return Manifest{}, fmt.Errorf("the backup is signed with receipt key %s, which the key bundle does not hold", m.KeyID)
	}
	want, err := base64.StdEncoding.Strict().DecodeString(m.MAC)
	if err != nil {
		return Manifest{}, errors.New("the backup's manifest MAC is damaged")
	}
	got, err := m.mac(key)
	if err != nil {
		return Manifest{}, err
	}
	if !hmac.Equal(got, want) {
		return Manifest{}, errors.New("the backup's manifest has been changed since it was made: its MAC does not verify")
	}
	if err := m.checkFiles(); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

// checkFiles checks the manifest's form: a known kind, and exactly the
// files a backup folder holds: main.db.gz and one base file per library
// with a base, each named for its library, with its position.
func (m Manifest) checkFiles() error {
	switch m.Kind {
	case BackupDaily, BackupOnDemand, BackupAnchor, BackupPreReplace, BackupFirstCompaction:
	default:
		return fmt.Errorf("the backup's manifest names an unknown kind %q", m.Kind)
	}
	if m.Main.File != backupMainName {
		return errors.New("the backup's manifest names another main file")
	}
	for i, l := range m.Libraries {
		if i > 0 && m.Libraries[i-1].AccountID >= l.AccountID {
			return errors.New("the backup's manifest lists its libraries out of order")
		}
		if (l.Base == nil) != (l.BasePosition == nil) {
			return errors.New("the backup's manifest lists a base without its position, or a position without its base")
		}
		if l.Base != nil && l.Base.File != baseBackupName(l.AccountID, l.LogID) {
			return fmt.Errorf("the backup's manifest names the base of %s as %q", l.AccountID, l.Base.File)
		}
		if l.Base == nil && l.Settled {
			return errors.New("the backup's manifest lists a library without a base as settled")
		}
	}
	return nil
}

// baseBackupName is a library's base file in a backup folder.
func baseBackupName(accountID, logID string) string {
	return "base-" + accountID + "-" + logID + ".db.gz"
}

// files lists the folder's files the manifest binds.
func (m Manifest) files() []BackupFile {
	out := []BackupFile{m.Main}
	for _, l := range m.Libraries {
		if l.Base != nil {
			out = append(out, *l.Base)
		}
	}
	return out
}

// Library returns the manifest's entry for an account.
func (m Manifest) Library(accountID string) (BackupLibrary, bool) {
	for _, l := range m.Libraries {
		if l.AccountID == accountID {
			return l, true
		}
	}
	return BackupLibrary{}, false
}

// ---- writing a folder

// copyPair copies the live main file into main (one read snapshot) and the
// base file of every library that copy records a base for into dir, while
// no base advance can commit, so each base is at the position the copy
// records. It returns the base copies by account.
func (s *Store) copyPair(ctx context.Context, main, dir string) (map[string]string, error) {
	s.pairMu.RLock()
	defer s.pairMu.RUnlock()
	if err := s.copyInto(ctx, main); err != nil {
		return nil, err
	}
	db, err := openReadOnly(main)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	recorded, err := recordedBases(ctx, db)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for account, logID := range recorded {
		src := s.BasePath(account, logID)
		dst := filepath.Join(dir, "base-"+account+".raw")
		if err := vacuumInto(ctx, src, dst); err != nil {
			return nil, fmt.Errorf("storage: copying the replay base of %s: %w", account, err)
		}
		out[account] = dst
	}
	return out, nil
}

// recordedBases is the library whose base a database records, by account:
// only a base of the account's current library counts.
func recordedBases(ctx context.Context, q rowQuerier) (map[string]string, error) {
	if ok, err := hasTable(ctx, q, "base_position"); err != nil || !ok {
		return map[string]string{}, err
	}
	rows, err := q.QueryContext(ctx, `SELECT p.account_id, p.log_id FROM base_position p JOIN account_logs a ON a.account_id = p.account_id AND a.log_id = p.log_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var account, logID string
		if err := rows.Scan(&account, &logID); err != nil {
			return nil, err
		}
		out[account] = logID
	}
	return out, rows.Err()
}

// vacuumInto copies one read snapshot of the database at src into dst, a
// self-contained rollback-journal file. src must exist: a missing file is
// never created.
func vacuumInto(ctx context.Context, src, dst string) error {
	if fi, err := os.Stat(src); err != nil {
		return err
	} else if !fi.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file", filepath.Base(src))
	}
	db, err := sql.Open("sqlite", "file:"+src+"?"+url.Values{"mode": {"rw"}, "_pragma": {"busy_timeout(5000)", "trusted_schema(0)"}}.Encode())
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, "VACUUM INTO ?", dst); err != nil {
		return err
	}
	return selfContained(ctx, dst)
}

// librariesOf reads every account's manifest entry from a backup's copy of
// the main file (so they are the backup's read transaction's), without the
// base files' entries. It reads the copy as it is: it is neither migrated
// nor changed.
func librariesOf(ctx context.Context, path string) ([]BackupLibrary, error) {
	db, err := openReadOnly(path)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	w := &WriteTx{ctx: ctx, tx: tx, store: &Store{}, accounts: map[string]*AccountTx{}}
	heads, err := readHeads(ctx, tx)
	if err != nil {
		return nil, err
	}
	withBases, err := hasTable(ctx, tx, "base_position")
	if err != nil {
		return nil, err
	}
	var out []BackupLibrary
	for id, h := range heads {
		lib := BackupLibrary{AccountID: id, LogID: h.LogID, Epoch: h.Epoch, HeadSeq: h.Seq, HeadDigest: h.Digest}
		if withBases {
			acct := w.Account(id)
			if b, ok, err := acct.BaseState(); err != nil {
				return nil, err
			} else if ok && b.LogID == h.LogID {
				lib.BasePosition = &[2]int64{b.At.Epoch, b.At.Seq}
				if lib.Settled, err = acct.settledAt(b); err != nil {
					return nil, err
				}
			}
		}
		out = append(out, lib)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].AccountID < out[j].AccountID })
	return out, nil
}

// settledAt reports whether the account's library, with its base b, is
// settled (PROTOCOL §17.15): no recovery of it open and no derivation
// pending or running; the base's waiting list, read set and consumed marks
// empty; no derivation published after the base's F; nothing joined
// anyway. Its main file at its head is then an exact replay checkpoint.
func (a *AccountTx) settledAt(b BaseState) (bool, error) {
	if why, err := a.BaseFrozen(); err != nil || why != "" {
		return false, err
	}
	if len(b.Waiting) > 0 || len(b.Reads) > 0 || len(b.Consumed) > 0 {
		return false, nil
	}
	if at, ok, err := a.LastDerivation(); err != nil || ok && at.After(b.At) {
		return false, err
	}
	h, err := a.heldBack()
	return h.Empty(), err
}

// sealFile compresses and signs the database at raw into a new file of dir
// named name (PROTOCOL §11.2's version 2 backup), reads it back as a
// restore reads it (the trailer, the MAC with key, the decoder) and
// returns the file's entry. space is asked before each 32 MiB written.
func sealFile(ctx context.Context, raw, dir, name, serverID string, key ReceiptKey, space func(int64) error,
	fault func(string) error) (BackupFile, error) {
	in, err := os.Open(raw)
	if err != nil {
		return BackupFile{}, err
	}
	defer in.Close()
	fi, err := in.Stat()
	if err != nil {
		return BackupFile{}, err
	}
	out, err := private.OpenFile(filepath.Join(dir, name), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return BackupFile{}, fmt.Errorf("storage: creating backup file: %w", err)
	}
	defer out.Close()
	t, err := compressBackup(ctx, io.NewSectionReader(in, 0, fi.Size()), out, space)
	if err != nil {
		return BackupFile{}, fmt.Errorf("storage: compressing the backup: %w", err)
	}
	if err := fault("compressed"); err != nil {
		return BackupFile{}, err
	}
	if t, err = signBackupV2(ctx, out, t, serverID, key); err != nil {
		return BackupFile{}, err
	}
	if err := out.Sync(); err != nil {
		return BackupFile{}, fmt.Errorf("storage: making backup durable: %w", err)
	}
	if err := fault("signed"); err != nil {
		return BackupFile{}, err
	}
	// Read back as a restore reads it.
	ofi, err := out.Stat()
	if err != nil {
		return BackupFile{}, err
	}
	back, err := readTrailerV2(out, ofi.Size())
	if err == nil && (back.DatabaseSHA256 != t.DatabaseSHA256 || back.DatabaseSize != fi.Size()) {
		err = errors.New("the trailer does not describe the copy")
	}
	var a authentic
	if err == nil {
		a, err = authenticate(ctx, out, back, map[string][]byte{key.ID: key.Secret}, serverID)
	}
	if err == nil {
		err = decompress(ctx, a, io.Discard, nil)
	}
	if err != nil {
		return BackupFile{}, fmt.Errorf("storage: the compressed backup does not read back: %w", err)
	}
	h := sha256.New()
	if _, err := io.Copy(h, io.NewSectionReader(out, 0, ofi.Size())); err != nil {
		return BackupFile{}, err
	}
	return BackupFile{File: name, Size: ofi.Size(), SHA256: hex.EncodeToString(h.Sum(nil))}, nil
}

// ---- reading a folder

// verifyFolderFiles checks every file the manifest binds in folder (the
// main file too when withMain), as decodeFolderFile does, each base's own
// position against its entry; only the files the manifest names may be
// there. It returns each base's decoded size, as its verified trailer
// signs it.
func verifyFolderFiles(ctx context.Context, folder, work, prefix string, m Manifest, keyByID map[string][]byte, space func(int64) error,
	withMain bool) ([]int64, error) {
	entries, err := os.ReadDir(folder)
	if err != nil {
		return nil, err
	}
	named := map[string]bool{backupManifestName: true}
	for _, f := range m.files() {
		named[f.File] = true
	}
	for _, e := range entries {
		if !named[e.Name()] {
			return nil, fmt.Errorf("the backup folder holds %s, which its manifest does not name", e.Name())
		}
	}
	var decoded []int64
	check := func(f BackupFile, lib *BackupLibrary) error {
		out, err := os.CreateTemp(work, prefix+"verify-*.db")
		if err != nil {
			return err
		}
		defer os.Remove(out.Name())
		size, err := decodeFolderFile(ctx, folder, work, prefix, f, m.ServerID, keyByID, space, out)
		if lib != nil {
			decoded = append(decoded, size)
		}
		if cerr := out.Close(); err == nil {
			err = cerr
		}
		if err == nil && lib != nil {
			err = checkBaseCopy(ctx, out.Name(), *lib)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", f.File, err)
		}
		return nil
	}
	if withMain {
		if err := check(m.Main, nil); err != nil {
			return nil, err
		}
	}
	for i := range m.Libraries {
		if l := &m.Libraries[i]; l.Base != nil {
			if err := check(*l.Base, l); err != nil {
				return nil, err
			}
		}
	}
	return decoded, nil
}

// decodeFolderFile checks one file of a backup folder against its manifest
// entry through an exclusive copy made in work (its size and SHA-256, then
// the copy's trailer and MAC) and only then decodes its database into out,
// returning the decoded size the trailer signs. space is asked before each
// 32 MiB written.
func decodeFolderFile(ctx context.Context, folder, work, prefix string, f BackupFile, serverID string, keyByID map[string][]byte,
	space func(int64) error, out io.Writer) (int64, error) {
	src, err := os.Open(filepath.Join(folder, f.File))
	if err != nil {
		return 0, fmt.Errorf("cannot read it: %v", err)
	}
	defer src.Close()
	if fi, err := src.Stat(); err != nil || !fi.Mode().IsRegular() || fi.Size() != f.Size {
		return 0, errors.New("it is not the file the manifest names")
	}
	c, sum, err := copyExclusive(ctx, src, work, prefix+"verify-*", space)
	if errors.Is(err, errTooLong) {
		return 0, errors.New("it changed while it was being read")
	} else if err != nil {
		return 0, err
	}
	defer os.Remove(c.Name())
	defer c.Close()
	if sum != f.SHA256 {
		return 0, errors.New("it is not the file the manifest names")
	}
	t, err := readTrailerV2(c, f.Size)
	if err != nil {
		return 0, err
	}
	a, err := authenticate(ctx, c, t, keyByID, serverID)
	if err != nil {
		return 0, err
	}
	return t.DatabaseSize, decompress(ctx, a, out, space)
}

// checkBaseCopy checks that a base file's own position is its manifest
// entry's: the same library at the same position.
func checkBaseCopy(ctx context.Context, path string, lib BackupLibrary) error {
	db, err := openReadOnly(path)
	if err != nil {
		return err
	}
	defer db.Close()
	var logID string
	var at Revision
	err = db.QueryRowContext(ctx, `SELECT log_id, epoch, seq FROM base_position WHERE account_id = ?`, lib.AccountID).Scan(&logID, &at.Epoch, &at.Seq)
	if errors.Is(err, sql.ErrNoRows) {
		return errors.New("the base file records no base for its library")
	} else if err != nil {
		return err
	}
	if want, ok := lib.BaseAt(); logID != lib.LogID || !ok || at != want {
		return fmt.Errorf("the base file is at %v of %s, its manifest says %v of %s", at, logID, lib.BasePosition, lib.LogID)
	}
	return nil
}

// checkPairCopies checks the backup's copies before they are sealed: each
// base copy's own state is the base the main copy records for it (library,
// namespace, position and digest).
func checkPairCopies(ctx context.Context, main string, bases map[string]string) error {
	db, err := openReadOnly(main)
	if err != nil {
		return err
	}
	defer db.Close()
	for account, path := range bases {
		var want, got [4]any
		q := `SELECT log_id, namespace, epoch || ':' || seq, hex(digest) FROM base_position WHERE account_id = ?`
		if err := db.QueryRowContext(ctx, q, account).Scan(&want[0], &want[1], &want[2], &want[3]); err != nil {
			return err
		}
		b, err := openReadOnly(path)
		if err != nil {
			return err
		}
		err = b.QueryRowContext(ctx, q, account).Scan(&got[0], &got[1], &got[2], &got[3])
		b.Close()
		if err != nil {
			return fmt.Errorf("storage: the replay base of %s records no base: %w", account, err)
		}
		if fmt.Sprint(want) != fmt.Sprint(got) {
			return fmt.Errorf("storage: the replay base of %s is at %v, the main file records %v", account, got, want)
		}
	}
	return nil
}

// folderSize is the bytes of a backup folder's files.
func folderSize(dir string) int64 {
	var n int64
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if fi, err := e.Info(); err == nil && fi.Mode().IsRegular() {
			n += fi.Size()
		}
	}
	return n
}

// HoldBasePair keeps backups from copying the main file and the replay
// bases until the returned function is called: a base advance holds it from
// its base file's commit to the main file's record of the new position, so
// a backup taken meanwhile waits and records a matching pair.
func (s *Store) HoldBasePair() func() {
	root := s
	if s.archiveStore != nil {
		root = s.archiveStore
	}
	root.pairMu.Lock()
	return root.pairMu.Unlock
}

// BackupManifests reads the manifests of the backup folders directly in
// each of dirs whose manifest verifies with this server's keys (a retained
// backup is verified before it is published). Single-file backups from
// before protocol 2 record no heads and are skipped.
func (s *Store) BackupManifests(ctx context.Context, dirs ...string) []Manifest {
	serverID, err := s.ServerID(ctx)
	if err != nil {
		return nil
	}
	keyByID := map[string][]byte{}
	for _, k := range s.receiptKeys {
		keyByID[k.ID] = k.Secret
	}
	var out []Manifest
	for _, dir := range dirs {
		entries, _ := os.ReadDir(dir)
		for _, e := range entries {
			if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
				continue
			}
			if m, err := ReadManifest(filepath.Join(dir, e.Name()), serverID, keyByID); err == nil {
				out = append(out, m)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt < out[j].CreatedAt })
	return out
}
