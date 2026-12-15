package importer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/backupsched"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/importer/androiddb"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/ops"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/private"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// Runner runs library imports (PROTOCOL §11.5). A file arrives in chunks under <Dir>/<id>.upload/;
// once verified it is assembled as <Dir>/<id>.file and staged in a private database under
// <Dir>/<id>.staging/, built against the account's own log and applied with the live server's
// keys; publication copies the staged library into the live store in one transaction. Every step
// is durable before the next, so a crash resumes or returns the same import.
type Runner struct {
	Store   *storage.Store
	Service *protocol.Service // the live service: its registry, secrets box and clock
	Dir     string
	// OpenStaging opens or creates a staging store in dir that signs with the
	// live server's receipt keys (storage.OpenStaging).
	OpenStaging func(ctx context.Context, dir string) (*storage.Store, error)
	Log         *slog.Logger
	// RetryWait is the pause before an import retries after a storage or
	// disk error (default a minute).
	RetryWait time.Duration
	// FreeBytes reports the free space of the file system holding dir
	// (default storage.FreeBytes).
	FreeBytes func(dir string) (int64, error)
	// Limit bounds one try of an import: reading, planning, staging and
	// publication (default ProcessLimit).
	Limit time.Duration
	// SweepEvery is how often the files of imports no longer live (deleted
	// or finished) that are still there are removed again (default
	// SweepInterval).
	SweepEvery time.Duration
	// Cohort lists the podcasts the server's refresh fetches in an account of
	// a store (refresh.Cohort); a published import counts the first refresh of
	// those of its staged library. Nil: no refresh progress is reported.
	Cohort func(ctx context.Context, store *storage.Store, accountID string) ([]string, error)
	// Now is the clock of the first refresh's report (default the store's).
	Now func() time.Time
	// Anchor, when set, is called after every publication: the server takes
	// an anchor backup (PROTOCOL §17.15).
	Anchor func()
	// BackupDir is where a replace's pre-replace backup is written (default
	// backupsched.DefaultDir of the store's data directory).
	BackupDir string

	mu        sync.Mutex
	running   map[string]*work                // processing imports
	discarded map[string]bool                 // imports of deleted accounts (Discard)
	pending   map[string][]string             // per import: its files the last removal could not remove
	locks     map[string]*sync.Mutex          // per import: chunks, assembly and status changes
	phases    map[string]*Phase               // processing imports' steps (progress.go)
	cohorts   map[string]*cohort              // by account: a published import's first refresh (progress.go)
	onPhase   func(importID string, p *Phase) // tests: each step recorded (under mu)
	// afterPublish (tests) runs right after a publication commits.
	afterPublish func(accountID, importID string)
	turn         chan struct{} // one import processes at a time on the server
	ctx          context.Context
	cancel       context.CancelFunc
	wg           sync.WaitGroup // import work
	sweeping     sync.WaitGroup // the periodic sweep
}

// StagingOpener opens staging databases that carry the live server's identity
// and sign with its receipt keys (storage.OpenStaging), so a published
// import's decisions verify on the live server.
func StagingOpener(live *storage.Store) func(context.Context, string) (*storage.Store, error) {
	return func(ctx context.Context, dir string) (*storage.Store, error) {
		id, err := live.ServerID(ctx)
		if err != nil {
			return nil, err
		}
		keys, err := live.ReceiptKeys(ctx)
		if err != nil {
			return nil, err
		}
		return storage.OpenStaging(ctx, dir, id, keys, storage.WithClock(live.Now))
	}
}

// Limits.
const (
	MaxChunk     = 4 << 20          // a chunk's bytes: the request bound (cp4)
	MaxFile      = 2 << 30          // a whole file
	ProcessLimit = 30 * time.Minute // one try: reading, planning, staging and publication
	// MaxAttempts bounds an import's tries, counted across restarts: a try
	// that a stop interrupts does not count.
	MaxAttempts = 3
	// SweepInterval is the default of Runner.SweepEvery.
	SweepInterval = 10 * time.Minute
)

// work is a processing import's goroutine: its cancel, and done closed when
// it has ended.
type work struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// Authorize re-validates the caller inside a write transaction (PROTOCOL §5: a revocation or a
// disabled account landing meanwhile wins).
type Authorize func(tx *storage.WriteTx) error

// lock serializes an import's chunks, assembly and status changes.
func (r *Runner) lock(importID string) func() {
	r.mu.Lock()
	if r.locks == nil {
		r.locks = map[string]*sync.Mutex{}
	}
	m := r.locks[importID]
	if m == nil {
		m = &sync.Mutex{}
		r.locks[importID] = m
	}
	r.mu.Unlock()
	m.Lock()
	return m.Unlock
}

// Errors a caller maps to responses.
var (
	ErrNotFound     = errors.New("importer: no such import")
	ErrBadRequest   = errors.New("importer: invalid import request")
	ErrNotUploading = errors.New("importer: the import no longer accepts chunks")
	ErrMismatch     = errors.New("importer: the uploaded file does not match its size and fingerprint")
	ErrTooLarge     = errors.New("importer: the parts are larger than the file's size")
	ErrNoSpace      = errors.New("importer: not enough free space on the server")
	// ErrNotConfirmed is a replace finished without its account's username
	// (PROTOCOL §17.16).
	ErrNotConfirmed = errors.New("importer: the replace is not confirmed with the account's username")
)

var fingerprintForm = regexp.MustCompile(`^[0-9a-f]{64}$`)

// Start resumes unfinished imports and makes the runner accept new ones.
// Imports of another restore epoch, or whose files are gone, fail and release
// their accounts (PROTOCOL §11.5); files of no live import are deleted.
func (r *Runner) Start(ctx context.Context) error {
	if r.Log == nil {
		r.Log = slog.Default()
	}
	r.mu.Lock()
	r.running = map[string]*work{}
	// Progress is counted in memory: a start knows none (a processing
	// import's step returns with its work; a first refresh's counts are
	// unavailable, never rebuilt).
	r.phases, r.cohorts = map[string]*Phase{}, map[string]*cohort{}
	r.turn = make(chan struct{}, 1)
	r.ctx, r.cancel = context.WithCancel(context.Background())
	r.mu.Unlock()
	if err := private.RealDir(r.Dir); err != nil {
		return err
	}
	unfinished, err := r.Store.UnfinishedImports(ctx)
	if err != nil {
		return err
	}
	live := map[string]bool{}
	var processing []storage.Import
	for _, im := range unfinished {
		epoch, err := r.epoch(ctx, im.AccountID)
		if err != nil {
			return err
		}
		switch {
		case epoch != im.Epoch:
			err = r.fail(ctx, im, "interrupted_by_restore")
		case im.Status == "uploading" && !exists(r.uploadDir(im.ImportID)):
			err = r.fail(ctx, im, "interrupted")
		case im.Status == "processing" && !exists(r.filePath(im.ImportID)):
			err = r.fail(ctx, im, "interrupted")
		default:
			live[im.ImportID] = true
			if im.Status == "processing" {
				processing = append(processing, im)
			}
		}
		if err != nil {
			return err
		}
	}
	// Files of no live import go (deleted accounts' imports, crashes), and
	// temporaries of every import, before any work resumes.
	if err := r.removeOrphans(live, true); err != nil {
		return err
	}
	for _, im := range processing {
		r.launch(im.AccountID, im.ImportID)
	}
	every := r.SweepEvery
	if every <= 0 {
		every = SweepInterval
	}
	r.mu.Lock()
	ctx2 := r.ctx
	r.sweeping.Add(1)
	r.mu.Unlock()
	go func() {
		defer r.sweeping.Done()
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-ctx2.Done():
				return
			case <-t.C:
				r.evictRefresh()
				if err := r.sweep(ctx2); err != nil && ctx2.Err() == nil {
					r.logger().Error("import: cannot sweep the import files", "error", logged(err))
				}
			}
		}
	}()
	return nil
}

// sweep removes the files of imports no longer live: those of deleted accounts
// and leftovers of finished imports a removal could not remove. The directory
// is listed before the live imports are read: a file exists only after its
// import's row (Reserve), so a file listed of an import not live then is no
// longer needed.
func (r *Runner) sweep(ctx context.Context) error {
	entries, err := os.ReadDir(r.Dir)
	if err != nil {
		return err
	}
	unfinished, err := r.Store.UnfinishedImports(ctx)
	if err != nil {
		return err
	}
	live := map[string]bool{}
	for _, im := range unfinished {
		live[im.ImportID] = true
	}
	return r.removeOrphansOf(entries, live, false)
}

// removeOrphans removes the files of every import not in live, and at
// startup the temporaries of every import too.
func (r *Runner) removeOrphans(live map[string]bool, startup bool) error {
	entries, err := os.ReadDir(r.Dir)
	if err != nil {
		return err
	}
	return r.removeOrphansOf(entries, live, startup)
}

func (r *Runner) removeOrphansOf(entries []os.DirEntry, live map[string]bool, startup bool) error {
	orphans := map[string]bool{}
	var ids []string
	for _, e := range entries {
		name := e.Name()
		temporary := strings.HasPrefix(name, ".")
		id, _, _ := strings.Cut(strings.TrimPrefix(name, "."), ".")
		switch {
		case !live[id]:
			if !orphans[id] {
				orphans[id] = true
				ids = append(ids, id)
			}
		case startup && temporary:
			if err := os.RemoveAll(filepath.Join(r.Dir, name)); err != nil {
				r.logger().Error("import: cannot remove an import's file", "import", id, "path", filepath.Join(r.Dir, name), "error", err)
			}
		}
	}
	sort.Strings(ids)
	for _, id := range ids {
		r.cleanup(id)
	}
	// The runner's own record of what is pending is what this pass found.
	r.mu.Lock()
	for id := range r.pending {
		if !orphans[id] && !live[id] {
			delete(r.pending, id)
		}
	}
	r.mu.Unlock()
	return nil
}

// Stop cancels running imports and waits for them; they resume at the next
// Start.
func (r *Runner) Stop() {
	r.mu.Lock()
	cancel := r.cancel
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	r.wg.Wait()
	r.sweeping.Wait()
}

// Reserve claims the account for an import of this file, or returns the
// account's import of the same file (PROTOCOL §11.5).
func (r *Runner) Reserve(ctx context.Context, authorize Authorize, accountID, kind, fingerprint string, size int64, fileName string) (storage.Import, bool, error) {
	return r.reserve(ctx, authorize, accountID, storage.Import{Kind: kind, Fingerprint: fingerprint, Size: size, FileName: fileName})
}

// ReserveReplace reserves a replace of the account's library by this file
// (PROTOCOL §17.16): always a new import, unless it is a retry of the
// account's replace of the same file in progress.
func (r *Runner) ReserveReplace(ctx context.Context, authorize Authorize, accountID, kind, fingerprint string, size int64, fileName string) (storage.Import, bool, error) {
	return r.reserve(ctx, authorize, accountID, storage.Import{Kind: kind, Fingerprint: fingerprint, Size: size, FileName: fileName, Replaces: true})
}

func (r *Runner) reserve(ctx context.Context, authorize Authorize, accountID string, req storage.Import) (storage.Import, bool, error) {
	kind, fingerprint, size, fileName := req.Kind, req.Fingerprint, req.Size, req.FileName
	if (kind != "android_db" && kind != "opml") || !fingerprintForm.MatchString(fingerprint) || size <= 0 || size > MaxFile ||
		fileName == "" || len(fileName) > 1024 {
		return storage.Import{}, false, ErrBadRequest
	}
	// The upload, its assembled file and the reader's private copy all fit
	// above the backups' headroom.
	if err := r.room(3 * size); err != nil {
		return storage.Import{}, false, err
	}
	var im storage.Import
	var created bool
	err := r.Store.Write(ctx, func(tx *storage.WriteTx) error {
		if err := authorize(tx); err != nil {
			return err
		}
		var err error
		req.ImportID = contract.NewUUID()
		im, created, err = tx.Account(accountID).ReserveImport(req)
		return err
	})
	if err != nil || !created {
		return im, false, err
	}
	// Under the import's lock, so a deletion of the account meanwhile
	// (Discard) leaves no directory behind.
	defer r.lock(im.ImportID)()
	if r.isDiscarded(im.ImportID) {
		return im, false, ErrNotFound
	}
	return im, true, private.RealDir(r.uploadDir(im.ImportID))
}

// Chunk stores chunk n of an uploading import, durably; sending the same
// chunk again replaces it. The chunks kept never add up to more than the
// reserved size, and each leaves the backups' headroom free.
func (r *Runner) Chunk(ctx context.Context, authorize Authorize, accountID, importID string, n int, data []byte) error {
	if n < 0 || n >= MaxChunks || len(data) == 0 || len(data) > MaxChunk {
		return ErrBadRequest
	}
	defer r.lock(importID)()
	var im storage.Import
	err := r.Store.Write(ctx, func(tx *storage.WriteTx) error {
		if err := authorize(tx); err != nil {
			return err
		}
		var err error
		im, err = tx.Account(accountID).Import(importID)
		if errors.Is(err, storage.ErrNotFound) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if im.Status != "uploading" {
			return ErrNotUploading
		}
		return nil
	})
	if err != nil {
		return err
	}
	// Every chunk holds at least a byte, so the reservation bounds the index.
	if int64(n) >= im.Size {
		return ErrTooLarge
	}
	name := fmt.Sprintf("%06d", n)
	kept, err := r.uploaded(importID, name)
	if err != nil {
		return err
	}
	if kept+int64(len(data)) > im.Size {
		return ErrTooLarge
	}
	if err := r.room(int64(len(data))); err != nil {
		return err
	}
	if err := private.WriteFile(filepath.Join(r.uploadDir(importID), name), data); err != nil {
		return err
	}
	// A chunk written for an import that no longer exists (its account
	// deleted meanwhile) does not stay.
	if _, err := r.get(context.WithoutCancel(ctx), accountID, importID); errors.Is(err, ErrNotFound) {
		r.cleanupLocked(importID)
		return ErrNotFound
	}
	return nil
}

// uploaded is the size of the import's kept chunks, without the one named
// except (which a resend replaces).
func (r *Runner) uploaded(importID, except string) (int64, error) {
	entries, err := os.ReadDir(r.uploadDir(importID))
	if err != nil {
		return 0, err
	}
	var total int64
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".") || e.Name() == except {
			continue
		}
		info, err := e.Info()
		if err != nil {
			return 0, err
		}
		total += info.Size()
	}
	return total, nil
}

// room refuses a write of need bytes that would leave less free space than
// the backups keep beside the database (PROTOCOL §14). Unknown free
// space refuses too, as the backups do.
func (r *Runner) room(need int64) error {
	free := r.FreeBytes
	if free == nil {
		free = storage.FreeBytes
	}
	n, err := free(r.Dir)
	if err != nil {
		return fmt.Errorf("%w: cannot tell the free space: %v", ErrNoSpace, err)
	}
	if keep := backupsched.Headroom(r.Store.Dir()); n-need < keep {
		return fmt.Errorf("%w: %d MB free, %d MB needed", ErrNoSpace, n>>20, (need+keep)>>20)
	}
	return nil
}

// Confirm is what finishing a replace's upload needs (PROTOCOL §17.16): the
// account's username, typed by the person, and the installation of the
// browser that confirms it.
type Confirm struct {
	Username  string
	InstallID string
}

// Finish checks the uploaded chunks against the file's size and fingerprint,
// assembles the file and starts processing. A mismatch keeps the chunks for
// a resend. A replace needs confirm to name the account's username
// (ErrNotConfirmed) and records its installation.
func (r *Runner) Finish(ctx context.Context, authorize Authorize, accountID, importID string, confirm Confirm) (storage.Import, error) {
	unlock := r.lock(importID)
	defer unlock()
	im, err := r.get(ctx, accountID, importID)
	if err != nil {
		return im, err
	}
	switch im.Status {
	case "processing", "published", "failed":
		return im, nil // a repeated finish
	}
	if err := r.assemble(im); err != nil {
		return im, err
	}
	err = r.Store.Write(ctx, func(tx *storage.WriteTx) error {
		if err := authorize(tx); err != nil {
			return err
		}
		acct := tx.Account(accountID)
		cur, err := acct.Import(importID)
		if err != nil {
			return err
		}
		if cur.Status != "uploading" {
			return nil
		}
		if cur.Replaces {
			login, err := acct.Login()
			if err != nil {
				return err
			}
			if confirm.Username != login.Username {
				return ErrNotConfirmed
			}
			if err := acct.ConfirmReplace(importID, confirm.InstallID); err != nil {
				return err
			}
		}
		return acct.SetImportStatus(importID, "processing", "")
	})
	if err != nil {
		return im, err
	}
	os.RemoveAll(r.uploadDir(importID))
	r.launch(accountID, importID)
	return r.get(ctx, accountID, importID)
}

// Cancel ends an uploading import for its owner (POST /v1/import/{id}/cancel):
// under the import's lock, so serialized with its chunks and its finish, the
// caller is authorized again and the import moved to failed (cancelled) in
// one transaction; its files go afterwards (cleanupLocked: the lock is held).
// A failed import is answered as it is (a repeated cancel); a processing or
// published one is ErrNotUploading. A file that cannot be removed stays
// pending for the sweep and every start; a crash after the commit leaves files
// of an import no longer live, which the next start removes.
func (r *Runner) Cancel(ctx context.Context, authorize Authorize, accountID, importID string) (storage.Import, error) {
	unlock := r.lock(importID)
	defer unlock()
	var cur storage.Import
	cancelled := false
	err := r.Store.Write(ctx, func(tx *storage.WriteTx) error {
		cancelled = false
		if err := authorize(tx); err != nil {
			return err
		}
		var err error
		cur, err = tx.Account(accountID).Import(importID)
		if errors.Is(err, storage.ErrNotFound) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		switch cur.Status {
		case "uploading":
			cancelled = true
			return tx.Account(accountID).SetImportStatus(importID, "failed", "cancelled")
		case "failed":
			return nil
		}
		return ErrNotUploading
	})
	if err != nil {
		return storage.Import{}, err
	}
	if cancelled {
		r.cleanupLocked(importID)
	}
	return r.state(context.WithoutCancel(ctx), accountID, importID)
}

// Get returns one of the account's imports.
func (r *Runner) Get(ctx context.Context, accountID, importID string) (storage.Import, error) {
	return r.get(ctx, accountID, importID)
}

// Current returns the account's current import (ErrNotFound for none).
func (r *Runner) Current(ctx context.Context, accountID string) (storage.Import, error) {
	var im storage.Import
	err := r.Store.Read(ctx, func(tx *storage.ReadTx) error {
		var err error
		im, err = tx.Account(accountID).CurrentImport()
		return err
	})
	if errors.Is(err, storage.ErrNotFound) {
		return im, ErrNotFound
	}
	return im, err
}

func (r *Runner) get(ctx context.Context, accountID, importID string) (storage.Import, error) {
	var im storage.Import
	err := r.Store.Read(ctx, func(tx *storage.ReadTx) error {
		var err error
		im, err = tx.Account(accountID).Import(importID)
		return err
	})
	if errors.Is(err, storage.ErrNotFound) {
		return im, ErrNotFound
	}
	return im, err
}

// assemble concatenates the chunks, which must be 0..k without gaps, into the import's file when
// their size and SHA-256 match. The free space is checked before each chunk is copied, for what
// remains to be written, and before the file is published, as each chunk's upload checks it:
// another writer may take the room meanwhile. Below the reserve the partial file goes and the
// chunks stay for a retry.
func (r *Runner) assemble(im storage.Import) error {
	if exists(r.filePath(im.ImportID)) {
		return nil
	}
	entries, err := os.ReadDir(r.uploadDir(im.ImportID))
	if err != nil {
		return ErrMismatch
	}
	var names []string
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), ".") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	// The size and the free space are checked before anything is copied.
	var total int64
	for i, name := range names {
		info, err := os.Stat(filepath.Join(r.uploadDir(im.ImportID), name))
		if name != fmt.Sprintf("%06d", i) || err != nil {
			return ErrMismatch
		}
		total += info.Size()
	}
	if total != im.Size {
		return ErrMismatch
	}
	if err := r.room(im.Size); err != nil {
		return err
	}
	out, err := os.CreateTemp(r.Dir, "."+im.ImportID+".file.*") // exclusive, 0600
	if err != nil {
		return err
	}
	tmp := out.Name()
	defer os.Remove(tmp)
	h := sha256.New()
	var size int64
	for i, name := range names {
		if name != fmt.Sprintf("%06d", i) {
			out.Close()
			return ErrMismatch
		}
		if err := r.room(im.Size - size); err != nil {
			out.Close()
			return err
		}
		f, err := os.Open(filepath.Join(r.uploadDir(im.ImportID), name))
		if err != nil {
			out.Close()
			return err
		}
		n, err := io.Copy(io.MultiWriter(out, h), f)
		f.Close()
		if err != nil {
			out.Close()
			return err
		}
		size += n
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return err
	}
	out.Close()
	if size != im.Size || hex.EncodeToString(h.Sum(nil)) != im.Fingerprint {
		return ErrMismatch
	}
	if err := r.room(0); err != nil {
		return err
	}
	if err := os.Rename(tmp, r.filePath(im.ImportID)); err != nil {
		return err
	}
	return private.SyncDir(r.Dir)
}

func (r *Runner) launch(accountID, importID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.running == nil || r.running[importID] != nil || r.ctx == nil || r.discarded[importID] {
		return
	}
	ctx, cancel := context.WithCancel(r.ctx)
	w := &work{cancel: cancel, done: make(chan struct{})}
	r.running[importID] = w
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer close(w.done)
		defer func() {
			r.mu.Lock()
			delete(r.running, importID)
			r.mu.Unlock()
			cancel()
		}()
		r.process(ctx, accountID, importID)
	}()
}

// Discard ends imports of an account being deleted, after the deleting
// transaction removed their rows: it cancels their processing and waits for it,
// then removes their files (chunks, the assembled file, staging and tries). An
// upload or a finish still running cannot recreate one: they hold the import's
// lock, which Discard takes before it removes the files, and they find the
// import gone afterwards. A crash before Discard leaves files of imports
// without rows, which Start deletes. It reports whether every file went; those
// that did not stay pending (PendingCleanup), and the sweep and every start
// remove them again.
func (r *Runner) Discard(importIDs []string) bool {
	removed := true
	for _, id := range importIDs {
		r.mu.Lock()
		if r.discarded == nil {
			r.discarded = map[string]bool{}
		}
		r.discarded[id] = true
		w := r.running[id]
		r.mu.Unlock()
		if w != nil {
			w.cancel()
			<-w.done
		}
		r.setPhase(id, nil)
		r.forgetRefresh(id)
		if !r.cleanup(id) {
			removed = false
		}
	}
	return removed
}

// PendingCleanup lists the files of imports no longer live (deleted
// accounts' or finished ones) that could not be removed, by path, sorted;
// the service page shows them.
func (r *Runner) PendingCleanup() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, paths := range r.pending {
		out = append(out, paths...)
	}
	sort.Strings(out)
	return out
}

func (r *Runner) isDiscarded(importID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.discarded[importID]
}

// fileFailure is a file that can never import: the import fails with it.
type fileFailure struct{ reason string }

func (f *fileFailure) Error() string { return f.reason }

// panicked is a panic while processing an import, recovered: its stack only,
// never its text.
type panicked struct{ stack []byte }

func (p *panicked) Error() string { return "panic" }

// process reads, plans, stages and publishes one import. A file or data
// error fails it with its message, releasing the account; so does a panic,
// which never stops the server. A stop leaves it processing, to resume at
// the next start. Any other error (storage, disk) is retried after
// RetryWait, and fails the import once MaxAttempts tries, counted across
// restarts, have not finished it.
func (r *Runner) process(ctx context.Context, accountID, importID string) {
	for {
		// One import processes at a time on the server; the others wait,
		// still processing.
		release, ok := r.takeTurn(ctx)
		if !ok {
			return
		}
		retry := r.try(ctx, accountID, importID)
		release()
		if !retry {
			return
		}
		wait := r.RetryWait
		if wait == 0 {
			wait = time.Minute
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// takeTurn waits for the server's import turn (no limit before Start).
func (r *Runner) takeTurn(ctx context.Context) (func(), bool) {
	r.mu.Lock()
	turn := r.turn
	r.mu.Unlock()
	if turn == nil {
		return func() {}, true
	}
	select {
	case turn <- struct{}{}:
		return func() { <-turn }, true
	case <-ctx.Done():
		return nil, false
	}
}

// try runs one counted try of an import, records its outcome, and reports
// whether it is to be tried again.
func (r *Runner) try(ctx context.Context, accountID, importID string) bool {
	tries, err := r.countTry(importID)
	if err != nil {
		r.Log.Error("import: will resume at the next start", "import", importID, "error", logged(err))
		return false
	}
	if tries > MaxAttempts {
		r.failNow(accountID, importID, fmt.Sprintf("interrupted: the import was stopped %d times before it could finish", MaxAttempts))
		return false
	}
	err = r.processSafely(ctx, accountID, importID)
	r.setPhase(importID, nil) // a try's step ends with it
	var ff *fileFailure
	var p *panicked
	switch {
	case err == nil:
		return false
	case ctx.Err() != nil:
		r.uncountTry(importID, tries) // a stop is not a try
		return false
	case errors.As(err, &ff):
		r.failNow(accountID, importID, ff.reason)
		return false
	case errors.As(err, &p):
		// A panic's text never leaves it (it can quote anything): the log
		// has a fixed message and the stack.
		r.Log.Error("import: failed on an internal error", "import", importID, "stack", string(p.stack))
		r.failNow(accountID, importID, serverError)
		return false
	case errors.Is(err, storage.ErrImportChanged):
		r.failNow(accountID, importID, "account_changed")
		return false
	case errors.Is(err, contract.ErrNotCanonicalizable), errors.Is(err, protocol.ErrInvalidPayload):
		r.Log.Error("import: the file holds a value the server cannot store", "import", importID, "error", logged(err))
		r.failNow(accountID, importID, "invalid_file: the file holds a value the server cannot store")
		return false
	case tries >= MaxAttempts && errors.Is(err, errStagingTime):
		r.failNow(accountID, importID, fmt.Sprintf("too_slow: the library could not be imported in %d tries", tries))
		return false
	case tries >= MaxAttempts:
		r.Log.Error("import: failed after retries", "import", importID, "error", logged(err))
		r.failNow(accountID, importID, serverError)
		return false
	}
	r.Log.Error("import: will retry", "import", importID, "error", logged(err))
	return true
}

// serverError is the reason an import shows its owner for any failure that is
// not the file's: a fixed message, as an internal error can name the server's
// paths. The error itself goes to the server's log (logged).
const serverError = "server_error: the server could not finish the import; its log has the details"

// logged is an error as the server's log keeps it: without URL userinfo.
func logged(err error) string { return ops.StripUserinfo(err.Error()) }

// processSafely is processOnce with any panic recovered as an error.
func (r *Runner) processSafely(ctx context.Context, accountID, importID string) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = &panicked{stack: debug.Stack()}
		}
	}()
	return r.processOnce(ctx, accountID, importID)
}

// failNow fails a processing import with reason.
func (r *Runner) failNow(accountID, importID, reason string) {
	im, err := r.get(context.Background(), accountID, importID)
	if err == nil && im.Status == "processing" {
		err = r.fail(context.Background(), im, reason)
	}
	if err != nil {
		r.Log.Error("import: recording a failure", "import", importID, "error", logged(err))
	}
}

// countTry records the start of a try, durably, and returns its number.
func (r *Runner) countTry(importID string) (int, error) {
	n := 0
	if b, err := os.ReadFile(r.triesPath(importID)); err == nil {
		n, _ = strconv.Atoi(strings.TrimSpace(string(b)))
	}
	return n + 1, private.WriteFile(r.triesPath(importID), []byte(strconv.Itoa(n+1)))
}

// uncountTry takes back try n, which a stop interrupted.
func (r *Runner) uncountTry(importID string, n int) {
	if err := private.WriteFile(r.triesPath(importID), []byte(strconv.Itoa(n-1))); err != nil {
		r.Log.Error("import: recording a stop", "import", importID, "error", logged(err))
	}
}

// errStagingTime is a try whose time ran out while staging: what it staged
// is kept, and the next try goes on from there.
var errStagingTime = errors.New("importer: the try's time ran out while staging")

func (r *Runner) processOnce(ctx context.Context, accountID, importID string) error {
	im, err := r.get(ctx, accountID, importID)
	if err != nil || im.Status != "processing" {
		return err
	}
	// One try is bounded, staging included. A file that cannot be read and planned in time
	// fails; a try that runs out of time while staging is tried again from
	// its progress, a bounded number of times.
	limit := r.Limit
	if limit <= 0 {
		limit = ProcessLimit
	}
	tryCtx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	r.setPhase(importID, &Phase{Name: "reading"})
	plan, err := r.plan(tryCtx, im)
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		return &fileFailure{"too_slow: the file could not be read in time"}
	}
	if err != nil {
		return err
	}
	err = r.stageAndPublish(tryCtx, accountID, importID, im, plan)
	if err != nil && tryCtx.Err() != nil && ctx.Err() == nil {
		return fmt.Errorf("%w: %v", errStagingTime, err)
	}
	return err
}

func (r *Runner) stageAndPublish(ctx context.Context, accountID, importID string, im storage.Import, plan Plan) error {
	var err error
	stagingDir := r.stagingDir(importID)
	staging, err := r.OpenStaging(ctx, stagingDir)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			staging.Close()
		}
	}()
	base, err := r.stagingBase(ctx, staging, im)
	if err != nil {
		return err
	}
	svc := &protocol.Service{Store: staging, Registry: r.Service.Registry, Box: r.Service.Box, Now: r.Service.Now}
	from, err := Progress(ctx, staging, accountID)
	if err != nil {
		return err
	}
	total := len(plan.Podcasts)
	r.importedPodcast(importID, from, total)
	if _, err := Apply(ctx, svc, accountID, plan, from, func(done int) { r.importedPodcast(importID, done, total) }); err != nil {
		return err
	}
	r.setPhase(importID, &Phase{Name: "finishing"})
	result, err := Complete(ctx, svc, accountID, importID, im.Fingerprint, plan)
	if err != nil {
		return err
	}
	// The first refresh's podcasts are listed from the staged library, which the
	// publication copies whole, and watched before it commits: the set is the
	// publication's, and no attempt ending after it is missed.
	r.watchRefresh(ctx, staging, accountID, importID)
	if err := staging.Close(); err != nil {
		r.unwatchRefresh(accountID, importID)
		return err
	}
	closed = true
	if im.Replaces {
		if err := r.fenceAndBackUp(ctx, im); err != nil {
			r.unwatchRefresh(accountID, importID)
			return err
		}
	}
	if err := r.Store.PublishImport(ctx, filepath.Join(stagingDir, "nottennapod.db"), accountID, importID, base, result); err != nil {
		r.unwatchRefresh(accountID, importID)
		return err
	}
	if r.Anchor != nil {
		r.Anchor()
	}
	if r.afterPublish != nil {
		r.afterPublish(accountID, importID)
	}
	r.publishedRefresh(ctx, accountID, importID)
	r.cleanup(importID)
	return nil
}

// plan reads the assembled file and plans it, deterministically: the same
// file, import ID and reservation time give the same plan on a resume.
func (r *Runner) plan(ctx context.Context, im storage.Import) (Plan, error) {
	path := r.filePath(im.ImportID)
	switch im.Kind {
	case "opml":
		data, err := os.ReadFile(path)
		if err != nil {
			return Plan{}, err
		}
		entries, err := ReadOPML(ctx, data)
		if ctx.Err() != nil {
			return Plan{}, ctx.Err()
		}
		if err != nil {
			return Plan{}, &fileFailure{"not_opml: " + err.Error()}
		}
		return FromOPML(entries, im.ImportID, im.CreatedAt), nil
	default:
		read := filepath.Join(r.stagingDir(im.ImportID), "read")
		defer os.RemoveAll(read)
		lib, err := androiddb.Read(ctx, path, read)
		var inv *androiddb.InvalidError
		switch {
		case errors.Is(err, androiddb.ErrNewer):
			return Plan{}, &fileFailure{"newer_version: " + err.Error()}
		case errors.As(err, &inv):
			return Plan{}, &fileFailure{"invalid_file: " + inv.Message}
		case err != nil:
			return Plan{}, err
		}
		return FromAndroid(lib, im.ImportID, im.CreatedAt)
	}
}

// stagingBase mirrors the account into a fresh staging store at the head its
// library starts from (recorded there), or returns the head an earlier
// attempt recorded. A plain import starts from the account's live head; a
// replace from its new library's empty log, at the account's epoch.
func (r *Runner) stagingBase(ctx context.Context, staging *storage.Store, im storage.Import) (storage.Head, error) {
	var base storage.Head
	if v, err := staging.Meta(ctx, "import_base"); err != nil {
		return base, err
	} else if v != "" {
		return base, json.Unmarshal([]byte(v), &base)
	}
	var namespace string
	err := r.Store.Read(ctx, func(tx *storage.ReadTx) error {
		var err error
		if base, err = tx.Account(im.AccountID).Head(); err != nil {
			return err
		}
		namespace, err = tx.Account(im.AccountID).Namespace()
		return err
	})
	if err != nil {
		return base, err
	}
	if im.Replaces {
		base = storage.Head{LogID: im.LogID, Epoch: im.Epoch, Digest: make([]byte, 32)}
	}
	b, err := json.Marshal(base)
	if err != nil {
		return base, err
	}
	return base, staging.Write(ctx, func(tx *storage.WriteTx) error {
		if err := tx.MirrorAccount(im.AccountID, namespace, base); err != nil {
			return err
		}
		return tx.SetMeta("import_base", string(b))
	})
}

// fenceAndBackUp runs a staged replace's fence and pre-replace backup
// (PROTOCOL §17.16, steps 3.1 and 3.2): the fence holds every write into the
// account at its head H_pre, and the backup, taken through the guarded
// runner, holds exactly H_pre, the undo's cut. A publication resumed after
// a crash goes on from the step recorded: a fence set takes its backup
// again, a backup taken publishes. A backup that fails (insufficient_space
// among others) fails the import, which clears the fence and changes
// nothing; a stop leaves the fence to the next start, which resumes.
func (r *Runner) fenceAndBackUp(ctx context.Context, im storage.Import) error {
	err := r.Store.Write(ctx, func(tx *storage.WriteTx) error {
		var err error
		im, err = tx.Account(im.AccountID).FenceReplace(im.ImportID)
		return err
	})
	if err != nil || im.Phase == storage.ReplacePublishing {
		return err
	}
	r.setPhase(im.ImportID, &Phase{Name: "backing_up"})
	dir := r.BackupDir
	if dir == "" {
		dir = backupsched.DefaultDir(r.Store.Dir())
	}
	info, err := backupsched.Manual(ctx, r.Store, dir, backupsched.Guard{Free: r.FreeBytes, Kind: storage.BackupPreReplace})
	switch {
	case err != nil && ctx.Err() != nil:
		return err
	case errors.Is(err, storage.ErrNoSpace):
		return &fileFailure{"insufficient_space: " + err.Error()}
	case err != nil:
		r.Log.Error("import: the pre-replace backup failed", "import", im.ImportID, "error", logged(err))
		return &fileFailure{"backup_failed: the backup taken before replacing the library failed; nothing was changed. The server's log has the details"}
	}
	if err := r.Store.Write(ctx, func(tx *storage.WriteTx) error {
		return tx.Account(im.AccountID).ReplaceBackedUp(im.ImportID, filepath.Base(info.Path))
	}); err != nil {
		return err
	}
	r.setPhase(im.ImportID, &Phase{Name: "publishing"})
	return nil
}

// fail marks an import failed, releasing the account, and deletes its files
// (they hold credentials). The reason keeps no URL userinfo (the feed
// fields' rule).
func (r *Runner) fail(ctx context.Context, im storage.Import, reason string) error {
	reason = ops.StripUserinfo(reason)
	err := r.Store.Write(ctx, func(tx *storage.WriteTx) error {
		cur, err := tx.Account(im.AccountID).Import(im.ImportID)
		if err != nil || cur.Status == "published" || cur.Status == "failed" {
			return err
		}
		return tx.Account(im.AccountID).SetImportStatus(im.ImportID, "failed", reason)
	})
	if err == nil {
		r.cleanup(im.ImportID)
	}
	return err
}

// cleanup removes an import's files under its lock (cleanupLocked).
func (r *Runner) cleanup(importID string) bool {
	defer r.lock(importID)()
	return r.cleanupLocked(importID)
}

// cleanupLocked removes an import's files: its chunks, the assembled file,
// staging, tries and their temporaries. A file it cannot remove is logged as an
// error, by its path (never its content), and stays pending: the sweep and
// every start try again. It reports whether every file went.
func (r *Runner) cleanupLocked(importID string) bool {
	paths := []string{r.uploadDir(importID), r.filePath(importID), r.stagingDir(importID), r.triesPath(importID)}
	if entries, err := os.ReadDir(r.Dir); err == nil {
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), "."+importID+".") {
				paths = append(paths, filepath.Join(r.Dir, e.Name()))
			}
		}
	}
	var failed []string
	for _, p := range paths {
		if err := os.RemoveAll(p); err != nil {
			failed = append(failed, p)
			r.logger().Error("import: cannot remove an import's file", "import", importID, "path", p, "error", err)
		}
	}
	r.mu.Lock()
	if r.pending == nil {
		r.pending = map[string][]string{}
	}
	if failed == nil {
		delete(r.pending, importID)
	} else {
		r.pending[importID] = failed
	}
	r.mu.Unlock()
	return failed == nil
}

func (r *Runner) logger() *slog.Logger {
	if r.Log == nil {
		return slog.Default()
	}
	return r.Log
}

func (r *Runner) epoch(ctx context.Context, accountID string) (int64, error) {
	var h storage.Head
	err := r.Store.Read(ctx, func(tx *storage.ReadTx) error {
		var err error
		h, err = tx.Account(accountID).Head()
		return err
	})
	return h.Epoch, err
}

func (r *Runner) uploadDir(id string) string  { return filepath.Join(r.Dir, id+".upload") }
func (r *Runner) filePath(id string) string   { return filepath.Join(r.Dir, id+".file") }
func (r *Runner) stagingDir(id string) string { return filepath.Join(r.Dir, id+".staging") }
func (r *Runner) triesPath(id string) string  { return filepath.Join(r.Dir, id+".tries") }

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
