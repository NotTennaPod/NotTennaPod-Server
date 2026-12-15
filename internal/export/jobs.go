package export

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/backupsched"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/private"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// The export jobs (PROTOCOL §11.7): a web session starts its account's
// export, polls it and downloads the finished file. Jobs live in the
// server's memory and their files in the data directory's private exports/
// folder; a start forgets both.

// Job limits.
const (
	MaxBuilds = 2         // builds at once across the server
	FileLife  = time.Hour // a ready file, from when it became ready
	// forget is how long a failed or expired job still answers its status.
	forget = time.Hour
)

// buildTimeout is one build's time.
var buildTimeout = 30 * time.Minute

// spaceStep is how much a build writes between its free-space checks.
var spaceStep int64 = 32 << 20

// Job statuses.
const (
	StatusBuilding = "building"
	StatusReady    = "ready"
	StatusFailed   = "failed"
)

// More failure reasons, of the job rather than the mapping.
const (
	ReasonSpace   = "insufficient_space"
	ReasonTimeout = "timeout"
	ReasonStopped = "stopped"
)

// messages are what the web client's "Export error" dialog shows for each
// reason.
var messages = map[string]string{
	ReasonSpace: "The server does not have enough free disk space for this export. Free some space on the server, then try again.",
	ReasonCredentials: "Username and password of a podcast that needs them could not be read, so this backup would not " +
		"work for that podcast. OPML export still works.",
	ReasonUnitAfter:     "The listening statistics of an episode cannot be written as an AntennaPod backup.",
	ReasonXMLCharacter:  "A podcast's title, type, feed address or website address holds a character OPML cannot carry.",
	ReasonMissingSource: "A subscribed podcast has no feed address.",
	ReasonTimeout:       "The export took longer than 30 minutes and was stopped. Try again.",
	ReasonStopped:       "The server stopped during the export. Try again.",
	ReasonInternal:      "The export could not be completed. Try again.",
}

// Errors of the job API.
var (
	ErrNotFound   = errors.New("export: no such export")
	ErrNotReady   = errors.New("export: the export is building or failed")
	ErrExpired    = errors.New("export: the export has expired")
	ErrReplaced   = errors.New("export: a newer export replaced the export")
	ErrServerBusy = errors.New("export: the server is building as many exports as it can")
	ErrStopped    = errors.New("export: the server is stopping")
)

// BusyError answers a start while another build of the account runs that
// this request cannot share: Export is that build.
type BusyError struct{ Export Status }

func (e *BusyError) Error() string { return "export: another export of the account is building" }

// Status is a job as the API answers it.
type Status struct {
	ExportID         string `json:"export_id"`
	Kind             string `json:"kind"`
	UTCOffsetMinutes int    `json:"utc_offset_minutes"`
	Status           string `json:"status"`
	Reason           string `json:"reason,omitempty"`
	Message          string `json:"message,omitempty"`
	Size             *int64 `json:"size,omitempty"`
	FileName         string `json:"file_name"`
	CreatedAt        int64  `json:"created_at"`
	ExpiresAt        *int64 `json:"expires_at,omitempty"`
}

// JobHooks are interruption points for tests.
type JobHooks struct {
	BeforeSnapshot func(id string) // in the build's read transaction, before its head is recorded
	AfterSnapshot  func(id string) // ... just after it is recorded
	BeforePublish  func(id string) // the file written, before its publication
}

// Jobs is the server's export job registry.
type Jobs struct {
	Store *storage.Store
	Dir   string // the private exports/ folder
	// Open unseals a stored secret of an account (protocol.Service.OpenSecret).
	Open func(accountID, id string, sealed []byte) (map[string]any, error)
	Now  func() time.Time
	// FreeBytes, Headroom and DatabaseSize default to the disk's free space,
	// the backups' headroom and the database's size (PROTOCOL §11.2).
	FreeBytes    func(dir string) (int64, error)
	Headroom     func() int64
	DatabaseSize func() int64
	Log          *slog.Logger

	mu         sync.Mutex
	started    bool
	hooked     bool
	ctx        context.Context
	cancel     context.CancelCauseFunc
	wg         sync.WaitGroup
	jobs       map[string]*job
	building   map[string]*job    // by account
	ready      map[[2]string]*job // by (account, kind)
	builds     int                // builds running, fenced ones included until they end
	restoreGen uint64             // raised by a restore transition
	accountGen map[string]uint64  // raised by an account's deletion
	hooks      JobHooks
}

type job struct {
	id, account, kind string
	offset            int
	createdAt         int64 // ms: the export's start
	status            string
	reason, message   string
	size              int64
	head              *storage.Head // the build's snapshot head, once recorded
	restoreGen        uint64
	accountGen        uint64
	cancel            context.CancelCauseFunc
	path              string // the ready file
	expiresAt         time.Time
	expired           bool
	replaced          bool      // expired by a newer export's publication
	endedAt           time.Time // failed or expired: when
}

var (
	errNoSpace = errors.New("export: too little free space")
	errFenced  = errors.New("export: fenced by a restore transition or the account's deletion")
	errTimeout = errors.New("export: out of time")
)

// HookForTesting installs interruption points.
func (j *Jobs) HookForTesting(h JobHooks) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.hooks = h
}

func (j *Jobs) now() time.Time {
	if j.Now != nil {
		return j.Now()
	}
	return time.Now()
}

func (j *Jobs) log() *slog.Logger {
	if j.Log != nil {
		return j.Log
	}
	return slog.Default()
}

// Start prepares the exports/ folder, removing every file in it (a restart
// forgets every export), fences builds by the store's restore transitions and
// account deletions, and expires ready files in the background until ctx ends
// or Stop.
func (j *Jobs) Start(ctx context.Context) error {
	if err := private.RealDir(j.Dir); err != nil {
		return err
	}
	entries, err := os.ReadDir(j.Dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(j.Dir, e.Name())); err != nil {
			return err
		}
	}
	if j.Headroom == nil {
		dir := j.Store.Dir()
		j.Headroom = func() int64 { return backupsched.Headroom(dir) }
	}
	if j.DatabaseSize == nil {
		dir := j.Store.Dir()
		j.DatabaseSize = func() int64 { return backupsched.DatabaseSize(dir) }
	}
	if j.FreeBytes == nil {
		j.FreeBytes = storage.FreeBytes
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	j.jobs, j.building, j.ready, j.accountGen = map[string]*job{}, map[string]*job{}, map[[2]string]*job{}, map[string]uint64{}
	j.ctx, j.cancel = context.WithCancelCause(context.Background())
	j.started = true
	if !j.hooked {
		j.hooked = true
		// The fences run before the transition's or the deletion's write
		// returns, in memory only: nothing here waits for the store.
		j.Store.OnIdentityChange(func(_ []string, all bool) {
			if all {
				j.restoreTransition()
			}
		})
		j.Store.OnAccountsDeleted(j.accountsDeleted)
	}
	sweepCtx := j.ctx
	j.wg.Add(1)
	go func() {
		defer j.wg.Done()
		t := time.NewTicker(time.Minute)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-sweepCtx.Done():
				return
			case <-t.C:
				j.mu.Lock()
				j.sweepLocked(j.now())
				j.mu.Unlock()
			}
		}
	}()
	return nil
}

// Stop stops every build (each publishes nothing and removes its file) and
// waits for them.
func (j *Jobs) Stop() {
	j.mu.Lock()
	if !j.started {
		j.mu.Unlock()
		return
	}
	j.started = false
	j.cancel(ErrStopped)
	j.mu.Unlock()
	j.wg.Wait()
}

func sameHead(a, b storage.Head) bool {
	return a.LogID == b.LogID && a.Epoch == b.Epoch && a.Seq == b.Seq
}

// StartExport starts the account's export of kind, dated in the browser's
// offset, for a request that read the account's head after it arrived: it
// answers the building job when that job is of the same request and its
// snapshot head is that head, a BusyError for any other building job of the
// account, and otherwise a new job (ErrServerBusy when the server already
// builds MaxBuilds).
func (j *Jobs) StartExport(account, kind string, offset int, head storage.Head) (Status, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.started {
		return Status{}, ErrStopped
	}
	now := j.now()
	j.sweepLocked(now)
	if b := j.building[account]; b != nil {
		if b.kind == kind && b.offset == offset && b.head != nil && sameHead(*b.head, head) {
			return b.statusLocked(), nil
		}
		return Status{}, &BusyError{Export: b.statusLocked()}
	}
	if j.builds >= MaxBuilds {
		return Status{}, ErrServerBusy
	}
	jb := &job{id: contract.NewUUID(), account: account, kind: kind, offset: offset, createdAt: now.UnixMilli(), status: StatusBuilding,
		restoreGen: j.restoreGen, accountGen: j.accountGen[account]}
	ctx, cancel := context.WithCancelCause(j.ctx)
	ctx, stop := context.WithTimeoutCause(ctx, buildTimeout, errTimeout)
	jb.cancel = func(cause error) { cancel(cause); stop() }
	j.jobs[jb.id], j.building[account] = jb, jb
	j.builds++
	j.wg.Add(1)
	go j.run(ctx, jb)
	return jb.statusLocked(), nil
}

// Get answers an account's job.
func (j *Jobs) Get(account, id string) (Status, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.sweepLocked(j.now())
	jb := j.jobs[id]
	if jb == nil || jb.account != account {
		return Status{}, ErrNotFound
	}
	return jb.statusLocked(), nil
}

// OpenFile opens an account's ready file for a download, with its status and
// when it became ready. The handle stays readable to its end whatever
// happens to the file afterwards; nothing opens a file once it expired or was
// deleted.
func (j *Jobs) OpenFile(account, id string) (*os.File, Status, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.sweepLocked(j.now())
	jb := j.jobs[id]
	if jb == nil || jb.account != account {
		return nil, Status{}, ErrNotFound
	}
	switch {
	case jb.status != StatusReady:
		return nil, Status{}, ErrNotReady
	case jb.replaced:
		return nil, Status{}, ErrReplaced
	case jb.expired:
		return nil, Status{}, ErrExpired
	}
	f, err := private.OpenFile(jb.path, os.O_RDONLY, 0o600)
	if err != nil {
		return nil, Status{}, err
	}
	return f, jb.statusLocked(), nil
}

func (jb *job) statusLocked() Status {
	st := Status{ExportID: jb.id, Kind: jb.kind, UTCOffsetMinutes: jb.offset, Status: jb.status, Reason: jb.reason, Message: jb.message,
		FileName: FileName(jb.kind, jb.createdAt, jb.offset), CreatedAt: jb.createdAt}
	if jb.status == StatusReady {
		size, exp := jb.size, jb.expiresAt.UnixMilli()
		st.Size, st.ExpiresAt = &size, &exp
	}
	return st
}

// sweepLocked expires ready files whose hour has passed and forgets jobs
// that ended long enough ago.
func (j *Jobs) sweepLocked(now time.Time) {
	for id, jb := range j.jobs {
		if jb.status == StatusReady && !jb.expired && !now.Before(jb.expiresAt) {
			j.expireLocked(jb, jb.expiresAt)
		}
		if (jb.status == StatusFailed || jb.expired) && now.Sub(jb.endedAt) >= forget {
			delete(j.jobs, id)
		}
	}
}

// expireLocked unlinks a ready file: downloads that opened it finish, and
// any later request is told it expired.
func (j *Jobs) expireLocked(jb *job, at time.Time) {
	if jb.expired {
		return
	}
	os.Remove(jb.path)
	jb.expired, jb.endedAt = true, at
	if at.Before(jb.expiresAt) {
		jb.expiresAt = at
	}
	if k := [2]string{jb.account, jb.kind}; j.ready[k] == jb {
		delete(j.ready, k)
	}
}

// dropLocked forgets a job, stops its build and removes its file.
func (j *Jobs) dropLocked(jb *job) {
	delete(j.jobs, jb.id)
	if j.building[jb.account] == jb {
		delete(j.building, jb.account)
	}
	if jb.status == StatusBuilding {
		jb.cancel(errFenced)
	}
	if jb.status == StatusReady {
		j.expireLocked(jb, j.now())
	}
}

// restoreTransition fences every build that started before it and deletes
// every job and file (PROTOCOL §11.3: the transition's own hook).
func (j *Jobs) restoreTransition() {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.restoreGen++
	for _, jb := range j.jobs {
		j.dropLocked(jb)
	}
}

// accountsDeleted fences the accounts' builds and deletes their jobs and
// files.
func (j *Jobs) accountsDeleted(accounts []string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, a := range accounts {
		j.accountGen[a]++
		for _, jb := range j.jobs {
			if jb.account == a {
				j.dropLocked(jb)
			}
		}
	}
}

func (j *Jobs) registeredLocked(jb *job) bool {
	return j.jobs[jb.id] == jb && jb.restoreGen == j.restoreGen && jb.accountGen == j.accountGen[jb.account]
}

// result is what a build made.
type result struct {
	stats Stats
	size  int64
}

func (j *Jobs) run(ctx context.Context, jb *job) {
	defer j.wg.Done()
	defer jb.cancel(context.Canceled) // its timer
	began := time.Now()
	tmp := filepath.Join(j.Dir, jb.id+".tmp")
	res, err := j.build(ctx, jb, tmp)
	if err == nil {
		j.mu.Lock()
		hook := j.hooks.BeforePublish
		j.mu.Unlock()
		if hook != nil {
			hook(jb.id)
		}
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	j.builds--
	if j.building[jb.account] == jb {
		delete(j.building, jb.account)
	}
	if err == nil && !j.started {
		err = ErrStopped // Stop: nothing publishes once it began
	}
	outcome := "ready"
	switch {
	case !j.registeredLocked(jb):
		os.Remove(tmp)
		outcome, err = "fenced", nil
		jb.status = StatusFailed
	case err != nil:
		os.Remove(tmp)
		jb.status, jb.reason = StatusFailed, j.reason(ctx, err)
		jb.message, jb.endedAt = messages[jb.reason], j.now()
		outcome = "failed"
	default:
		path := filepath.Join(j.Dir, jb.id+map[string]string{KindDatabase: ".db", KindOPML: ".opml"}[jb.kind])
		if rerr := os.Rename(tmp, path); rerr != nil {
			os.Remove(tmp)
			err = rerr
			jb.status, jb.reason, jb.message, jb.endedAt = StatusFailed, ReasonInternal, messages[ReasonInternal], j.now()
			outcome = "failed"
			break
		}
		now := j.now()
		jb.status, jb.path, jb.size, jb.expiresAt = StatusReady, path, res.size, now.Add(FileLife)
		k := [2]string{jb.account, jb.kind}
		if old := j.ready[k]; old != nil {
			old.replaced = true
			j.expireLocked(old, now)
		}
		j.ready[k] = jb
	}
	j.logOutcome(jb, outcome, res, err, time.Since(began))
}

// reason maps a build's error to its failure reason.
func (j *Jobs) reason(ctx context.Context, err error) string {
	var e *Error
	switch cause := context.Cause(ctx); {
	case errors.As(err, &e):
		return e.Reason
	case errors.Is(cause, errNoSpace) || errors.Is(err, errNoSpace):
		return ReasonSpace
	case errors.Is(cause, errTimeout):
		return ReasonTimeout
	case errors.Is(cause, ErrStopped) || errors.Is(err, ErrStopped):
		return ReasonStopped
	}
	return ReasonInternal
}

// logOutcome writes the job's one log line: never a title, address,
// credential or the file's content.
func (j *Jobs) logOutcome(jb *job, outcome string, res result, err error, took time.Duration) {
	attrs := []any{"account", jb.account, "export", jb.id, "kind", jb.kind, "outcome", outcome, "podcasts", res.stats.Podcasts,
		"episodes", res.stats.Episodes, "items", res.stats.Items, "bytes", res.size, "largest_episode_bytes", res.stats.LargestEpisodeBytes,
		"duration", took.Round(time.Millisecond)}
	if jb.reason != "" {
		attrs = append(attrs, "reason", jb.reason)
	}
	var e *Error
	if errors.As(err, &e) {
		// Each mapping failure's detail names at most an episode ID or a
		// code point.
		if e.Detail != "" {
			attrs = append(attrs, "detail", e.Detail)
		}
	} else if err != nil && jb.reason == ReasonInternal {
		attrs = append(attrs, "error", err.Error())
	}
	if outcome == "failed" {
		j.log().Warn("library export failed", attrs...)
		return
	}
	j.log().Info("library export", attrs...)
}

// room checks that the disk keeps the backups' headroom after need more
// bytes; unknown free space refuses, as the backups do.
func (j *Jobs) room(need int64) error {
	free, err := j.FreeBytes(j.Dir)
	if err != nil || free-need < j.Headroom() {
		return errNoSpace
	}
	return nil
}

func fileSize(path string) int64 {
	fi, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return fi.Size()
}

// build writes the job's file at tmp from one read snapshot of the account.
func (j *Jobs) build(ctx context.Context, jb *job, tmp string) (result, error) {
	var res result
	if err := j.room(j.DatabaseSize()); err != nil {
		return res, err
	}
	j.mu.Lock()
	hooks := j.hooks
	j.mu.Unlock()
	err := j.Store.Read(ctx, func(r *storage.ReadTx) error {
		if hooks.BeforeSnapshot != nil {
			hooks.BeforeSnapshot(jb.id)
		}
		acct := r.Account(jb.account)
		head, err := acct.Head()
		if err != nil {
			return err
		}
		j.mu.Lock()
		if j.jobs[jb.id] == jb {
			jb.head = &head
		}
		j.mu.Unlock()
		if hooks.AfterSnapshot != nil {
			hooks.AfterSnapshot(jb.id)
		}
		src := StoreSource{Reader: acct}
		if j.Open != nil {
			src.Open = func(id string, sealed []byte) (map[string]any, error) { return j.Open(jb.account, id, sealed) }
		}
		if jb.kind == KindOPML {
			doc, podcasts, err := opmlDocument(ctx, src, jb.createdAt, jb.offset)
			if err != nil {
				return err
			}
			res.stats.Podcasts = podcasts
			if err := j.room(int64(len(doc))); err != nil {
				return err
			}
			return writeFile(tmp, doc)
		}
		// The free space is checked again each time the file has grown by
		// spaceStep; too little stops the build.
		var checked int64
		var spaceErr error
		res.stats, err = WriteFile(ctx, src, tmp, Options{ExportTime: jb.createdAt, OnPage: func([]IndexEntry) {
			written := fileSize(tmp) + fileSize(tmp+"-journal")
			if written-checked < spaceStep || spaceErr != nil {
				return
			}
			checked = written
			if spaceErr = j.room(0); spaceErr != nil {
				jb.cancel(spaceErr)
			}
		}})
		if spaceErr != nil {
			return spaceErr
		}
		return err
	})
	if err != nil {
		return res, err
	}
	res.size = fileSize(tmp)
	return res, nil
}

// writeFile writes a new private file and syncs it.
func writeFile(path string, data []byte) error {
	f, err := private.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("export: %w", err)
	}
	return nil
}
