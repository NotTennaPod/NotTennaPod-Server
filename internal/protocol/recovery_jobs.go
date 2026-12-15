package protocol

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// Recovery upload jobs (PROTOCOL §6.11). An upload's derivation may outlast
// its request: the server goes on with it as a job, in the server's lifetime
// rather than the request's, and answers server_busy with retry_after, to the
// uploader too. One derivation of an account runs at a time, and it joins
// every upload that has arrived: an upload that arrives while one runs waits
// for the next, which joins it with every other that arrived meanwhile (one
// per installation; another of the same installation waits for the one
// after), so devices recovering together cost one derivation more, not one
// each. An identical request meanwhile waits for the same job. Nothing is
// kept against the request: the job's publication deletes its row in the
// commit's transaction, and a repeat afterwards is evaluated afresh (entries
// joined since answer known; dependency_missing and part_stored are
// evaluated again). A job publishes only with the authority the request
// would have had at publication: its own credential, re-checked there, or,
// after the lost-timeline transition the job itself ran, its installation and
// the credentials version right after that transition and the timeline it
// made, stored with it: a later transition voids that exception.

// RecoveryUploadWait is how long an upload request waits for its job before
// it answers server_busy: under every client's 30 s idle timeout.
const RecoveryUploadWait = 20 * time.Second

// recoveryJobAttempts bounds a job's attempts after transient failures; then
// the job is removed and a later identical request starts a new one.
const recoveryJobAttempts = 5

// StoredCredential is the credential a recovery job acts with: its stored
// hash (never the secret) and kind.
type StoredCredential struct {
	Hash []byte
	Kind string
}

// AuthorizeStoredCredential authorizes as the stored credential is now: the
// API's re-validation rules for a sync request (storage.Credential.Refusal),
// applied to the credential a recovery job was submitted with. A credential
// signed out, reset or expired since is unauthorized; a revoked installation
// too; a disabled account forbidden; a superseded installation superseded.
func AuthorizeStoredCredential(now func() time.Time, cred StoredCredential) Authorize {
	return func(tx *storage.WriteTx) (*storage.Installation, error) {
		c, err := tx.CredentialByHash(cred.Hash)
		if errors.Is(err, storage.ErrNotFound) {
			return nil, errSignIn
		} else if err != nil {
			return nil, err
		}
		if c.Kind != cred.Kind {
			return nil, errSignIn
		}
		switch c.Refusal(now().UnixMilli()) {
		case storage.CredentialSignedOut:
			return nil, errSignIn
		case storage.CredentialInactive:
			return nil, errNotAllowed
		case storage.CredentialSuperseded:
			return nil, protoErr(409, "installation_superseded", "This installation was replaced; use its successor.")
		}
		if c.Installation == nil {
			return nil, errNotAllowed
		}
		return c.Installation, nil
	}
}

var (
	errSignIn     = protoErr(401, "unauthorized", "Sign in again.")
	errNotAllowed = protoErr(403, "forbidden", "This account is disabled or not allowed to do this.")
)

// recoveryJob is one job, in memory.
type recoveryJob struct {
	accountID, recoveryID, key string
	req                        RecoveryUploadRequest // as stored: decoded from the sealed request
	cred                       StoredCredential
	attempts                   int
	fence                      *timelineFence // set once the job ran its own transition
	started                    time.Time
	stored                     bool // its row is written: a derivation may take it
	done                       chan struct{}
	ended                      bool // done is closed (under the registry's mu)
	resp                       *RecoveryUploadResponse
	err                        error
}

// busy is the answer to a request that stops waiting for the job.
func (j *recoveryJob) busy() error {
	wait := min(max(time.Since(j.started)/6, 10*time.Second), 30*time.Second)
	return &Error{Status: 503, Code: "server_busy", Message: "This server is still joining this recovery upload; send it again shortly.",
		RetryAfter: wait}
}

// recoveryJobs are a store's jobs, by account.
type recoveryJobs struct {
	mu       sync.Mutex
	ctx      context.Context // the server's lifetime
	wg       sync.WaitGroup
	accounts map[string]*accountJobs
	retrying map[string]bool // accounts whose pending derivations a background runner derives
	// fallback starts an account's pending protocol-2 derivation when no
	// upload with final came (startDerivation); deriving is each running
	// derivation's progress.
	fallback      map[string]*time.Timer
	fallbackAfter time.Duration
	deriving      map[string]*derivationProgress

	// Test seams (SetRecoveryJobHooksForTest).
	hook          func(point string) error
	wait, backoff time.Duration
}

// accountJobs are an account's jobs: those the running derivation joins,
// and those waiting for the next one, in arrival order; and the uploads
// being evaluated at once (recoveryUploadCheap), any of which may turn out
// to join and be queued.
type accountJobs struct {
	running, queued []*recoveryJob
	active          bool          // a runner goroutine serves the account
	idle            chan struct{} // closed once the account has no job left
	storing         int           // queued jobs whose row is being written
	checking        int           // uploads being evaluated at once
	settled         chan struct{} // closed (and replaced) when a row write or an evaluation ends
}

// ours reports whether the account's own recovery work may hold its rebuild
// claim: a runner or a job; mu is held.
func (a *accountJobs) ours() bool {
	return a.active || len(a.queued) > 0 || len(a.running) > 0
}

// settle wakes a runner waiting for rows being written or evaluations; mu is
// held.
func (a *accountJobs) settle() {
	close(a.settled)
	a.settled = make(chan struct{})
}

// find returns the account's job of a request (nil: none).
func (a *accountJobs) find(recoveryID, key string) *recoveryJob {
	for _, list := range [][]*recoveryJob{a.running, a.queued} {
		for _, j := range list {
			if j.recoveryID == recoveryID && j.key == key {
				return j
			}
		}
	}
	return nil
}

// take moves the next derivation's jobs from the queue to running: every
// stored job, one per installation.
func (a *accountJobs) take() []*recoveryJob {
	installs := map[string]bool{}
	var batch, rest []*recoveryJob
	for _, j := range a.queued {
		if j.stored && !installs[j.req.InstallID] {
			installs[j.req.InstallID] = true
			batch = append(batch, j)
		} else {
			rest = append(rest, j)
		}
	}
	a.running, a.queued = batch, rest
	return batch
}

// seams returns the store's test seams.
func (r *recoveryJobs) seams() (func(string) error, time.Duration, time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.hook, r.wait, r.backoff
}

var jobsByStore sync.Map // *storage.Store → *recoveryJobs

func (s *Service) recoveryJobs() *recoveryJobs {
	v, _ := jobsByStore.LoadOrStore(s.Store, &recoveryJobs{ctx: context.Background(), accounts: map[string]*accountJobs{}, retrying: map[string]bool{},
		fallback: map[string]*time.Timer{}, deriving: map[string]*derivationProgress{}})
	return v.(*recoveryJobs)
}

// lifetime is the server's lifetime context.
func (r *recoveryJobs) lifetime() context.Context {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ctx
}

// account returns the account's jobs, created when absent; mu is held.
func (r *recoveryJobs) account(id string) *accountJobs {
	a := r.accounts[id]
	if a == nil {
		a = &accountJobs{idle: make(chan struct{}), settled: make(chan struct{})}
		r.accounts[id] = a
	}
	return a
}

// enqueue makes stored jobs available to the account's next derivation and
// starts the account's runner unless one serves it; mu is held.
func (s *Service) enqueue(reg *recoveryJobs, a *accountJobs, jobs ...*recoveryJob) {
	accountID := jobs[0].accountID
	for _, j := range jobs {
		j.stored = true
		if !slices.Contains(a.queued, j) {
			a.queued = append(a.queued, j)
		}
	}
	if !a.active {
		a.active = true
		reg.wg.Add(1)
		go s.runAccountJobs(reg, a, accountID)
	}
}

// unqueue removes a job whose row was not stored; mu is held.
func (r *recoveryJobs) unqueue(a *accountJobs, j *recoveryJob) {
	a.queued = slices.DeleteFunc(a.queued, func(x *recoveryJob) bool { return x == j })
	r.release(a, j.accountID)
}

// release forgets the account's jobs once none is left, no runner serves
// them and no upload is being evaluated (one that joins is queued on this
// entry); mu is held.
func (r *recoveryJobs) release(a *accountJobs, accountID string) {
	if a.ours() || a.checking > 0 || r.accounts[accountID] != a {
		return
	}
	delete(r.accounts, accountID)
	close(a.idle)
}

// finish sets the job's answer and ends it, once; mu is held.
func (j *recoveryJob) finish(resp *RecoveryUploadResponse, err error) {
	if j.ended {
		return
	}
	j.resp, j.err, j.ended = resp, err, true
	close(j.done)
}

// SubmitRecoveryUpload joins one upload request (PROTOCOL §6.11). One that
// joins nothing is answered at once (recoveryUploadCheap); one that joins
// something runs as a job: authorized by the request's credential, stored and
// run in the server's lifetime with the authority of cred, in the account's
// next derivation. The request waits for it up to RecoveryUploadWait and then
// answers server_busy with retry_after; an identical request meanwhile waits
// for the same job and receives its results once its own credential passes
// again.
func (s *Service) SubmitRecoveryUpload(ctx context.Context, req RecoveryUploadRequest, authorize Authorize,
	cred StoredCredential) (*RecoveryUploadResponse, error) {
	data, key, err := encodeRecoveryJob(req)
	if err != nil {
		return nil, err
	}
	stored, err := decodeRecoveryJob(data, req.AccountID)
	if err != nil {
		return nil, err
	}
	reg := s.recoveryJobs()
	reg.mu.Lock()
	a := reg.account(req.AccountID)
	if j := a.find(req.RecoveryID, key); j != nil {
		reg.mu.Unlock()
		return s.awaitRecoveryJob(ctx, j, authorize, false)
	}
	// An upload that joins nothing (a repeat, a frame's part) is answered at
	// once from the archive as it is now, also while a derivation of the
	// account runs (PROTOCOL §17.14): it never waits for one, so a repeat
	// after a job ended is never lost to another.
	a.checking++
	reg.mu.Unlock()
	resp, err := s.recoveryUploadCheap(ctx, stored, authorize)
	reg.mu.Lock()
	a.checking--
	a.settle()
	if !errors.Is(err, errWouldJoin) {
		reg.release(a, req.AccountID)
		reg.mu.Unlock()
		return resp, err
	}
	if j := a.find(req.RecoveryID, key); j != nil {
		reg.mu.Unlock()
		return s.awaitRecoveryJob(ctx, j, authorize, false)
	}
	// A rebuild claim held by the account's own recovery work (a job, its
	// runner) is a derivation this upload joins the next of; only a rebuild
	// of the account that is none of these is busy.
	if !a.ours() {
		if err := s.busy(req.AccountID); err != nil {
			reg.release(a, req.AccountID)
			reg.mu.Unlock()
			return nil, err
		}
	}
	if reg.ctx.Err() != nil {
		reg.release(a, req.AccountID)
		reg.mu.Unlock()
		return nil, errBusy // the server stops
	}
	j := &recoveryJob{accountID: req.AccountID, recoveryID: req.RecoveryID, key: key, req: stored, cred: cred, attempts: 0,
		started: time.Now(), done: make(chan struct{})}
	a.queued = append(a.queued, j)
	a.storing++
	lifetime := reg.ctx
	reg.wg.Add(1)
	reg.mu.Unlock()
	// The job's row is written in the server's lifetime: the request waits
	// for the job, its row's write included, up to RecoveryUploadWait (the
	// writer may be held by a derivation in place).
	go func() {
		defer reg.wg.Done()
		err := s.jobPoint("store")
		if err == nil {
			err = s.storeRecoveryJob(lifetime, req, authorize, cred, key, data)
		}
		reg.mu.Lock()
		defer reg.mu.Unlock()
		a.storing--
		a.settle()
		switch {
		case lifetime.Err() != nil || (err != nil && jobStopped(lifetime, err)):
			// The server stops: a row written stays for the next start.
			reg.unqueue(a, j)
			j.finish(nil, j.busy())
		case err != nil:
			reg.unqueue(a, j)
			j.finish(nil, err)
		default:
			s.enqueue(reg, a, j)
		}
	}()
	return s.awaitRecoveryJob(ctx, j, authorize, true)
}

// storeRecoveryJob writes a submitted job's row, its request authorized as
// the synchronous upload's is.
func (s *Service) storeRecoveryJob(ctx context.Context, req RecoveryUploadRequest, authorize Authorize, cred StoredCredential, key string,
	data []byte) error {
	return s.Store.Write(ctx, func(tx *storage.WriteTx) error {
		if _, err := s.uploadable(tx, req, authorize); err != nil {
			return err
		}
		acct := tx.Account(req.AccountID)
		version, err := acct.CredentialsVersion()
		if err != nil {
			return err
		}
		return acct.PutRecoveryJob(storage.RecoveryJob{RecoveryID: req.RecoveryID, RequestKey: key, InstallID: req.InstallID,
			Request: s.sealRecoveryJob(req.AccountID, req.RecoveryID, key, data), CredentialHash: cred.Hash, CredentialKind: cred.Kind,
			CredentialsVersion: version, CreatedAt: s.Now().UnixMilli()})
	})
}

// awaitRecoveryJob waits for a job. The submitting request receives what the
// job published, as the synchronous path's request would. An identical
// request that joined it receives the results only if its own credential
// passes again now; a job that ended refused for its own credential is,
// for it, busy: its repeat runs with its own.
func (s *Service) awaitRecoveryJob(ctx context.Context, j *recoveryJob, authorize Authorize, submitter bool) (*RecoveryUploadResponse, error) {
	timer := time.NewTimer(s.recoveryWait())
	defer timer.Stop()
	select {
	case <-j.done:
	case <-timer.C:
		return nil, j.busy()
	case <-ctx.Done():
		return nil, j.busy()
	}
	if submitter {
		return j.resp, j.err
	}
	if err := s.Store.Write(ctx, func(tx *storage.WriteTx) error { return authorized(tx, authorize, j.req.InstallID) }); err != nil {
		return nil, err
	}
	var pe *Error
	if errors.As(j.err, &pe) && (pe.Status == 401 || pe.Status == 403 || pe.Code == "installation_superseded") {
		return nil, j.busy()
	}
	return j.resp, j.err
}

func (s *Service) recoveryWait() time.Duration {
	if _, wait, _ := s.recoveryJobs().seams(); wait > 0 {
		return wait
	}
	return RecoveryUploadWait
}

// runAccountJobs runs the account's derivations, each joining every job
// queued when it starts, until none is left: each job ends published,
// refused, out of attempts, or stopped with the server (its row stays; the
// next start resumes it). Before each derivation it waits for the uploads
// being evaluated at once (one that joins is queued, and joins this
// derivation) and for the rows being written of jobs already queued, up to
// RecoveryUploadWait: an upload that arrived during the last derivation
// waited for the writer it held, and joins the next one with the others.
func (s *Service) runAccountJobs(reg *recoveryJobs, a *accountJobs, accountID string) {
	defer reg.wg.Done()
	for {
		wait := s.recoveryWait()
		reg.mu.Lock()
		ctx := reg.ctx
		deadline := time.Now().Add(wait)
		for ctx.Err() == nil {
			left := time.Until(deadline)
			if a.checking == 0 && a.storing == 0 || left <= 0 {
				break
			}
			settled := a.settled
			reg.mu.Unlock()
			var expired <-chan time.Time
			var timer *time.Timer
			if left > 0 {
				timer = time.NewTimer(left)
				expired = timer.C
			}
			select {
			case <-settled:
			case <-expired:
			case <-ctx.Done():
			}
			if timer != nil {
				timer.Stop()
			}
			reg.mu.Lock()
		}
		batch := a.take()
		if len(batch) == 0 || ctx.Err() != nil {
			// Nothing to derive, or the server stops: what is queued and
			// stored stays stored for the next start; a job whose row is
			// being written ends with its write.
			var stopped []*recoveryJob
			if ctx.Err() != nil {
				a.queued = append(batch, a.queued...)
				a.running = nil
				a.queued = slices.DeleteFunc(a.queued, func(j *recoveryJob) bool {
					if j.stored {
						stopped = append(stopped, j)
					}
					return j.stored
				})
			}
			a.active = false
			for _, j := range stopped {
				j.finish(nil, j.busy())
			}
			reg.release(a, accountID)
			reg.mu.Unlock()
			if ctx.Err() != nil {
				_ = s.jobPoint("stopped")
			}
			return
		}
		reg.mu.Unlock()
		s.recoveryJobAttempts(ctx, batch)
		reg.mu.Lock()
		a.running = nil
		for _, j := range batch {
			j.finish(j.resp, j.err)
		}
		reg.mu.Unlock()
	}
}

// recoveryJobAttempts runs one derivation of the jobs to its end, retrying
// after transient failures, and sets each job's answer (its done channel is
// the caller's to close).
func (s *Service) recoveryJobAttempts(ctx context.Context, jobs []*recoveryJob) {
	end := func(j *recoveryJob, resp *RecoveryUploadResponse, err error) { j.resp, j.err = resp, err }
	for len(jobs) > 0 {
		if ctx.Err() != nil {
			for _, j := range jobs {
				end(j, nil, j.busy())
			}
			return
		}
		var parts []*uploadPart
		var live []*recoveryJob
		for _, j := range jobs {
			if j.attempts >= recoveryJobAttempts {
				slog.Warn("recovery: an upload job failed every attempt; the device's next upload starts it again", "account", j.accountID,
					"attempts", j.attempts)
				s.dropRecoveryJob(ctx, j)
				end(j, nil, j.busy())
				continue
			}
			j.attempts++
			if err := s.jobPoint("attempt"); err != nil {
				if jobStopped(ctx, err) {
					end(j, nil, j.busy())
				} else {
					slog.Warn("recovery: an upload job's attempt failed; trying again", "account", j.accountID, "attempt", j.attempts, "error", err)
					live = append(live, j) // tried again below
				}
				continue
			}
			var present bool
			if err := s.Store.Write(ctx, func(tx *storage.WriteTx) error {
				var err error
				present, err = tx.Account(j.accountID).StartRecoveryJobAttempt(j.recoveryID, j.key, j.attempts)
				return err
			}); err != nil {
				if jobStopped(ctx, err) {
					end(j, nil, j.busy())
					continue
				}
				slog.Warn("recovery: an upload job's attempt failed; trying again", "account", j.accountID, "attempt", j.attempts, "error", err)
				live = append(live, j) // tried again below
				continue
			}
			if !present {
				end(j, nil, errBusy) // removed meanwhile (the installation or account deleted)
				continue
			}
			authorize := AuthorizeStoredCredential(s.Now, j.cred)
			parts = append(parts, &uploadPart{req: j.req, authorize: authorize, job: &uploadHooks{s: s, job: j, fence: j.fence}})
			live = append(live, j)
		}
		if len(parts) > 0 {
			s.recoveryUploads(ctx, parts)
		}
		var again []*recoveryJob
		byJob := map[*recoveryJob]*uploadPart{}
		for _, p := range parts {
			byJob[p.job.job] = p
		}
		for _, j := range live {
			p := byJob[j]
			if p == nil {
				again = append(again, j)
				continue
			}
			var pe *Error
			switch err := p.err; {
			case err == nil:
				end(j, p.resp, nil) // the publication deleted the row
				continue
			case jobStopped(ctx, err):
				end(j, nil, j.busy())
				continue
			case errors.Is(err, errRebuildClaimed):
				// Another upload's live transaction, or a staged rebuild, holds
				// the account for now: tried again, as a transient failure is.
			case errors.As(err, &pe):
				// The request's own answer (refused, invalid, busy): what the
				// synchronous path answers. The job ends without a publication.
				s.dropRecoveryJob(ctx, j)
				end(j, nil, err)
				continue
			case errors.Is(err, storage.ErrCompacted):
				// A compacted account the derivation cannot read: another
				// attempt reads the same, so the job ends with that error.
				slog.Warn("recovery: an upload job cannot derive a compacted account", "account", j.accountID, "error", err)
				s.dropRecoveryJob(ctx, j)
				end(j, nil, err)
				continue
			}
			slog.Warn("recovery: an upload job's attempt failed; trying again", "account", j.accountID, "attempt", j.attempts, "error", p.err)
			again = append(again, j)
		}
		jobs = again
		if len(jobs) == 0 {
			return
		}
		backoff := time.NewTimer(s.recoveryJobBackoff() << (jobs[0].attempts - 1))
		select {
		case <-ctx.Done():
			backoff.Stop()
		case <-backoff.C:
		}
	}
}

// recoveryUploads derives the account once for upload requests of several
// installations (recoveryUploadsInPlace), and sets each request's answer,
// staged or in place as one request is (recoveryUpload). A joint derivation
// that cannot finish (a request proving a lost timeline, a refusal at a
// staged publication) runs the requests one by one instead.
func (s *Service) recoveryUploads(ctx context.Context, parts []*uploadPart) {
	for _, p := range parts {
		if p.job != nil && p.job.fence != nil {
			p.authorize = installationAuthorize(p.req.AccountID, p.req.InstallID, *p.job.fence)
		}
	}
	all := func(err error) {
		for _, p := range parts {
			p.resp, p.err = nil, err
		}
	}
	one := func() {
		for _, p := range parts {
			p.resp, p.err = s.recoveryUpload(ctx, p.req, p.authorize, p.job)
		}
	}
	if len(parts) == 1 {
		one()
		return
	}
	accountID := parts[0].req.AccountID
	keys, err := s.Store.ReceiptKeys(ctx)
	if err != nil || len(keys) == 0 {
		all(fmt.Errorf("protocol: no receipt key: %v", err))
		return
	}
	if err := s.busy(accountID); err != nil {
		all(errRebuildClaimed)
		return
	}
	// Joined live: derived in place, or staged after the join commits
	// (PROTOCOL §17.14).
	err = s.recoveryUploadsInPlace(ctx, parts, keys, false)
	var pe *Error
	switch {
	case err == nil:
	case errors.Is(err, errRebuildClaimed), jobStopped(ctx, err), errors.Is(err, storage.ErrCompacted):
		all(err)
	case errors.As(err, &pe):
		one()
	default:
		all(err) // transient: the derivation is tried again
	}
}

func (s *Service) recoveryJobBackoff() time.Duration {
	if _, _, backoff := s.recoveryJobs().seams(); backoff > 0 {
		return backoff
	}
	return time.Second
}

// jobStopped reports an attempt that ended with the server (or a test's
// crash): the job's row stays as it was, for the next start.
func jobStopped(ctx context.Context, err error) bool {
	return ctx.Err() != nil || errors.Is(err, storage.ErrClosed) || errors.Is(err, ErrCrashForTest)
}

func (s *Service) dropRecoveryJob(ctx context.Context, j *recoveryJob) {
	err := s.Store.Write(ctx, func(tx *storage.WriteTx) error { return tx.Account(j.accountID).DeleteRecoveryJob(j.recoveryID, j.key) })
	if err != nil && !jobStopped(ctx, err) {
		slog.Warn("recovery: cannot remove an ended upload job", "account", j.accountID, "error", err)
	}
}

// uploadHooks are a job's part in an upload: its fence, stored in the
// transaction of the transition the job runs, and its row, deleted in the
// transaction that publishes. Nil for a request run synchronously.
type uploadHooks struct {
	s     *Service
	job   *recoveryJob
	fence *timelineFence // the job ran its own transition before this attempt
}

func (h *uploadHooks) publish(tx *storage.WriteTx) error {
	if h == nil {
		return nil
	}
	if err := h.s.jobPoint("publish"); err != nil {
		return err
	}
	return tx.Account(h.job.accountID).DeleteRecoveryJob(h.job.recoveryID, h.job.key)
}

// StartRecoveryJobs runs recovery jobs in ctx, the server's lifetime, and
// resumes the stored ones (queued or running when the server last stopped):
// each account's in one derivation; and it runs every derivation left
// pending. A row whose request cannot be opened is
// removed: its device sends the upload again. The returned function waits
// for every job to stop; cancel ctx first.
func (s *Service) StartRecoveryJobs(ctx context.Context) (func(), error) {
	reg := s.recoveryJobs()
	reg.mu.Lock()
	reg.ctx = ctx
	reg.mu.Unlock()
	var rows []storage.RecoveryJob
	if err := s.Store.Read(ctx, func(r *storage.ReadTx) error {
		var err error
		rows, err = r.RecoveryJobs()
		return err
	}); err != nil {
		return nil, err
	}
	for _, row := range rows {
		j, err := s.resumedRecoveryJob(row)
		if err != nil {
			slog.Warn("recovery: a stored upload job cannot be resumed; removing it", "account", row.AccountID, "error", err)
			s.dropRecoveryJob(ctx, &recoveryJob{accountID: row.AccountID, recoveryID: row.RecoveryID, key: row.RequestKey})
			continue
		}
		reg.mu.Lock()
		if a := reg.accounts[row.AccountID]; a != nil && a.find(row.RecoveryID, row.RequestKey) != nil {
			reg.mu.Unlock()
			continue // a newer submission of the same request
		}
		slog.Info("recovery: resuming an upload job", "account", row.AccountID, "attempts", row.Attempts)
		s.enqueue(reg, reg.account(row.AccountID), j)
		reg.mu.Unlock()
	}
	// A derivation pending when the server stopped (its joins committed,
	// its publication not) runs again from its checkpoint (PROTOCOL §17.14).
	pending, err := s.Store.PendingDerivations(ctx)
	if err != nil {
		return nil, err
	}
	for _, id := range pending {
		slog.Info("recovery: resuming a pending derivation", "account", id)
		s.retryDerivations(id)
	}
	return reg.wg.Wait, nil
}

func (s *Service) resumedRecoveryJob(row storage.RecoveryJob) (*recoveryJob, error) {
	data, err := s.openRecoveryJob(row.AccountID, row.RecoveryID, row.RequestKey, row.Request)
	if err != nil {
		return nil, err
	}
	req, err := decodeRecoveryJob(data, row.AccountID)
	if err != nil {
		return nil, err
	}
	j := &recoveryJob{accountID: row.AccountID, recoveryID: row.RecoveryID, key: row.RequestKey, req: req,
		cred: StoredCredential{Hash: row.CredentialHash, Kind: row.CredentialKind}, attempts: row.Attempts, started: time.Now(),
		done: make(chan struct{})}
	if row.Transitioned {
		j.fence = &timelineFence{version: row.Fence, epoch: row.FenceEpoch}
	}
	return j, nil
}

// ---- the stored request

// jobRequest is a job's request at rest: the decoded upload, its facts and
// receipts in their canonical bytes. Its SHA-256 is the request key.
type jobRequest struct {
	RecoveryID string           `json:"recovery_id"`
	InstallID  string           `json:"install_id"`
	Entries    []jobEntry       `json:"entries"`
	Secrets    []Secret         `json:"secrets,omitempty"`
	Steps      RecoveryEndSteps `json:"steps"`
	Protocol   int              `json:"protocol,omitempty"`
	Final      bool             `json:"final,omitempty"`
}

type jobEntry struct {
	Fact       json.RawMessage `json:"fact,omitempty"`
	Part       *Part           `json:"part,omitempty"`
	Receipt    json.RawMessage `json:"receipt,omitempty"`
	Decision   json.RawMessage `json:"decision,omitempty"`
	Seal       json.RawMessage `json:"seal,omitempty"`
	Superseded json.RawMessage `json:"superseded,omitempty"`
}

func encodeRecoveryJob(req RecoveryUploadRequest) ([]byte, string, error) {
	doc := jobRequest{RecoveryID: req.RecoveryID, InstallID: req.InstallID, Secrets: req.Secrets, Steps: req.Steps, Entries: []jobEntry{},
		Protocol: req.Protocol, Final: req.Final}
	canonical := func(v map[string]any) (json.RawMessage, error) {
		if v == nil {
			return nil, nil
		}
		return contract.Canonical(v)
	}
	for _, e := range req.Entries {
		var je jobEntry
		var err error
		if e.Fact != nil {
			je.Fact = e.Fact.Canonical
		}
		je.Part = e.Part
		if je.Receipt, err = canonical(e.Receipt); err != nil {
			return nil, "", protoErr(400, "invalid_request", "An entry's receipt is not valid protocol JSON.")
		}
		if je.Decision, err = canonical(e.Decision); err != nil {
			return nil, "", protoErr(400, "invalid_request", "A decision is not valid protocol JSON.")
		}
		if je.Seal, err = canonical(e.Seal); err != nil {
			return nil, "", protoErr(400, "invalid_request", "A seal is not valid protocol JSON.")
		}
		if je.Superseded, err = canonical(e.Superseded); err != nil {
			return nil, "", protoErr(400, "invalid_request", "A superseded receipt is not valid protocol JSON.")
		}
		doc.Entries = append(doc.Entries, je)
	}
	data, err := json.Marshal(doc)
	if err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(data)
	return data, hex.EncodeToString(sum[:]), nil
}

func decodeRecoveryJob(data []byte, accountID string) (RecoveryUploadRequest, error) {
	var doc jobRequest
	if err := json.Unmarshal(data, &doc); err != nil {
		return RecoveryUploadRequest{}, err
	}
	req := RecoveryUploadRequest{AccountID: accountID, InstallID: doc.InstallID, RecoveryID: doc.RecoveryID, Secrets: doc.Secrets,
		Steps: doc.Steps, Protocol: doc.Protocol, Final: doc.Final}
	object := func(raw json.RawMessage) (map[string]any, error) {
		if raw == nil {
			return nil, nil
		}
		v, err := contract.DecodeJSON(raw)
		if err != nil {
			return nil, err
		}
		m, _ := v.(map[string]any)
		return m, nil
	}
	for _, je := range doc.Entries {
		var e RecoveryEntry
		var err error
		if je.Fact != nil {
			v, err := contract.DecodeJSON(je.Fact)
			if err != nil {
				return RecoveryUploadRequest{}, err
			}
			if e.Fact, err = ParseFact(v); err != nil {
				return RecoveryUploadRequest{}, err
			}
		}
		e.Part = je.Part
		if e.Receipt, err = object(je.Receipt); err != nil {
			return RecoveryUploadRequest{}, err
		}
		if e.Decision, err = object(je.Decision); err != nil {
			return RecoveryUploadRequest{}, err
		}
		if e.Seal, err = object(je.Seal); err != nil {
			return RecoveryUploadRequest{}, err
		}
		if e.Superseded, err = object(je.Superseded); err != nil {
			return RecoveryUploadRequest{}, err
		}
		req.Entries = append(req.Entries, e)
	}
	return req, nil
}

// recoveryJobAD is a stored request's additional data (storage sealedTables).
func recoveryJobAD(accountID, recoveryID, key string) []byte {
	return []byte("recovery-job\x00" + accountID + "\x00" + recoveryID + "\x00" + key)
}

func (s *Service) sealRecoveryJob(accountID, recoveryID, key string, data []byte) []byte {
	if s.Box == nil {
		return data
	}
	return s.Box.Seal(data, recoveryJobAD(accountID, recoveryID, key))
}

func (s *Service) openRecoveryJob(accountID, recoveryID, key string, data []byte) ([]byte, error) {
	if s.Box == nil {
		return data, nil
	}
	return s.Box.Open(data, recoveryJobAD(accountID, recoveryID, key))
}

// ---- tests

// ErrCrashForTest, returned by a job hook (SetRecoveryJobHooksForTest), stops
// the job as a crash there would: the transaction it is in rolls back and
// the job's row stays for the next start.
var ErrCrashForTest = errors.New("protocol: a test crashed the recovery job")

// SetRecoveryJobHooksForTest sets a hook called at a job's named points
// ("store" before a submitted job's row is written, "stopped" when an
// account's runner ends with the server, "attempt" before each attempt, "open" when a recovery snapshot opens a
// recovery, before its transaction, "inventory" and "finish" likewise for an inventory and a finish, "cheap" when an upload is evaluated at once,
// before its transaction, "transition"
// inside its own transition's
// transaction, "transitioned" after that transaction, "publish" inside the
// publishing transaction), how long an upload request waits for its job, and
// the first retry's backoff (zero: the defaults).
func (s *Service) SetRecoveryJobHooksForTest(point func(name string) error, wait, backoff time.Duration) {
	reg := s.recoveryJobs()
	reg.mu.Lock()
	defer reg.mu.Unlock()
	reg.hook, reg.wait, reg.backoff = point, wait, backoff
}

// WaitRecoveryJobsForTest waits for every running job of the store to end
// (a test's cleanup, before its data directory goes).
func (s *Service) WaitRecoveryJobsForTest() { s.recoveryJobs().wg.Wait() }

// RecoveryJobDoneForTest returns a channel closed once the account's jobs
// (if any), running and queued, have ended.
func (s *Service) RecoveryJobDoneForTest(accountID string) <-chan struct{} {
	reg := s.recoveryJobs()
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if a := reg.accounts[accountID]; a != nil {
		return a.idle
	}
	done := make(chan struct{})
	close(done)
	return done
}

// RecoveryJobsQueuedForTest returns how many of the account's jobs wait for
// a derivation (queued, their rows written or being written).
func (s *Service) RecoveryJobsQueuedForTest(accountID string) int {
	reg := s.recoveryJobs()
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if a := reg.accounts[accountID]; a != nil {
		return len(a.queued)
	}
	return 0
}

func (s *Service) jobPoint(name string) error {
	if hook, _, _ := s.recoveryJobs().seams(); hook != nil {
		return hook(name)
	}
	return nil
}

// RecoveryUploadsTogetherForTest runs upload requests of several
// installations as one joint derivation, as the account's job runner
// batches them, and returns each request's answer.
func (s *Service) RecoveryUploadsTogetherForTest(ctx context.Context, reqs []RecoveryUploadRequest, authorize []Authorize) ([]*RecoveryUploadResponse, []error) {
	parts := make([]*uploadPart, len(reqs))
	for i := range reqs {
		parts[i] = &uploadPart{req: reqs[i], authorize: authorize[i]}
	}
	s.recoveryUploads(ctx, parts)
	resps, errs := make([]*RecoveryUploadResponse, len(parts)), make([]error, len(parts))
	for i, p := range parts {
		resps[i], errs[i] = p.resp, p.err
	}
	return resps, errs
}
