package protocol

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// Recovery after a restore (PROTOCOL §6.11): devices upload what the restored archive lacks; the
// server verifies every receipt and decision MAC, inserts the entries at their original receipt
// positions, rebuilds the account from its archive in receipt order, and publishes what changed
// in one commit, with the end-of-request steps (provisional resolutions, identity unification,
// one sort reconciliation) made in the same commit.

// Recovery bounds advertised by GET /v1/info (bounds.recovery_inventory).
const (
	MaxRecoveryInventory = 2000
	MaxRecoveryEntries   = MaxOperations
)

var errRecoveryNotOpen = protoErr(400, "invalid_request", "This recovery is not open: start it with a recovery snapshot.")

// RecoveryEntry is one uploaded entry: a fact (or one part of a framed
// fact) with its original receipt, or a decision as recorded.
type RecoveryEntry struct {
	Fact     *Archived
	Part     *Part
	Receipt  map[string]any
	Decision map[string]any
	// Protocol 2 (PROTOCOL §17.14, "Upload"): a commit's seal with its
	// members, or a superseded receipt version of an archived fact.
	Seal       map[string]any
	Superseded map[string]any
}

// RecoveryUploadRequest is a decoded recovery upload.
type RecoveryUploadRequest struct {
	AccountID  string
	InstallID  string
	RecoveryID string
	Entries    []RecoveryEntry
	Secrets    []Secret
	// Steps are the end-of-request steps (PROTOCOL §6.11); the API runs all of
	// them. The rule vectors run them where the reference does.
	Steps RecoveryEndSteps
	// SameTimeline says the facts' receipts are of the account's current
	// timeline, so they are no evidence of a lost one (PROTOCOL §6.11): the rule
	// vectors' shorthand positions (docs/CONTRACT.md). Never set by the API.
	SameTimeline bool
	// Protocol is the request's version. Final (protocol 2) says the device
	// has nothing more to upload: the account's derivation starts at once
	// (PROTOCOL §17.14, "One derivation for every device").
	Protocol int
	Final    bool
}

// RecoveryEndSteps selects the end-of-request steps (PROTOCOL §6.11).
type RecoveryEndSteps struct {
	Resolutions bool // registrations without an effective resolution are resolved (provisional)
	Unify       bool // equivalent identity decisions are unified
}

// AllRecoveryEndSteps is what every upload request ends with. (The queue
// needs no step of its own: every commit ends with its publication,
// PROTOCOL §7.6.)
var AllRecoveryEndSteps = RecoveryEndSteps{Resolutions: true, Unify: true}

// RecoveryEndFunc runs the end-of-request steps in a recovery commit:
// decisions are made as a server commit's are, after the rebuild.
type RecoveryEndFunc func(c *ApplyContext, steps RecoveryEndSteps) error

// RegisterRecoveryEnd sets the end-of-request steps.
func (r *Registry) RegisterRecoveryEnd(fn RecoveryEndFunc) { r.recoveryEnd = fn }

// RecoveryResult is one entry's result.
type RecoveryResult struct {
	Kind         string   `json:"kind"` // fact, decision or part
	ID           string   `json:"id"`
	Status       string   `json:"status"`           // joined, known, replaced, part_stored, dependency_missing, invalid_receipt, invalid, conflict, before_floor
	Reason       string   `json:"reason,omitempty"` // before_floor: "floor" or "prefix_read" (PROTOCOL §17.13)
	Missing      []string `json:"missing,omitempty"`
	PartsPresent []int    `json:"parts_present,omitempty"`
}

// RecoveryUploadResponse is the upload response body.
type RecoveryUploadResponse struct {
	Head    string           `json:"head"`
	Results []RecoveryResult `json:"results"`
}

// RecoveryCounts are a recovery session's cumulative counts (diagnostics).
type RecoveryCounts struct {
	Requests          int64 `json:"requests"`
	Joined            int64 `json:"joined"`
	Known             int64 `json:"known"`
	Replaced          int64 `json:"replaced"`
	DependencyMissing int64 `json:"dependency_missing"`
	InvalidReceipt    int64 `json:"invalid_receipt"`
	Invalid           int64 `json:"invalid"`
	Conflict          int64 `json:"conflict"`
	BeforeFloor       int64 `json:"before_floor,omitempty"` // refused by the floor guard (PROTOCOL §17.13)
	// Mismatches counts replay results that differ from the receipts (the
	// receipts decide; the details are logged).
	Mismatches int64 `json:"mismatches,omitempty"`
}

// RecoveryProblem is an entry a recovery could not join: an invalid receipt
// or a conflict (PROTOCOL §6.11), listed in diagnostics.
type RecoveryProblem struct {
	Kind   string `json:"kind"`
	ID     string `json:"id"`
	Status string `json:"status"`
}

func (s *Service) busy(accountID string) error {
	if s.Rebuilding(accountID) {
		return errBusy
	}
	return nil
}

// ---- upload

// RecoveryUpload joins one upload request (PROTOCOL §6.11) in one write
// transaction: it verifies and inserts the entries, rebuilds the account in
// recovery mode, runs the requested end-of-request steps and publishes
// everything in one commit. A request is retried safely: every result is
// idempotent by ID.
func (s *Service) RecoveryUpload(ctx context.Context, req RecoveryUploadRequest, authorize Authorize) (*RecoveryUploadResponse, error) {
	return s.recoveryUpload(ctx, req, authorize, nil)
}

// recoveryUpload is RecoveryUpload, with a recovery job's hooks when it runs
// one (nil: a request run synchronously).
func (s *Service) recoveryUpload(ctx context.Context, req RecoveryUploadRequest, authorize Authorize, job *uploadHooks) (*RecoveryUploadResponse, error) {
	keys, err := s.Store.ReceiptKeys(ctx)
	if err != nil || len(keys) == 0 {
		return nil, fmt.Errorf("protocol: no receipt key: %v", err)
	}
	if err := s.busy(req.AccountID); err != nil {
		return nil, err
	}
	// A job that ran its own transition before (a restart since) is
	// authorized as right after it, by the fence it stored with it: only on
	// the timeline that transition made.
	if job != nil && job.fence != nil {
		authorize = installationAuthorize(req.AccountID, req.InstallID, *job.fence)
	}
	// The upload is joined live, and the account derived in place when it
	// is small and has no replay base, or staged (from the restore
	// checkpoint, its replay base, or an empty base) after the join commits
	// (PROTOCOL §17.14).
	return s.recoveryUploadInPlace(ctx, req, authorize, keys, job, false)
}

// errWouldJoin rolls back a cheap evaluation (recoveryUploadCheap) of an
// upload that joins something: it runs as a job.
var errWouldJoin = errors.New("protocol: the upload joins entries")

// recoveryUploadCheap answers, in place and at once, an upload that joins
// nothing (PROTOCOL §6.11): the archive as it is now answers it (joined
// entries known, stored parts part_stored, dependency_missing and frame
// expiry evaluated afresh), in the transaction the synchronous upload would
// make in place, with its end steps, counts, secrets and stored parts. An
// upload that would join or replace an entry, prove a lost timeline, or
// whose end steps decide anything that needs the account derived again is
// rolled back with errWouldJoin, before it changes anything. It never takes
// nor waits for the account's rebuild claim (claimRebuild).
func (s *Service) recoveryUploadCheap(ctx context.Context, req RecoveryUploadRequest, authorize Authorize) (*RecoveryUploadResponse, error) {
	keys, err := s.Store.ReceiptKeys(ctx)
	if err != nil || len(keys) == 0 {
		return nil, fmt.Errorf("protocol: no receipt key: %v", err)
	}
	return s.recoveryUploadInPlace(ctx, req, authorize, keys, nil, true)
}

// recoveryUploadInPlace joins an upload in one live write transaction: the
// account is derived again there from its whole archive when anything
// joined and it derives in place, else staged after the join commits.
// cheap stops short of deriving (recoveryUploadCheap).
func (s *Service) recoveryUploadInPlace(ctx context.Context, req RecoveryUploadRequest, authorize Authorize, keys []storage.ReceiptKey,
	job *uploadHooks, cheap bool) (*RecoveryUploadResponse, error) {
	p := &uploadPart{req: req, authorize: authorize, job: job}
	if err := s.recoveryUploadsInPlace(ctx, []*uploadPart{p}, keys, cheap); err != nil {
		return nil, err
	}
	return p.resp, p.err
}

// derivations counts the committed transactions that derived an account
// for recovery uploads, and those of them derived from a replay base.
var derivations struct{ all, base atomic.Int64 }

// RecoveryBaseDerivations returns how many committed recovery uploads
// derived an account from its replay base (PROTOCOL §17.13).
func RecoveryBaseDerivations() int64 { return derivations.base.Load() }

// RecoveryDerivations returns how many committed recovery uploads derived
// an account since the process started.
func RecoveryDerivations() int64 { return derivations.all.Load() }

// uploadPart is one upload request of a joint derivation
// (recoveryUploadsInPlace) and its answer.
type uploadPart struct {
	req       RecoveryUploadRequest
	authorize Authorize
	job       *uploadHooks
	resp      *RecoveryUploadResponse
	err       error // the request's own refusal; the others still join
}

// recoveryUploadsInPlace joins upload requests of one account, each from
// another installation, in one live write transaction and one derivation
// (recoveryUploadInPlace): each request is authorized, verified and joined
// as its own, its results and counts are its own, and every request ends
// with the same end steps and the same commit. A request refused on its own
// (unauthorized, its recovery not open, the account importing) is answered
// so, in p.err, and the others join without it; when every request is
// refused, the transaction rolls back with the first refusal.
func (s *Service) recoveryUploadsInPlace(ctx context.Context, parts []*uploadPart, keys []storage.ReceiptKey, cheap bool) error {
	accountID := parts[0].req.AccountID
	now := s.Now().UnixMilli()
	secrets := make([][]preparedSecret, len(parts))
	for i, p := range parts {
		var err error
		if secrets[i], err = s.prepareSecrets(accountID, p.req.Secrets); err != nil {
			return err
		}
	}
	// An upload that joins holds the account's rebuild claim across its
	// live transaction (PROTOCOL §17.14): no derivation runs while it joins,
	// so none publishes what it holds without having derived it; while one
	// runs, the upload is busy. A cheap evaluation joins nothing (it rolls
	// back an upload that would) and is answered at once.
	release := func() {}
	if cheap {
		if err := s.jobPoint("cheap"); err != nil {
			return err
		}
	} else {
		claimed, ok := s.claimRebuild(accountID)
		if !ok {
			return errRebuildClaimed
		}
		release = claimed
	}
	defer func() {
		if release != nil {
			release()
		}
	}()
	type joining struct {
		p       *uploadPart
		rec     storage.Recovery
		j       *joiner
		entries []RecoveryEntry
		results []RecoveryResult
		final   []bool
		frames  map[string]*frame
	}
	var report RebuildReport
	var finished, b *commitBuilder
	var finalHead storage.Head
	var derived, staged bool
	err := s.Store.Write(ctx, func(tx *storage.WriteTx) error {
		report = RebuildReport{}
		finished, staged = nil, false
		var list []*joining
		var refused error
		for _, p := range parts {
			p.resp, p.err = nil, nil
			rec, err := s.uploadable(tx, p.req, p.authorize)
			var pe *Error
			switch {
			case errors.As(err, &pe) && len(parts) > 1:
				p.err = err
				if refused == nil {
					refused = err
				}
				continue
			case err != nil:
				return err
			}
			list = append(list, &joining{p: p, rec: rec})
		}
		if len(list) == 0 {
			return refused
		}
		if err := s.expireFrames(tx); err != nil {
			return err
		}
		acct := tx.Account(accountID)
		// The floor guard's F (a compacted account without a replay base
		// refuses every entry, as if F were at its head).
		floor, err := guardFloor(s.Store, acct)
		if err != nil {
			return err
		}
		if _, _, advancing, err := acct.BaseAdvance(); err != nil {
			return err
		} else if advancing && !cheap {
			return errBusy // the base moves forward; the upload is tried again
		}
		if err := acct.DeferForeignKeys(); err != nil {
			return err
		}
		// What the requests join is held (with what an earlier staged upload
		// joined, if its derivation has not published yet): a derivation in
		// place publishes it in this transaction, a staged one in its commit.
		if err := acct.HoldJoins(); err != nil {
			return err
		}
		for i, p := range parts {
			if p.err == nil {
				if err := s.putSecrets(acct, accountID, secrets[i]); err != nil {
					return err
				}
			}
		}
		// Framed facts first: every part's receipt is verified, and a frame a request
		// completes is assembled in memory, so its fact takes part in the evidence check like any
		// other entry (PROTOCOL §6.11). Every request's evidence is checked before anything is
		// stored or joined (a transition discards stored parts). Parts of frames still
		// incomplete are stored after the check.
		for _, x := range list {
			req := x.p.req
			x.j = &joiner{s: s, tx: tx, acct: acct, accountID: accountID, installID: req.InstallID, recoveryID: req.RecoveryID, keys: keys, now: now,
				cheap: cheap}
			x.j.floor = floor
			x.entries, x.results, x.final, x.frames = x.j.frames(req.Entries)
			if x.j.err != nil {
				return x.j.err
			}
			if err := x.j.evidence(x.entries, x.final, req.SameTimeline); err != nil {
				return err
			}
		}
		rev, err := acct.NextRevision()
		if err != nil {
			return err
		}
		changed := false
		var steps RecoveryEndSteps
		for _, x := range list {
			j, req := x.j, x.p.req
			j.storeParts(req.Entries, x.results, x.final, x.frames)
			if j.err != nil {
				return j.err
			}
			j.rev = storage.AtPublication
			// Entries join in the order their dependencies allow: an entry whose
			// dependency another entry of the request supplies waits for it
			// (clients upload in causal order; this keeps a request whole when
			// they do not).
			var pending []int
			for i := range x.entries {
				if !x.final[i] {
					pending = append(pending, i)
				}
			}
			for progress := true; progress && len(pending) > 0; {
				progress = false
				var again []int
				for _, i := range pending {
					res := j.join(x.entries[i])
					if j.err != nil {
						return j.err
					}
					if res.Status == "dependency_missing" {
						again = append(again, i)
					} else {
						progress = true
					}
					x.results[i] = res
				}
				pending = again
			}
			if cheap && j.changed {
				return errWouldJoin
			}
			for _, i := range pending {
				j.count(x.results[i])
			}
			// An assembled frame is done with once its fact is joined (or known
			// or refused); one waiting for a dependency keeps its parts, so a
			// later request completes it.
			j.settleFrames(req.Entries, x.results, x.frames)
			if j.err != nil {
				return j.err
			}
			changed = changed || j.changed
			steps.Resolutions = steps.Resolutions || req.Steps.Resolutions
			steps.Unify = steps.Unify || req.Steps.Unify
		}
		// The derivation: in place for a small account without a replay
		// base; else staged once this transaction has committed (PROTOCOL
		// §17.14), from the restore checkpoint, the replay base or an empty
		// base: the account is marked pending, the joins stay held, and the
		// end steps and the upload's commit come at the derivation's
		// publication. A derivation in place publishes the held joins first.
		if changed {
			if staged, err = s.derivesStaged(acct); err != nil {
				return err
			}
		}
		var heldAccepted, heldDecisions []any
		switch {
		case changed && !staged:
			if heldAccepted, heldDecisions, err = acct.PublishJoined(rev); err != nil {
				return err
			}
		case !changed:
			acct.StopHolding() // nothing joined; what is held stays so
		}
		derive := func(report *RebuildReport) error {
			_, err := s.rebuildAccount(acct, accountID, true, report, b)
			return err
		}
		b = &commitBuilder{key: keys[0], ids: map[string]bool{}, random: s.random()}
		if changed && !staged {
			if err := derive(&report); err != nil {
				return err
			}
			for _, rec := range report.Changed {
				b.record(rec)
			}
		}
		if !staged {
			before := len(b.decisions)
			if err := s.endSteps(acct, accountID, rev, now, b, steps); err != nil {
				return err
			}
			made := slices.Clone(b.decisions[before:]) // the end steps' decisions
			if cheap && resolved(made) {
				return errWouldJoin
			}
			if resolved(made) {
				// A provisional resolution made now lets the registration's
				// dependents (its own archive's listening and favorites,
				// replayed before it existed) take effect: the account is
				// derived again with it before anything is published.
				again := RebuildReport{}
				if err := derive(&again); err != nil {
					return err
				}
				for _, r := range again.Changed {
					b.record(r)
				}
				report.Mismatches = append(report.Mismatches, again.Mismatches...)
			}
			// No commit publishes keys that differ from the replay's order, a
			// commit of recovery uploads only included (PROTOCOL §7.6).
			namespace, err := acct.Namespace()
			if err != nil {
				return err
			}
			// A request publishes keys at its end steps (the reference's
			// recovery_end; every API request carries them): recovered entries
			// inside a request publish no layout.
			if err := s.publishQueue(&ApplyContext{Account: acct, AccountID: accountID, Namespace: namespace, NormalizedTime: now,
				ReceiveTime: now, Revision: rev, commit: b}, changed, steps != RecoveryEndSteps{}); err != nil {
				return err
			}
			// The commit carries each changed record as it is stored now.
			if err := settleRecords(acct, b); err != nil {
				return err
			}
		}
		if staged {
			// One upload is one commit: the derivation's publication carries
			// the joins, held until then.
			if err := acct.MarkDerivation(steps.Resolutions, steps.Unify, now); err != nil {
				return err
			}
			var accepted, decisions []any
			for _, x := range list {
				for _, a := range x.j.accepted {
					accepted = append(accepted, a)
				}
				for _, d := range x.j.decisions {
					decisions = append(decisions, d)
				}
			}
			if err := acct.KeepJoinedBody(accepted, decisions); err != nil {
				return err
			}
		} else {
			for _, a := range heldAccepted {
				b.accepted = append(b.accepted, a.(map[string]any))
			}
			for _, d := range heldDecisions {
				b.decisions = append(b.decisions, d.(map[string]any))
			}
			for _, x := range list {
				b.accepted = append(b.accepted, x.j.accepted...)
				b.decisions = append(b.decisions, x.j.decisions...)
			}
			if len(b.accepted) > 0 || len(b.decisions) > 0 || len(b.records) > 0 {
				if _, _, err := acct.AppendCommit(b.body()); err != nil {
					return err
				}
			}
		}
		for _, x := range list {
			add := x.j.counts
			add.Mismatches = int64(len(report.Mismatches))
			if err := recordProblems(acct, x.rec, x.j.problems, add, now, true); err != nil {
				return err
			}
		}
		head, err := acct.Head()
		if err != nil {
			return err
		}
		cursor, err := contract.Cursor{LogID: head.LogID, Epoch: head.Epoch, Seq: head.Seq, Digest: head.Digest}.Encode()
		if err != nil {
			return err
		}
		for _, x := range list {
			if err := x.p.job.publish(tx); err != nil {
				return err
			}
			x.p.resp = &RecoveryUploadResponse{Head: cursor, Results: x.results}
		}
		finished, finalHead, derived = b, head, changed && !staged
		return nil
	})
	if err != nil {
		return err
	}
	if derived {
		derivations.all.Add(1)
	}
	if finished != nil {
		finished.runAfter(finalHead)
	}
	if v2, final := protocol2Uploads(parts); v2 {
		// Protocol 2 (PROTOCOL §17.14): the account's one derivation starts
		// at once when a device has nothing more to upload, otherwise after
		// the fallback; the upload is answered once its joins committed, and
		// the device's catch-up waits for the publication.
		if staged || final {
			release()
			release = nil
			s.startDerivation(accountID, final)
		}
		staged = false
	}
	if staged {
		// The joins are committed; the account derives now, staged, and the
		// answers carry the head its publication leaves.
		release()
		release = nil
		rep, err := s.deriveNow(accountID)
		if err != nil {
			slog.Warn("recovery: the upload's derivation did not publish; it is pending", "account", accountID, "error", err)
		} else {
			derivations.all.Add(1)
			if rep.From == "base" {
				derivations.base.Add(1)
			}
			report.Mismatches = rep.Mismatches
		}
		if head, herr := s.Store.Head(ctx, accountID); herr == nil {
			if cursor, cerr := (contract.Cursor{LogID: head.LogID, Epoch: head.Epoch, Seq: head.Seq, Digest: head.Digest}).Encode(); cerr == nil {
				for _, p := range parts {
					if p.resp != nil {
						p.resp.Head = cursor
					}
				}
			}
		}
	}
	if n := len(report.Mismatches); n > 0 {
		slog.Info("recovery: replay results differ from receipts; the receipts decide", "account", accountID, "count", n,
			"first", report.Mismatches[:min(n, 3)])
	}
	return nil
}

// protocol2Uploads reports whether every joint upload request answered is
// protocol 2 (a protocol-1 request among them is answered derived, as
// protocol 1 defines), and whether any of them carries final.
func protocol2Uploads(parts []*uploadPart) (all, final bool) {
	all = true
	for _, p := range parts {
		if p.err == nil {
			all = all && p.req.Protocol >= Version2
			final = final || p.req.Final
		}
	}
	return all, final
}

// uploadable authorizes an upload request in its transaction and returns its
// recovery: open, the uploader's, and no import reserving the account.
func (s *Service) uploadable(tx *storage.WriteTx, req RecoveryUploadRequest, authorize Authorize) (storage.Recovery, error) {
	inst, err := authorize(tx)
	if err != nil {
		return storage.Recovery{}, err
	}
	if inst.InstallID != req.InstallID {
		return storage.Recovery{}, protoErr(403, "forbidden", "install_id is not this credential's installation.")
	}
	acct := tx.Account(req.AccountID)
	rec, err := acct.Recovery(req.RecoveryID)
	if errors.Is(err, storage.ErrNotFound) {
		return rec, errRecoveryNotOpen
	} else if err != nil {
		return rec, err
	}
	if rec.InstallID != req.InstallID {
		return rec, protoErr(403, "forbidden", "This recovery belongs to another installation.")
	}
	return rec, nil
}

// timelineFence is what an uploader's own epoch transition leaves as its
// authority: the account's credentials version right after it, and the
// timeline it made (the account's epoch then; epochs are never reused).
type timelineFence struct {
	version, epoch int64
}

// installationAuthorize authorizes an uploader after the epoch transition
// its own request ran, which may have signed devices out: the account is
// still on the timeline that transition made (no later transition), its
// installation is still the account's, not
// revoked and not superseded, the account is active, and its credentials
// version is still the fence's (no password change or reset since).
func installationAuthorize(accountID, installID string, fence timelineFence) Authorize {
	return func(tx *storage.WriteTx) (*storage.Installation, error) {
		acct := tx.Account(accountID)
		if head, err := acct.Head(); err != nil {
			return nil, err
		} else if head.Epoch != fence.epoch {
			return nil, protoErr(401, "unauthorized", "Sign in again.")
		}
		inst, err := acct.Installation(installID)
		if errors.Is(err, storage.ErrNotFound) {
			return nil, protoErr(401, "unauthorized", "Sign in again.")
		} else if err != nil {
			return nil, err
		}
		if inst.RevokedAt != nil {
			return nil, protoErr(401, "unauthorized", "Sign in again.")
		}
		if inst.SupersededBy != "" {
			return nil, protoErr(409, "installation_superseded", "This installation was replaced; use its successor.")
		}
		if state, err := acct.State(); err != nil {
			return nil, err
		} else if state != "active" {
			return nil, protoErr(403, "forbidden", "This account is not active.")
		}
		if v, err := acct.CredentialsVersion(); err != nil {
			return nil, err
		} else if v != fence.version {
			return nil, protoErr(401, "unauthorized", "Sign in again.")
		}
		return &inst, nil
	}
}

// endSteps runs the end-of-request steps in the request's commit, after
// the rebuild, as a server commit's decisions are made.
func (s *Service) endSteps(acct *storage.AccountTx, accountID string, rev storage.Revision, now int64, b *commitBuilder,
	steps RecoveryEndSteps) error {
	fn := s.Registry.recoveryEnd
	if fn == nil || steps == (RecoveryEndSteps{}) {
		return nil
	}
	namespace, err := acct.Namespace()
	if err != nil {
		return err
	}
	template := ApplyContext{Account: acct, AccountID: accountID, Namespace: namespace, NormalizedTime: now, ReceiveTime: now,
		Revision: rev, commit: b, batch: true}
	c := template
	c.flush = func() error { return flushDirty(b, template) }
	if err := fn(&c, steps); err != nil {
		return err
	}
	return flushDirty(b, template)
}

// RecoveryEnd runs end-of-request steps on their own (a request boundary
// with nothing joined) as a server commit.
func (s *Service) RecoveryEnd(ctx context.Context, accountID string, steps RecoveryEndSteps) error {
	return s.recoveryEnd(ctx, accountID, steps, false)
}

// recoveryEnd is RecoveryEnd; a staged account's derivation runs in the
// request (protocol 1), or (protocol 2's finish, PROTOCOL §17.14) the one
// pending, whose end steps these are, starts in the background.
func (s *Service) recoveryEnd(ctx context.Context, accountID string, steps RecoveryEndSteps, background bool) error {
	keys, err := s.Store.ReceiptKeys(ctx)
	if err != nil || len(keys) == 0 {
		return fmt.Errorf("protocol: no receipt key: %v", err)
	}
	now := s.Now().UnixMilli()
	var finished *commitBuilder
	var head storage.Head
	pending := false
	// Protocol 1's end steps derive the account in their transaction, or mark
	// the staged derivation that does: they change derived state, under the
	// account's rebuild claim (busy while a derivation or the replay base's
	// work runs, PROTOCOL §6.11). Protocol 2's finish starts the derivation,
	// which takes the claim itself (§17.14).
	release := func() {}
	if !background {
		claimed, ok := s.claimRebuild(accountID)
		if !ok {
			return errBusy
		}
		release = claimed
	}
	err = s.Store.Write(ctx, func(tx *storage.WriteTx) error {
		finished, pending = nil, false
		acct := tx.Account(accountID)
		rev, err := acct.NextRevision()
		if err != nil {
			return err
		}
		// A staged account runs them in its derivation (PROTOCOL §17.14):
		// the provisional resolutions in its staging file, with their
		// registrations' dependents, and unification at its publication.
		// In protocol 2 every derivation ends with them, so a finish only
		// starts the one pending, if any.
		if staged, err := s.derivesStaged(acct); err != nil {
			return err
		} else if staged {
			pending = true
			if background {
				return nil
			}
			return acct.MarkDerivation(steps.Resolutions, steps.Unify, now)
		}
		b := &commitBuilder{key: keys[0], ids: map[string]bool{}, random: s.random()}
		if err := s.endSteps(acct, accountID, rev, now, b, steps); err != nil {
			return err
		}
		// A provisional resolution made now lets its registration's
		// dependents, and an entry held back for what it creates, take
		// effect: the account is derived again with it, as after an
		// upload's end steps.
		derived := resolved(b.decisions)
		if derived {
			var report RebuildReport
			if _, err := s.rebuildAccount(acct, accountID, true, &report, b); err != nil {
				return err
			}
			for _, r := range report.Changed {
				b.record(r)
			}
		}
		namespace, err := acct.Namespace()
		if err != nil {
			return err
		}
		if err := s.publishQueue(&ApplyContext{Account: acct, AccountID: accountID, Namespace: namespace, NormalizedTime: now, ReceiveTime: now,
			Revision: rev, commit: b}, derived, true); err != nil {
			return err
		}
		if derived {
			// The commit carries each changed record as it is stored now.
			if err := settleRecords(acct, b); err != nil {
				return err
			}
		}
		if len(b.decisions) > 0 || len(b.records) > 0 {
			if _, _, err = acct.AppendCommit(b.body()); err != nil {
				return err
			}
		}
		if head, err = acct.Head(); err != nil {
			return err
		}
		finished = b
		return nil
	})
	release()
	if err == nil && finished != nil {
		finished.runAfter(head)
	}
	if err == nil && pending && background {
		s.startDerivation(accountID, true)
	} else if err == nil && pending {
		if _, derr := s.deriveNow(accountID); derr != nil {
			slog.Warn("recovery: the end steps' derivation did not publish; it is pending", "account", accountID, "error", derr)
		}
	}
	return err
}

// joiner verifies and inserts one request's entries.
type joiner struct {
	s         *Service
	tx        *storage.WriteTx
	acct      *storage.AccountTx
	accountID string
	installID string
	// recoveryID is the recovery the request belongs to: its frames are
	// discarded when it finishes.
	recoveryID string
	keys       []storage.ReceiptKey
	now        int64
	rev        storage.Revision
	err        error

	changed bool // an entry was joined or a receipt replaced
	// floor is the account's replay base as the main file records it (nil
	// without one): the floor guard refuses what would change what lies at
	// or before it (PROTOCOL §17.13).
	floor *storage.BaseState
	// cheap refuses lost-timeline evidence with errWouldJoin rather than
	// running the transition (recoveryUploadCheap).
	cheap     bool
	accepted  []map[string]any // the commit's recovered facts with their original receipts
	decisions []map[string]any // the commit's recovered decisions as recorded
	counts    RecoveryCounts
	problems  []RecoveryProblem
}

func (j *joiner) fail(err error) {
	if j.err == nil {
		j.err = err
	}
}

// verified is a parsed, MAC-verified entry.
type verified struct {
	kind     string
	id       string
	fact     *Archived
	receipt  Receipt
	rawRcpt  map[string]any
	decision map[string]any
	drow     storage.DecisionRow
	status   string // a final status found while verifying ("" to join)
}

// verify parses an entry and checks its MAC (PROTOCOL §6.11).
func (j *joiner) verify(e RecoveryEntry) verified {
	switch {
	case e.Decision != nil:
		return j.verifyDecision(e.Decision)
	case e.Fact != nil:
		return j.verifyFact(e.Fact, e.Receipt)
	}
	return verified{kind: "fact", status: "invalid"}
}

func (j *joiner) key(id string) []byte {
	for _, k := range j.keys {
		if k.ID == id {
			return k.Secret
		}
	}
	return nil
}

var receiptMembers = map[string]bool{"op_id": true, "content_hash": true, "outcome": true, "reason": true, "normalized_time": true,
	"epoch": true, "seq": true, "index": true, "frontier": true, "sort_values": true, "key_id": true, "mac": true}

func (j *joiner) verifyFact(a *Archived, raw map[string]any) verified {
	v := verified{kind: "fact", id: a.OpID, fact: a, rawRcpt: raw}
	if raw == nil || ContainsCredentialURL(a.Object) {
		v.status = "invalid"
		return v
	}
	if v.receipt, v.status = j.verifyReceipt(raw); v.status != "" {
		return v
	}
	if r := v.receipt; r.OpID != a.OpID || r.ContentHash != a.ContentHash {
		v.status = "invalid_receipt" // a receipt of another fact or content
	} else if a.Fact == nil && r.Outcome != "rejected" {
		v.status = "invalid"
	}
	return v
}

// verifyReceipt parses a receipt and checks its MAC (PROTOCOL §6.11): its
// status is "" when it verifies, else "invalid" or "invalid_receipt".
func (j *joiner) verifyReceipt(raw map[string]any) (Receipt, string) {
	for k := range raw {
		if !receiptMembers[k] {
			return Receipt{}, "invalid"
		}
	}
	keyID, _ := raw["key_id"].(string)
	secret := j.key(keyID)
	if secret == nil || !contract.VerifyMAC(secret, j.accountID, raw) {
		return Receipt{}, "invalid_receipt"
	}
	r, err := parseReceipt(mustCanonical(raw))
	if err != nil {
		return Receipt{}, "invalid"
	}
	r.ContentHash, _ = raw["content_hash"].(string)
	r.KeyID = keyID
	switch r.Outcome {
	case "applied", "superseded", "not_applied", "rejected":
	default:
		return Receipt{}, "invalid"
	}
	if r.Epoch < 1 || r.Seq < 1 || r.Index < 0 || (r.Outcome == "rejected" && r.Frontier == nil) {
		return Receipt{}, "invalid"
	}
	return r, ""
}

var decisionMembers = map[string]bool{"decision_id": true, "decision_type": true, "decision_version": true, "dependencies": true,
	"normalized_time": true, "epoch": true, "seq": true, "index": true, "subject": true, "inputs": true, "result": true,
	"key_id": true, "mac": true}

func (j *joiner) verifyDecision(d map[string]any) verified {
	id, _ := d["decision_id"].(string)
	v := verified{kind: "decision", id: id, decision: d}
	for k := range d {
		if !decisionMembers[k] {
			v.status = "invalid"
			return v
		}
	}
	keyID, _ := d["key_id"].(string)
	secret := j.key(keyID)
	if !contract.ValidUUID(id) {
		v.status = "invalid"
		return v
	}
	if secret == nil || !contract.VerifyMAC(secret, j.accountID, d) {
		v.status = "invalid_receipt"
		return v
	}
	typ, _ := d["decision_type"].(string)
	subject, _ := d["subject"].(string)
	epoch, ok1 := integer(d["epoch"])
	seq, ok2 := integer(d["seq"])
	nt, ok3 := integer(d["normalized_time"])
	_, okInputs := d["inputs"].(map[string]any)
	_, okResult := d["result"].(map[string]any)
	deps, okDeps := d["dependencies"].([]any)
	if !ok1 || !ok2 || !ok3 || !okInputs || !okResult || !okDeps || epoch < 1 || seq < 1 || j.s.Registry.admit(typ) == nil {
		v.status = "invalid"
		return v
	}
	for _, x := range deps {
		if _, ok := x.(string); !ok {
			v.status = "invalid"
			return v
		}
	}
	canonical, err := contract.Canonical(d)
	if err != nil {
		v.status = "invalid"
		return v
	}
	v.drow = storage.DecisionRow{DecisionID: id, DecisionType: typ, Subject: subject, Epoch: epoch, Seq: seq, NormalizedTime: nt,
		Decision: canonical}
	return v
}

func mustCanonical(v any) []byte {
	b, _ := contract.Canonical(v)
	return b
}

// evidence runs the restore transition before anything is joined when a
// verified entry the archive does not hold names an epoch at or above the
// account's current one (PROTOCOL §6.11). Conflicts, cross-kind included,
// are no evidence: a conflict changes nothing (PROTOCOL §6.11).
func (j *joiner) evidence(entries []RecoveryEntry, final []bool, sameTimeline bool) error {
	head, err := j.acct.Head()
	if err != nil {
		return err
	}
	top := int64(0)
	for i, e := range entries {
		if final[i] || e.Part != nil {
			continue
		}
		v := j.verify(e)
		if v.status != "" || (sameTimeline && v.kind == "fact") {
			continue
		}
		epoch := v.receipt.Epoch
		if v.kind == "decision" {
			epoch = v.drow.Epoch
			if _, err := j.acct.ArchivedDecision(v.id); err == nil {
				continue // known, or a conflict
			} else if !errors.Is(err, storage.ErrNotFound) {
				return err
			}
			if _, err := j.acct.Fact(v.id); err == nil {
				continue // the ID of a fact: a conflict
			} else if !errors.Is(err, storage.ErrNotFound) {
				return err
			}
			// A decision the floor guard refuses changes nothing (PROTOCOL
			// §17.13): no evidence.
			if reason, err := j.refusesDecision(v.drow); err != nil {
				return err
			} else if reason != "" {
				continue
			}
		} else {
			if _, err := j.acct.ArchivedDecision(v.id); err == nil {
				continue // the ID of a decision: a conflict
			} else if !errors.Is(err, storage.ErrNotFound) {
				return err
			}
			if known, err := j.acct.Fact(v.id); err == nil {
				r := v.receipt
				if known.ContentHash != v.fact.ContentHash || (r.Epoch == known.Epoch && r.Seq == known.Seq && r.Index == known.ReceiptIndex) {
					continue // a conflict, or the archived receipt
				}
				// An earlier receipt replaces the archived one and a later one
				// is kept: either is evidence unless the archive already holds
				// it.
				if sup, err := j.acct.SupersededReceipt(v.id, r.Epoch, r.Seq, r.Index); err != nil {
					return err
				} else if sup {
					continue
				}
				if j.refusesReceipt(&known, v.receipt, false) {
					continue // refused by the floor guard: no evidence
				}
			} else if !errors.Is(err, storage.ErrNotFound) {
				return err
			} else if j.refusesReceipt(nil, v.receipt, false) {
				continue // refused by the floor guard: no evidence
			}
		}
		if epoch >= head.Epoch && epoch > top {
			top = epoch
		}
	}
	if top == 0 {
		return nil
	}
	if j.cheap {
		return errWouldJoin
	}
	return j.tx.EvidenceTransition(top)
}

// positionLess reports whether a receipt's position is before an archived
// fact's: (epoch, seq, index) (the op_id is the same).
func positionLess(r Receipt, f storage.FactRow) bool {
	if r.Epoch != f.Epoch {
		return r.Epoch < f.Epoch
	}
	if r.Seq != f.Seq {
		return r.Seq < f.Seq
	}
	return r.Index < f.ReceiptIndex
}

// join verifies and joins one entry.
func (j *joiner) join(e RecoveryEntry) RecoveryResult {
	switch {
	case e.Seal != nil:
		res := j.joinSeal(e.Seal)
		j.count(res)
		return res
	case e.Superseded != nil:
		res := j.joinSuperseded(e.Superseded)
		if res.Status != "dependency_missing" {
			j.count(res)
		}
		return res
	}
	v := j.verify(e)
	res := RecoveryResult{Kind: v.kind, ID: v.id, Status: v.status}
	if res.Status == "" {
		if v.kind == "decision" {
			res.Status, res.Missing = j.joinDecision(v)
		} else {
			res.Status, res.Missing = j.joinFact(v)
		}
		if reason, ok := strings.CutPrefix(res.Status, "before_floor:"); ok {
			res.Status, res.Reason = "before_floor", reason
		}
	}
	if res.Status != "dependency_missing" {
		j.count(res)
	}
	return res
}

func (j *joiner) count(res RecoveryResult) {
	c := &j.counts
	switch res.Status {
	case "joined":
		c.Joined++
	case "known":
		c.Known++
	case "replaced":
		c.Replaced++
	case "dependency_missing":
		c.DependencyMissing++
	case "invalid_receipt":
		c.InvalidReceipt++
	case "invalid":
		c.Invalid++
	case "conflict":
		c.Conflict++
	case "before_floor":
		c.BeforeFloor++
	}
	if res.Status == "invalid_receipt" || res.Status == "conflict" || res.Status == "before_floor" {
		j.problems = append(j.problems, RecoveryProblem{Kind: res.Kind, ID: res.ID, Status: res.Status})
	}
}

// available reports whether an ID is, or will be after the rebuild, a
// causal node or an archived fact (a dependency the joined entry may name).
func (j *joiner) available(id string, rejectedToo bool) (bool, error) {
	if _, err := j.acct.NodeTime(id); err == nil {
		return true, nil
	} else if !errors.Is(err, storage.ErrNotFound) {
		return false, err
	}
	if f, err := j.acct.Fact(id); err == nil {
		if rejectedToo || f.Outcome != "rejected" {
			return true, nil
		}
		// A fact a kept provisional receipt admitted is a node once the
		// request's rebuild runs.
		return j.acct.AdmittedByReceipts(id)
	} else if !errors.Is(err, storage.ErrNotFound) {
		return false, err
	}
	if _, err := j.acct.ArchivedDecision(id); err == nil {
		return true, nil
	} else if !errors.Is(err, storage.ErrNotFound) {
		return false, err
	}
	return false, nil
}

func (j *joiner) joinFact(v verified) (string, []string) {
	acct, a, r := j.acct, v.fact, v.receipt
	if _, err := acct.ArchivedDecision(a.OpID); err == nil {
		return "conflict", nil // the ID of a decision (PROTOCOL §6.11)
	} else if !errors.Is(err, storage.ErrNotFound) {
		j.fail(err)
		return "", nil
	}
	receipt := mustCanonical(v.rawRcpt)
	// A fact at or before F may have lost its bodies (compaction): the
	// guard reads its metadata, and its receipt_hash stands for its receipt.
	known, err := acct.Fact(a.OpID)
	switch {
	case err == nil:
		if known.ContentHash != a.ContentHash {
			return "conflict", nil // PROTOCOL §6.11: never replaces a receipt
		}
		if known.Epoch == r.Epoch && known.Seq == r.Seq && known.ReceiptIndex == r.Index {
			if len(known.Receipt) == 0 {
				// Compacted: its receipt_hash answers the byte comparison (PROTOCOL §17.3).
				h, err := acct.FactReceiptHash(a.OpID)
				if err != nil {
					j.fail(err)
					return "", nil
				}
				if h == "" || h != storage.ReceiptHash(receipt) {
					return "conflict", nil
				}
				return "known", nil
			}
			if !bytes.Equal(known.Receipt, receipt) {
				return "conflict", nil
			}
			return "known", nil
		}
		if sup, err := acct.SupersededReceipt(a.OpID, r.Epoch, r.Seq, r.Index); err != nil {
			j.fail(err)
			return "", nil
		} else if sup {
			return "known", nil // a superseded receipt
		}
		if j.refusesReceipt(&known, r, false) {
			return "before_floor:floor", nil
		}
		if !positionLess(r, known) {
			// A later receipt that admitted a fact the archive's receipt
			// rejects (a provisional acceptance of a lost timeline) is kept as
			// superseded, as if it had been archived first and the original
			// had replaced it: the fact is a node without effects (PROTOCOL §6.11)
			// from this commit, whatever the upload order. Any other later receipt is known.
			// A receipt kept now is published in the request's commit like any
			// recovered entry, so pull and snapshots carry it, and the account
			// is derived again: a node's causal time is the earliest of its
			// admitting receipts, a function of the archive whatever the
			// request order.
			kept, _, err := acct.KeepReceipt(a.OpID, r.Epoch, r.Seq, r.Index, receipt, r.Outcome != "rejected", [2]int64{j.rev.Epoch, j.rev.Seq}, j.now)
			if err != nil {
				j.fail(err)
				return "", nil
			}
			if kept {
				j.changed = true
				j.accepted = append(j.accepted, map[string]any{"fact": a.Object, "receipt": v.rawRcpt})
			}
			return "known", nil
		}
		// PROTOCOL §6.11: the original replaces the provisional receipt. An
		// original that admits a fact the archive's receipt rejects replaces
		// it whatever the fact's dependencies: the replay holds the fact back
		// until they exist (storage heldBack), so it takes effect when they
		// arrive without the original being uploaded again.
		row := j.factRow(a, r, receipt)
		row.NodePubEpoch, row.NodePubSeq = j.rev.Epoch, j.rev.Seq
		if err := acct.ReplaceReceipt(row, j.now); err != nil {
			j.fail(err)
			return "", nil
		}
		j.changed = true
		j.accepted = append(j.accepted, map[string]any{"fact": a.Object, "receipt": v.rawRcpt})
		return "replaced", nil
	case !errors.Is(err, storage.ErrNotFound):
		j.fail(err)
		return "", nil
	}
	// Not archived: a receipt at or before F is refused (guard a); its
	// dependencies (as push: nodes or archived rejected facts) and previous
	// fact must be held; a rejected receipt's frontier must be nodes.
	if j.refusesReceipt(nil, r, false) {
		return "before_floor:floor", nil
	}
	var missing []string
	need := func(id string, rejectedToo bool) {
		ok, err := j.available(id, rejectedToo)
		if err != nil {
			j.fail(err)
		}
		if !ok {
			missing = append(missing, id)
		}
	}
	if r.Outcome == "rejected" {
		for _, id := range r.Frontier {
			need(id, false)
		}
	} else if a.Fact != nil {
		for _, d := range a.Fact.Dependencies {
			need(d, true)
		}
	}
	if a.Fact != nil && a.Fact.PreviousOpID != "" {
		need(a.Fact.PreviousOpID, true)
	}
	if j.err != nil {
		return "", nil
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return "dependency_missing", slices.Compact(missing)
	}
	row := j.factRow(a, r, receipt)
	row.PubEpoch, row.PubSeq = j.rev.Epoch, j.rev.Seq
	row.NodePubEpoch, row.NodePubSeq = j.rev.Epoch, j.rev.Seq
	if err := acct.InsertFact(row); err != nil {
		j.fail(err)
		return "", nil
	}
	j.changed = true
	j.accepted = append(j.accepted, map[string]any{"fact": a.Object, "receipt": v.rawRcpt})
	return "joined", nil
}

func (j *joiner) factRow(a *Archived, r Receipt, receipt []byte) storage.FactRow {
	frontier := "[]"
	if r.Outcome == "rejected" {
		list := make([]any, len(r.Frontier))
		for i, id := range r.Frontier {
			list[i] = id
		}
		frontier = string(mustCanonical(list))
	}
	typ, version := "", int64(0)
	if v, ok := a.Object["type"].(string); ok {
		typ = v
	}
	if n, ok := integer(a.Object["type_version"]); ok {
		version = n
	}
	return storage.FactRow{OpID: a.OpID, ContentHash: a.ContentHash, Fact: a.Canonical, Receipt: receipt, Type: typ, TypeVersion: version,
		Outcome: r.Outcome, Frontier: frontier, Epoch: r.Epoch, Seq: r.Seq, ReceiptIndex: r.Index}
}

func (j *joiner) joinDecision(v verified) (string, []string) {
	acct := j.acct
	if known, err := acct.Fact(v.id); err == nil && known.OpID != "" {
		return "conflict", nil
	} else if err != nil && !errors.Is(err, storage.ErrNotFound) {
		j.fail(err)
		return "", nil
	}
	if known, err := acct.ArchivedDecision(v.id); err == nil {
		// A compacted decision is known: its ID is this server's and the
		// upload's MAC verified, so it is the same decision.
		if known.Decision != nil && !bytes.Equal(known.Decision, v.drow.Decision) {
			return "conflict", nil
		}
		return "known", nil
	} else if !errors.Is(err, storage.ErrNotFound) {
		j.fail(err)
		return "", nil
	}
	// A decision ranked at or before F (guard a), or one that would change
	// what an entry before F read of its subject (guard c), is refused.
	if reason, err := j.refusesDecision(v.drow); err != nil {
		j.fail(err)
		return "", nil
	} else if reason != "" {
		return "before_floor:" + reason, nil
	}
	var missing []string
	deps, _ := v.decision["dependencies"].([]any)
	for _, x := range deps {
		id, _ := x.(string)
		ok, err := j.available(id, false)
		if err != nil {
			j.fail(err)
			return "", nil
		}
		if !ok {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return "dependency_missing", slices.Compact(missing)
	}
	row := v.drow
	row.PubEpoch, row.PubSeq = j.rev.Epoch, j.rev.Seq
	if err := acct.InsertDecision(row); err != nil {
		j.fail(err)
		return "", nil
	}
	j.changed = true
	j.decisions = append(j.decisions, v.decision)
	return "joined", nil
}

// atOrBeforeFloor reports whether a receipt or rank position lies at or
// before the account's recovery floor (false without a replay base).
func (j *joiner) atOrBeforeFloor(at storage.Revision) bool {
	return j.floor != nil && !at.After(j.floor.At)
}

// refusesReceipt reports whether the floor guard refuses a fact's receipt
// (PROTOCOL §17.13), known being the archived fact (nil: not archived) of
// the same content at another position, not superseded: a new receipt at
// or before F (guard a); an earlier receipt replacing one, or a later one
// kept beside it (an admitting one for a rejected fact; any version
// uploaded as superseded), where either lies at or before F (guard b).
func (j *joiner) refusesReceipt(known *storage.FactRow, r Receipt, superseded bool) bool {
	at := storage.Revision{Epoch: r.Epoch, Seq: r.Seq}
	if known == nil {
		return j.atOrBeforeFloor(at)
	}
	either := j.atOrBeforeFloor(storage.Revision{Epoch: known.Epoch, Seq: known.Seq}) || j.atOrBeforeFloor(at)
	if positionLess(r, *known) || superseded {
		return either
	}
	return either && known.Outcome == "rejected" && r.Outcome != "rejected"
}

// refusesDecision is the floor guard's reason for refusing a decision the
// archive does not hold ("" when it does not): "floor" for a rank at or
// before F (guard a), "prefix_read" for one that would change a recorded
// subject read (guard c).
func (j *joiner) refusesDecision(d storage.DecisionRow) (string, error) {
	if j.atOrBeforeFloor(storage.Revision{Epoch: d.Epoch, Seq: d.Seq}) {
		return "floor", nil
	}
	if read, err := j.changesSubjectRead(d); err != nil || read {
		return "prefix_read", err
	}
	return "", nil
}

// changesSubjectRead reports whether joining a decision would change a
// subject read the replay base recorded (PROTOCOL §17.13 guard c): it ranks
// before the effective decision an entry at or before F read, or that entry
// read that there was none. It applies whatever the positions involved.
func (j *joiner) changesSubjectRead(d storage.DecisionRow) (bool, error) {
	if j.floor == nil {
		return false, nil
	}
	reads, err := j.acct.SubjectReads(d.DecisionType, d.Subject)
	if err != nil {
		return false, err
	}
	for _, x := range reads {
		if x.Value == "none" || x.Target == nil {
			return true, nil
		}
		id, _, _ := strings.Cut(x.Value, ":")
		recorded := archiveEntry{epoch: x.Target.Epoch, seq: x.Target.Seq, id: id}
		if entryLess(archiveEntry{epoch: d.Epoch, seq: d.Seq, id: d.DecisionID}, recorded) {
			return true, nil
		}
	}
	return false, nil
}

// frame is a framing transaction of one request.
type frame struct {
	tx      string
	entries []int // the request's part entries, in order
	done    int   // the entry that carries the assembled fact (-1: incomplete)
	slot    int64 // its stored parts' slot when the request began (0: none)
}

// MaxRecoveryFrames and MaxRecoveryFrameBytes bound an installation's open
// recovery frames (incomplete, or complete and waiting for a dependency) and
// the plaintext bytes of their stored parts.
// A client uploads a frame's parts in one request or a few consecutive ones,
// so a correct client holds one or two.
const (
	MaxRecoveryFrames     = 16
	MaxRecoveryFrameBytes = 4 * MaxFramedFact
)

// RecoveryFrameLifetime is how long an unused recovery frame is kept: an
// abandoned upload's parts expire.
const RecoveryFrameLifetime = 24 * time.Hour

// verifyPart checks a part's receipt (PROTOCOL §6.11): its MAC
// and that it names the frame's content.
func (j *joiner) verifyPart(e RecoveryEntry) string {
	raw := e.Receipt
	if raw == nil {
		return "invalid"
	}
	for k := range raw {
		if !receiptMembers[k] {
			return "invalid"
		}
	}
	keyID, _ := raw["key_id"].(string)
	secret := j.key(keyID)
	if secret == nil || !contract.VerifyMAC(secret, j.accountID, raw) {
		return "invalid_receipt"
	}
	if h, _ := raw["content_hash"].(string); h != e.Part.ContentHash {
		return "invalid_receipt"
	}
	return ""
}

// frames verifies every part entry's receipt and assembles in memory each
// frame this request completes with the parts already stored: its last part
// entry carries the fact (with that part's receipt), its other part entries
// answer part_stored. It returns the entries to check and join, the results
// so far, which entries are final, and the frames by transaction.
func (j *joiner) frames(in []RecoveryEntry) ([]RecoveryEntry, []RecoveryResult, []bool, map[string]*frame) {
	entries := slices.Clone(in)
	results := make([]RecoveryResult, len(in))
	final := make([]bool, len(in))
	frames := map[string]*frame{}
	var order []string
	for i, e := range in {
		if e.Part == nil {
			continue
		}
		res := RecoveryResult{Kind: "part", ID: e.Part.TransactionID}
		if st := j.verifyPart(e); st != "" {
			res.Status = st
			results[i], final[i] = res, true
			j.count(res)
			continue
		}
		f := frames[e.Part.TransactionID]
		if f == nil {
			f = &frame{tx: e.Part.TransactionID, done: -1}
			frames[f.tx] = f
			order = append(order, f.tx)
		}
		f.entries = append(f.entries, i)
	}
	for _, tx := range order {
		f := frames[tx]
		seq, err := j.acct.RecoveryFrameSlot(j.installID, tx)
		if err != nil {
			j.fail(err)
			return nil, nil, nil, nil
		}
		var stored []storage.PartMeta
		if seq != 0 {
			if stored, err = j.acct.PartsMeta(j.installID, seq); err != nil {
				j.fail(err)
				return nil, nil, nil, nil
			}
		}
		f.slot = seq
		first := in[f.entries[0]].Part
		isStored := map[int]bool{}
		bad := false
		for _, m := range stored {
			if m.TransactionID != tx || !first.sameFraming(m.Count, m.ContentHash) {
				bad = true
			}
			isStored[m.Index] = true
		}
		// Each index counts once; a part repeated in the request must be
		// identical, as one repeating a stored part must
		// (checked when assembling).
		sent := map[int][]byte{}
		for _, i := range f.entries {
			p := in[i].Part
			if !p.sameFraming(first.Count, first.ContentHash) {
				bad = true
			}
			if d, dup := sent[p.Index]; dup {
				if !bytes.Equal(d, p.Data) {
					bad = true
				}
				continue
			}
			sent[p.Index] = p.Data
		}
		have := len(sent)
		for idx := range isStored {
			if _, ok := sent[idx]; !ok {
				have++
			}
		}
		if bad {
			for _, i := range f.entries {
				results[i], final[i] = RecoveryResult{Kind: "part", ID: tx, Status: "invalid_part"}, true
			}
			continue
		}
		if have < first.Count {
			continue // stored after the evidence check
		}
		// Complete: assemble the stored parts and this request's.
		var buf bytes.Buffer
		p := &pusher{s: j.s, acct: j.acct, accountID: j.accountID, inst: &storage.Installation{InstallID: j.installID}}
		differs := false
		for idx := 0; idx < first.Count; idx++ {
			data, ok := sent[idx]
			if isStored[idx] {
				raw, err := j.acct.PartData(j.installID, seq, idx)
				var kept []byte
				if err == nil {
					kept, err = p.openPart(seq, idx, raw)
				}
				if err != nil {
					j.fail(err)
					return nil, nil, nil, nil
				}
				if ok && !bytes.Equal(kept, data) {
					differs = true
				}
				data = kept
			}
			buf.Write(data)
		}
		last := f.entries[len(f.entries)-1]
		archived, ok := reassemble(buf.Bytes(), first.ContentHash)
		if differs || !ok {
			// It can never complete: discard it, so it can be framed again.
			if err := j.acct.DropRecoveryFrame(j.installID, tx); err != nil {
				j.fail(err)
			}
			for _, i := range f.entries {
				results[i], final[i] = RecoveryResult{Kind: "part", ID: tx, Status: "invalid_part"}, true
			}
			continue
		}
		f.done = last
		entries[last] = RecoveryEntry{Fact: archived, Receipt: in[last].Receipt}
		present := make([]int, first.Count)
		for k := range present {
			present[k] = k
		}
		for _, i := range f.entries {
			if i != last {
				results[i], final[i] = RecoveryResult{Kind: "part", ID: tx, Status: "part_stored", PartsPresent: present}, true
			}
		}
	}
	return entries, results, final, frames
}

// storeParts stores the parts of frames this request leaves incomplete (as
// push's parts; PROTOCOL §6.10 ownership by the first framing transaction).
func (j *joiner) storeParts(in []RecoveryEntry, results []RecoveryResult, final []bool, frames map[string]*frame) {
	for _, f := range frames {
		if f.done >= 0 {
			continue
		}
		var parts []*Part
		var idx []int
		for _, i := range f.entries {
			if !final[i] {
				parts, idx = append(parts, in[i].Part), append(idx, i)
			}
		}
		if len(parts) == 0 {
			continue
		}
		slot, ok := j.makeRoom(f, parts, frames)
		if j.err != nil {
			return
		}
		if !ok {
			for _, i := range idx {
				results[i], final[i] = RecoveryResult{Kind: "part", ID: f.tx, Status: "invalid_part"}, true
			}
			continue
		}
		for k, part := range parts {
			i := idx[k]
			res := RecoveryResult{Kind: "part", ID: f.tx}
			p := &pusher{s: j.s, acct: j.acct, accountID: j.accountID, inst: &storage.Installation{InstallID: j.installID}}
			var pr PushResult
			if _, done := p.part(PushOp{InstallSeq: slot, Part: part}, &pr); p.err != nil {
				j.fail(p.err)
				return
			} else if done {
				pr.Status = "part_stored" // completed by a concurrent request: joined by the next one
			}
			res.Status, res.PartsPresent = pr.Status, pr.PartsPresent
			if res.Status == "installation_conflict" {
				res.Status = "invalid_part"
			}
			results[i], final[i] = res, true
		}
		if err := j.dropEmpty(f.tx, slot); err != nil {
			j.fail(err)
			return
		}
	}
}

// makeRoom returns the slot a frame's parts are stored in, opening the frame if
// it is new, within the installation's bounds: the least recently used other
// frames are discarded until the frame and these parts fit (a client whose
// frame was discarded sees fewer parts present and sends them again). False
// when they cannot fit beside this request's own frames.
func (j *joiner) makeRoom(f *frame, parts []*Part, frames map[string]*frame) (int64, bool) {
	stored := map[int]bool{}
	if f.slot != 0 {
		meta, err := j.acct.PartsMeta(j.installID, f.slot)
		if err != nil {
			j.fail(err)
			return 0, false
		}
		for _, m := range meta {
			stored[m.Index] = true
		}
	}
	size := 0
	for _, p := range parts {
		if !stored[p.Index] {
			stored[p.Index] = true
			size += len(p.Data)
		}
	}
	except := map[string]bool{}
	for tx := range frames {
		except[tx] = true
	}
	for {
		open, bytes, err := j.acct.RecoveryFrameUsage(j.installID)
		if err != nil {
			j.fail(err)
			return 0, false
		}
		if f.slot == 0 {
			open++
		}
		if open <= MaxRecoveryFrames && bytes+int64(size) <= MaxRecoveryFrameBytes {
			break
		}
		old, err := j.acct.OldestRecoveryFrame(j.installID, except)
		if err != nil {
			j.fail(err)
			return 0, false
		}
		if old == "" {
			return 0, false
		}
		if err := j.acct.DropRecoveryFrame(j.installID, old); err != nil {
			j.fail(err)
			return 0, false
		}
	}
	slot, err := j.acct.UseRecoveryFrame(j.installID, f.tx, j.recoveryID, j.now)
	if err != nil {
		j.fail(err)
		return 0, false
	}
	f.slot = slot
	return slot, true
}

// dropEmpty discards a frame that holds no part (all its parts were
// refused).
func (j *joiner) dropEmpty(tx string, slot int64) error {
	meta, err := j.acct.PartsMeta(j.installID, slot)
	if err != nil || len(meta) > 0 {
		return err
	}
	return j.acct.DropRecoveryFrame(j.installID, tx)
}

// settleFrames discards the stored parts of every frame whose fact this
// request joined or refused; a fact waiting for a dependency keeps its frame
// (its parts are stored now, so a later request completes it).
func (j *joiner) settleFrames(in []RecoveryEntry, results []RecoveryResult, frames map[string]*frame) {
	for _, f := range frames {
		if f.done < 0 {
			continue
		}
		if results[f.done].Status != "dependency_missing" {
			if err := j.acct.DropRecoveryFrame(j.installID, f.tx); err != nil {
				j.fail(err)
			}
			continue
		}
		var parts []*Part
		for _, i := range f.entries {
			parts = append(parts, in[i].Part)
		}
		slot, ok := j.makeRoom(f, parts, frames)
		if j.err != nil || !ok {
			continue // no room: the client uploads the frame again with its dependency
		}
		p := &pusher{s: j.s, acct: j.acct, accountID: j.accountID, inst: &storage.Installation{InstallID: j.installID}}
		for _, part := range parts {
			var pr PushResult
			p.part(PushOp{InstallSeq: slot, Part: part}, &pr)
			if p.err != nil {
				j.fail(p.err)
				return
			}
		}
		if err := j.dropEmpty(f.tx, slot); err != nil {
			j.fail(err)
			return
		}
	}
}

// expireFrames discards the recovery frames of every account unused for
// RecoveryFrameLifetime (abandoned uploads). Recovery
// requests run it in their transactions; it reads only the few stored
// recovery parts.
func (s *Service) expireFrames(tx *storage.WriteTx) error {
	_, err := tx.ExpireRecoveryFrames(s.Now().Add(-RecoveryFrameLifetime).UnixMilli())
	return err
}

func orEmptyProblems(p []RecoveryProblem) []RecoveryProblem {
	if p == nil {
		return []RecoveryProblem{}
	}
	return p
}

// ---- snapshot, inventory and finish

// openRecovery opens or resumes a recovery (PROTOCOL §6.11; idempotent by
// recovery_id) and answers the prefix shortcut (PROTOCOL §6.11) when the device's
// cursor names a commit the restored log still has with the same digest:
// the cursor re-issued in the current epoch (nil otherwise: a full
// snapshot follows).
func (s *Service) openRecovery(ctx context.Context, req SnapshotRequest) (*SnapshotResponse, error) {
	if !contract.ValidUUID(req.RecoveryID) {
		return nil, protoErr(400, "invalid_request", "recovery_id must be a UUID.")
	}
	if err := s.jobPoint("open"); err != nil {
		return nil, err
	}
	var out *SnapshotResponse
	err := s.Store.Write(ctx, func(tx *storage.WriteTx) error {
		out = nil
		if err := authorized(tx, req.Authorize, req.InstallID); err != nil {
			return err
		}
		acct := tx.Account(req.AccountID)
		if rec, err := acct.Recovery(req.RecoveryID); err == nil && rec.InstallID != req.InstallID {
			return protoErr(403, "forbidden", "This recovery belongs to another installation.")
		} else if err != nil && !errors.Is(err, storage.ErrNotFound) {
			return err
		}
		if _, err := acct.OpenRecovery(req.RecoveryID, req.InstallID, s.Now().UnixMilli()); err != nil {
			return err
		}
		if req.Cursor == nil {
			return nil
		}
		head, err := acct.Head()
		if err != nil {
			return err
		}
		c := *req.Cursor
		if c.LogID != head.LogID {
			return nil
		}
		answer, fork, err := prefixOf(acct, head, c, req.Chain, req.Protocol)
		if err != nil || answer == "full" {
			return err
		}
		headCursor, err := contract.Cursor{LogID: head.LogID, Epoch: head.Epoch, Seq: head.Seq, Digest: head.Digest}.Encode()
		if err != nil {
			return err
		}
		watermark, err := acct.ConsumedSeq(req.InstallID)
		if err != nil {
			return err
		}
		out = &SnapshotResponse{Prefix: true, Head: headCursor, InstallWatermark: watermark}
		if answer == "fork" {
			out.Fork = map[string]any{"epoch": fork.Epoch, "seq": fork.Seq, "digest": hex.EncodeToString(fork.Digest)}
			return nil
		}
		out.Cursor, err = contract.Cursor{LogID: head.LogID, Epoch: head.Epoch, Seq: c.Seq, Digest: c.Digest}.Encode()
		return err
	})
	return out, err
}

// InventoryEntry is one entry of a recovery inventory (PROTOCOL §6.11).
type InventoryEntry struct {
	Kind        string // fact or decision
	ID          string
	ContentHash string   // a fact's
	Position    [3]int64 // a fact's receipt (epoch, seq, index)
	Rank        [2]int64 // a decision's (epoch, seq)
}

// InventoryResult is one inventory answer: have, need, conflict or
// (protocol 2) before_floor.
type InventoryResult struct {
	Kind   string `json:"kind"`
	ID     string `json:"id"`
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"` // before_floor: "floor" (PROTOCOL §17.13)
}

// RecoveryInventory compares a device's entries with the archive (PROTOCOL §6.11): have (held with
// this receipt, an earlier one, or as a known superseded receipt), need (absent, or held under a
// later provisional receipt) or conflict (same ID, different content; never uploaded). In protocol 2
// a needed entry the floor guard would refuse is before_floor (§17.14), whatever earlier batches were
// answered and whether or not the recovery is still open.
func (s *Service) RecoveryInventory(ctx context.Context, accountID, installID, recoveryID string, entries []InventoryEntry,
	authorize Authorize, version int) ([]InventoryResult, error) {
	if err := s.jobPoint("inventory"); err != nil {
		return nil, err
	}
	out := make([]InventoryResult, len(entries))
	err := s.Store.Write(ctx, func(tx *storage.WriteTx) error {
		if err := authorized(tx, authorize, installID); err != nil {
			return err
		}
		acct := tx.Account(accountID)
		rec, err := acct.Recovery(recoveryID)
		if errors.Is(err, storage.ErrNotFound) {
			return errRecoveryNotOpen
		} else if err != nil {
			return err
		}
		if rec.InstallID != installID {
			return protoErr(403, "forbidden", "This recovery belongs to another installation.")
		}
		j, err := s.guardJoiner(tx, accountID, installID)
		if err != nil {
			return err
		}
		var conflicts []RecoveryProblem
		for i, e := range entries {
			a, err := j.answerEntry(e, nil)
			if err != nil {
				return err
			}
			res := InventoryResult{Kind: e.Kind, ID: e.ID, Status: a.inventoryStatus(version)}
			if res.Status == "before_floor" {
				res.Reason = a.floor
			}
			if res.Status == "conflict" {
				conflicts = append(conflicts, RecoveryProblem{Kind: e.Kind, ID: e.ID, Status: "conflict"})
			}
			out[i] = res
		}
		// Conflicts are recorded, so finish and diagnostics show them.
		return recordProblems(acct, rec, conflicts, RecoveryCounts{Conflict: int64(len(conflicts))}, s.Now().UnixMilli(), false)
	})
	return out, err
}

// authorized runs a caller's transactional authorization (nil: none) and
// checks the installation.
func authorized(tx *storage.WriteTx, authorize Authorize, installID string) error {
	if authorize == nil {
		return nil
	}
	inst, err := authorize(tx)
	if err != nil {
		return err
	}
	if inst.InstallID != installID {
		return protoErr(403, "forbidden", "install_id is not this credential's installation.")
	}
	return nil
}

// recordProblems adds counts and problems to a recovery session. A recovery
// with recorded problems is never complete (PROTOCOL §6.11: the client keeps such
// entries and does not claim full recovery), whenever they are recorded.
func recordProblems(acct *storage.AccountTx, rec storage.Recovery, problems []RecoveryProblem, add RecoveryCounts, now int64,
	request bool) error {
	var counts RecoveryCounts
	_ = json.Unmarshal([]byte(rec.Counts), &counts)
	if request {
		counts.Requests++
	}
	counts.Joined += add.Joined
	counts.Known += add.Known
	counts.Replaced += add.Replaced
	counts.DependencyMissing += add.DependencyMissing
	counts.InvalidReceipt += add.InvalidReceipt
	counts.Invalid += add.Invalid
	counts.Conflict += add.Conflict
	counts.Mismatches += add.Mismatches
	var all []RecoveryProblem
	_ = json.Unmarshal([]byte(rec.Problems), &all)
	for _, p := range problems {
		if !slices.Contains(all, p) {
			all = append(all, p)
		}
	}
	sort.Slice(all, func(a, b int) bool {
		if all[a].ID != all[b].ID {
			return all[a].ID < all[b].ID
		}
		return all[a].Kind < all[b].Kind
	})
	c, err := canonicalString(counts)
	if err != nil {
		return err
	}
	pr, err := canonicalString(orEmptyProblems(all))
	if err != nil {
		return err
	}
	return acct.UpdateRecovery(rec.RecoveryID, c, pr, now, nil)
}

// RecoverySummary is a recovery session as diagnostics and finish show it.
type RecoverySummary struct {
	RecoveryID string            `json:"recovery_id"`
	InstallID  string            `json:"install_id"`
	StartedAt  int64             `json:"started_at"`
	LastSeenAt int64             `json:"last_seen_at"`
	FinishedAt *int64            `json:"finished_at"`
	Complete   *bool             `json:"complete"`
	Counts     RecoveryCounts    `json:"counts"`
	Problems   []RecoveryProblem `json:"problems"`
	// Report is a protocol-2 finish's report (PROTOCOL §17.14, "The
	// report"), absent for an account never restored.
	Report map[string]any `json:"report,omitempty"`
}

// Summary reads a stored recovery session.
func Summary(r storage.Recovery) RecoverySummary {
	out := RecoverySummary{RecoveryID: r.RecoveryID, InstallID: r.InstallID, StartedAt: r.StartedAt, LastSeenAt: r.LastSeenAt,
		FinishedAt: r.FinishedAt, Complete: r.Complete, Problems: []RecoveryProblem{}}
	_ = json.Unmarshal([]byte(r.Counts), &out.Counts)
	_ = json.Unmarshal([]byte(r.Problems), &out.Problems)
	if out.Problems == nil {
		out.Problems = []RecoveryProblem{}
	}
	return out
}

// RecoveryFinish records a recovery's outcome (PROTOCOL §6.11): whether the client
// believes it complete, with the counts and problems; the end-of-request
// steps run once more (a crash may have cut the last request's). Repeating
// it is harmless. In protocol 2 it answers with the seal checker's report
// and starts the account's pending derivation (§17.14).
func (s *Service) RecoveryFinish(ctx context.Context, accountID, installID, recoveryID string, complete bool,
	authorize Authorize, version int) (RecoverySummary, error) {
	if err := s.jobPoint("finish"); err != nil {
		return RecoverySummary{}, err
	}
	var out RecoverySummary
	err := s.Store.Write(ctx, func(tx *storage.WriteTx) error {
		if err := authorized(tx, authorize, installID); err != nil {
			return err
		}
		acct := tx.Account(accountID)
		rec, err := acct.Recovery(recoveryID)
		if errors.Is(err, storage.ErrNotFound) {
			return errRecoveryNotOpen
		} else if err != nil {
			return err
		}
		if rec.InstallID != installID {
			return protoErr(403, "forbidden", "This recovery belongs to another installation.")
		}
		now := s.Now().UnixMilli()
		if err := acct.UpdateRecovery(recoveryID, rec.Counts, rec.Problems, now, &complete); err != nil {
			return err
		}
		// Finishing leaves none of its frames behind.
		if err := acct.DropRecoveryFramesOf(recoveryID); err != nil {
			return err
		}
		if err := s.expireFrames(tx); err != nil {
			return err
		}
		if rec, err = acct.Recovery(recoveryID); err != nil {
			return err
		}
		out = Summary(rec)
		if version >= Version2 {
			out.Report, err = recoveryReport(tx, acct, accountID, now)
		}
		return err
	})
	if err != nil {
		return out, err
	}
	return out, s.recoveryEnd(ctx, accountID, RecoveryEndSteps{Resolutions: true, Unify: true}, version >= Version2)
}

// resolved reports whether decisions include a podcast.resolution.
func resolved(made []map[string]any) bool {
	for _, d := range made {
		if d["decision_type"] == "podcast.resolution" {
			return true
		}
	}
	return false
}

// settleRecords makes each record of a commit what is stored now (a
// recovery request publishes its rebuild's, its end steps' and a second
// rebuild's changes in one commit): its stored value and provenance, or a
// tombstone.
func settleRecords(acct *storage.AccountTx, b *commitBuilder) error {
	for k, r := range b.records {
		row, err := acct.Record(r.Entity, r.ID, r.FieldGroup)
		if errors.Is(err, storage.ErrNotFound) {
			b.records[k] = Record{Entity: r.Entity, ID: r.ID, FieldGroup: r.FieldGroup, Tombstone: true, Provenance: []string{}}
			continue
		} else if err != nil {
			return err
		}
		value, err := contract.DecodeJSON([]byte(row.Value))
		if err != nil {
			return err
		}
		b.records[k] = Record{Entity: r.Entity, ID: r.ID, FieldGroup: r.FieldGroup, Value: value, Provenance: provenanceList(row.Provenance)}
	}
	return nil
}
