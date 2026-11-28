package refresh

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/feed"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/ops"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// failure is a failed fetch or parse as refresh_status shows it: Android's
// download-error label, the HTTP status for http_status, a sanitized detail.
type failure struct {
	label      string
	code       int
	detail     string
	retryAfter time.Duration
}

func (f *failure) object() map[string]any {
	o := map[string]any{"label": f.label}
	if f.code != 0 {
		o["code"] = int64(f.code)
	}
	if f.detail != "" {
		o["detail"] = f.detail
	}
	return o
}

// statusKey is the outcome class and error a published status is compared by
// (PROTOCOL §9.4). The detail is left out: a retry failing the same way with
// another wording does not republish.
func statusKey(f *failure) string {
	if f == nil {
		return "ok"
	}
	return "error/" + f.label + "/" + strconv.Itoa(f.code)
}

// A failure's detail is stored and replicated (refresh_status), so it keeps
// no URL userinfo, by the feed fields' rule: a website's title can quote a
// URL with credentials.
func fetchFailure(err error) *failure {
	var fe *feed.FetchError
	if errors.As(err, &fe) {
		return &failure{label: fe.Label, code: fe.Code, detail: ops.StripUserinfo(fe.Detail), retryAfter: fe.RetryAfter}
	}
	return &failure{label: "io"}
}

func parseFailure(err error) *failure {
	var pe *feed.ParseError
	if errors.As(err, &pe) {
		return &failure{label: pe.Label, detail: ops.StripUserinfo(pe.Detail)}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &failure{label: "time_limit"} // the fetch's deadline passed while parsing
	}
	return &failure{label: "parser_exception"}
}

// captured is what a fetch reads before its network I/O.
type captured struct {
	rc        ops.RefreshContext
	populated bool               // the live generation's first population is done
	row       storage.RefreshRow // its request sequences as the attempt starts
	forced    bool               // fetched without validators for a request (PROTOCOL §9.6)
	rec       *attemptRecord     // the attempt this capture serves (nil: none to report to)
	stored    *feed.StoredResponse
	credURL   string // the user's URL when the secret was set (legacy credentials' origin)
}

var errGone = errors.New("refresh: the podcast no longer exists")

// capture reads the podcast's refresh context in a server commit that writes
// nothing.
func (r *Refresher) capture(ctx context.Context, k key) (captured, error) {
	var cp captured
	var sealedBytes []byte
	err := r.svc.ServerCommit(ctx, k.account, func(c *protocol.ApplyContext) error {
		if r.fault != nil {
			if err := r.fault("capture"); err != nil {
				return err
			}
		}
		if exists, err := c.Account.PodcastExists(k.podcast); err != nil || !exists {
			if err == nil {
				err = errGone
			}
			return err
		}
		var err error
		if cp.rc, err = ops.CaptureRefresh(c, k.podcast); err != nil {
			return err
		}
		if cp.credURL, err = ops.CredentialURL(c, k.podcast); err != nil {
			return err
		}
		if cp.rc.GenerationID != "" {
			node, err := c.Account.Population(cp.rc.GenerationID)
			if err != nil {
				return err
			}
			cp.populated = node != ""
		}
		if cp.row, _, err = c.Account.RefreshSchedule(k.podcast); err != nil {
			return err
		}
		cp.row.PodcastID = k.podcast
		cp.forced = cp.row.RequestForced()
		sealedBytes, err = c.Account.FeedResponse(k.podcast)
		if errors.Is(err, storage.ErrNotFound) {
			err = nil
		}
		return err
	})
	if err != nil {
		return cp, err
	}
	if sealedBytes != nil && r.svc.Box != nil {
		if s, err := feed.OpenStoredResponse(r.svc.Box, k.account, k.podcast, sealedBytes); err == nil {
			cp.stored = &s
		} else {
			r.log.Warn("refresh: a stored response does not open; fetching without validators", "account", k.account, "podcast", k.podcast)
		}
	}
	return cp, nil
}

// credentials builds the fetch's credentials from the generation's secret
// (feed.SecretCredentials), with credURL, the refresh URL the user had set
// when the secret was set, read with the fetch's context.
func (r *Refresher) credentials(ctx context.Context, account string, rc ops.RefreshContext, credURL string) *feed.Credentials {
	if rc.SecretID == "" || r.svc.Box == nil {
		return nil
	}
	v, err := r.svc.SecretValue(ctx, account, rc.SecretID)
	if err != nil {
		r.log.Warn("refresh: the feed credentials cannot be read; fetching without them", "account", account, "podcast", rc.PodcastID)
		return nil
	}
	c, _ := feed.SecretCredentials(rc.SecretID, v, func() (string, error) { return credURL, nil })
	return c
}

// credentialRevision is the credential part of a representation key.
func credentialRevision(representationKey string) string {
	i := strings.LastIndexByte(representationKey, 0)
	if i < 0 {
		return ""
	}
	return representationKey[i+1:]
}

// hopTargets are the targets of the trace's 301 and 308 hops (PROTOCOL §3.3 aliases).
func hopTargets(trace []feed.Hop) []string {
	var out []string
	for i, h := range trace {
		if (h.Status == 301 || h.Status == 308) && i+1 < len(trace) {
			out = append(out, trace[i+1].URL)
		}
	}
	return out
}

// newFeedURL is a parsed itunes:new-feed-url usable as a refresh URL: http(s),
// without userinfo or fragment.
func newFeedURL(f *feed.Feed) string {
	if f == nil || f.RedirectURL == nil {
		return ""
	}
	u, ok := feed.WireURL(*f.RedirectURL)
	if !ok {
		return ""
	}
	return u.String()
}

// verified fetches a new-feed-url: it counts once it answers a feed itself,
// without moving on permanently. The fetch and the parse share one deadline.
// A panic is no answer.
func (r *Refresher) verified(ctx context.Context, k key, target string, creds *feed.Credentials) bool {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.FetchLimit)
	defer cancel()
	ok := false
	err := safely(func() error {
		res, err := r.cfg.Fetcher.Fetch(ctx, feed.FetchRequest{URL: target, Credentials: creds, Force: true})
		if err != nil || res.NotModified || res.PermanentMove != "" {
			return nil
		}
		_, err = feed.Parse(ctx, res.Body, target, r.cfg.Clock.Now())
		ok = err == nil
		return nil
	})
	if p := (*panicked)(nil); errors.As(err, &p) {
		r.logPanic(k, p)
	}
	return ok
}

// attemptRecord is what the worker learns of an attempt: its context and
// schedule row once read (with the request sequence and force it started
// with), when its fetch started, and whether an outcome (or the failure in its
// place) committed, which answers the requests it covers and is the attempt's
// result, whatever happens after its commit. An attempt that wrote none is
// held and runs again (Refresher.held).
type attemptRecord struct {
	cp        *captured // nil until its context was read
	start     int64     // ms: when its fetch started (0: not yet)
	committed bool      // an outcome (or the failure in its place) committed
	succeeded bool      // that outcome was a success
	finished  bool      // its requests are answered (an outcome committed, or the podcast is gone)
}

// seq is the request sequence the attempt started with (0: none read).
func (rec *attemptRecord) seq() int64 {
	if rec.cp == nil {
		return 0
	}
	return rec.cp.row.RequestSeq
}

// refreshAttempt runs one fetch of a podcast: capture, fetch and parse outside any
// transaction, then one server commit with its catalog effects, the stored
// response, its schedule and, when due, its status. It reports how the fetch
// ended: a success, a failure (also when its outcome could not be written), or
// no attempt (its podcast gone, or a stop). It is forced (no validators) when
// force is set or a single-podcast request is pending as it starts; every
// outcome answers the requests it covers (FinishRefreshAttempt).
// A context that cannot be read answers nothing: its requests stay pending
// and the worker holds the podcast before it runs again.
func (r *Refresher) refreshAttempt(ctx context.Context, k key, force bool, rec *attemptRecord) (attempt, error) {
	cp, err := r.capture(ctx, k)
	if errors.Is(err, errGone) {
		return noAttempt, nil
	}
	if err != nil {
		return failedAttempt, err
	}
	cp.forced = cp.forced || force
	force = cp.forced
	cp.rec = rec
	rec.cp = &cp
	rc := cp.rc
	creds := r.credentials(ctx, k.account, rc, cp.credURL)
	credRev := ""
	if creds != nil {
		credRev = creds.Revision
	}
	req := feed.FetchRequest{URL: rc.RefreshURL, Credentials: creds, Force: true}
	start := r.nowMs()
	rec.start = start
	// Validators: not for a manual refresh, the first fetch after a failure, a
	// first population, or a changed URL or credentials (PROTOCOL §9.2, §9.4).
	if s := cp.stored; !force && cp.row.Failures == 0 && (rc.GenerationID == "" || cp.populated) && s != nil &&
		s.Source == rc.RefreshURL && credentialRevision(s.RepresentationKey) == credRev {
		req.Force = false
		req.Validators = &feed.Validators{Key: s.RepresentationKey, ETag: s.ETag, LastModified: s.LastModified}
		// A host whose ETag is unreliable gets If-Modified-Since alone, and
		// no validators at all once a day has passed since its last full
		// response, so a change its validators hide shows within a day
		// (PROTOCOL §9.3).
		if s.ETagUnreliable {
			req.Validators.ETag = ""
			if start-s.Now >= unreliableETagSafety.Milliseconds() || start < s.Now {
				req.Force, req.Validators = true, nil
			}
		}
	}
	var fail *failure
	var parsed *feed.Feed
	var res *feed.FetchResult
	// The fetch and the parse run under one deadline (PROTOCOL §9.2): a feed that
	// parses too slowly fails with time_limit.
	fetchCtx, cancelFetch := context.WithTimeout(ctx, r.cfg.FetchLimit)
	defer cancelFetch()
	// A panic in the fetch, as anywhere in the attempt, is the worker's
	// (recordFailure); feed.Parse turns its own into parser_exception.
	res, err = r.cfg.Fetcher.Fetch(fetchCtx, req)
	if ctx.Err() != nil {
		return noAttempt, ctx.Err()
	}
	switch {
	case err != nil:
		fail = fetchFailure(err)
	case !res.NotModified:
		parsed, err = feed.Parse(fetchCtx, res.Body, rc.RefreshURL, time.UnixMilli(start))
		if ctx.Err() != nil {
			return noAttempt, ctx.Err()
		}
		if err != nil {
			fail = parseFailure(err)
		}
	}
	unreliable := parsed != nil && unreliableETag(cp.stored, req, res, rc.RefreshURL)
	// An outcome that cannot be written (an error, or a panic in its
	// preparation or its commit, rolled back) is the worker's (recordFailure).
	if err := r.apply(ctx, k, cp, creds, start, res, parsed, fail, unreliable); err != nil {
		return failedAttempt, err
	}
	if fail != nil {
		return failedAttempt, nil
	}
	return succeededAttempt, nil
}

// unreliableETag reports whether a full response's host is known to send an
// ETag that does not match its unchanged body (PROTOCOL §9.3): the stored
// response says so for the same source and representation key, or this
// request sent If-None-Match and got the stored body again, with the same
// non-empty Last-Modified. A host whose Last-Modified changes is never
// flagged by it, and a change of source, representation or credentials
// forgets it.
func unreliableETag(stored *feed.StoredResponse, req feed.FetchRequest, res *feed.FetchResult, source string) bool {
	if stored == nil || res == nil || res.NotModified || stored.Source != source || stored.RepresentationKey != res.RepresentationKey {
		return false
	}
	if stored.ETagUnreliable {
		return true
	}
	sentETag := !req.Force && req.Validators != nil && req.Validators.ETag != "" && req.Validators.Key == res.RepresentationKey
	return sentETag && res.LastModified != "" && res.LastModified == stored.LastModified && bytes.Equal(res.Body, stored.Body)
}

// recordFailure is the one place an attempt that ended with an error or a
// panic is handled (PROTOCOL §9.6, §14); the worker calls it. An outcome that
// committed is the attempt's result: a panic after its commit is logged and
// nothing more is written. Otherwise a failure is written in place of the
// outcome, from the attempt's own context and schedule row, and answers the
// requests the attempt covers: parser_exception for a panic (logged with a
// fixed message and its stack, never its text), io for an outcome storage
// refused. A panic before the context was read records it from the context
// read now and answers every pending request; a context that could not be
// read, without a panic, records nothing. A parser_exception that cannot be
// written is recorded as an I/O failure instead, once. When no failure can be
// written, the podcast only backs off (backOff) and answers nothing: its
// requests stay pending and the worker holds it. A stop records nothing.
func (r *Refresher) recordFailure(ctx context.Context, k key, rec *attemptRecord, cause error) {
	var p *panicked
	if rec.committed {
		if errors.As(cause, &p) {
			r.log.Error("refresh: a panic after a refresh's outcome was written", "account", k.account, "podcast", k.podcast, "stack", p.stack)
		}
		return
	}
	label := "io"
	switch {
	case errors.As(cause, &p):
		r.logPanic(k, p)
		label = "parser_exception"
	case rec.cp == nil:
		r.log.Error("refresh: cannot read a refresh's context", "account", k.account, "podcast", k.podcast, "error", cause)
		return
	default:
		r.log.Error("refresh: cannot write a refresh's outcome", "account", k.account, "podcast", k.podcast, "error", cause)
	}
	for {
		err := safely(func() error { return r.writeFailure(ctx, k, rec, label) })
		if err == nil || ctx.Err() != nil {
			return
		}
		if errors.As(err, &p) {
			if rec.committed {
				r.log.Error("refresh: a panic after a refresh's outcome was written", "account", k.account, "podcast", k.podcast, "stack", p.stack)
				return
			}
			r.log.Error("refresh: a panic stopped recording a failed refresh", "account", k.account, "podcast", k.podcast, "stack", p.stack)
		} else {
			r.log.Error("refresh: cannot record a failed refresh", "account", k.account, "podcast", k.podcast, "label", label, "error", err)
		}
		if label == "io" {
			break
		}
		label = "io"
	}
	if err := safely(func() error { return r.backOff(ctx, k) }); err != nil && ctx.Err() == nil {
		if errors.As(err, &p) {
			r.log.Error("refresh: a panic stopped backing a podcast off", "account", k.account, "podcast", k.podcast, "stack", p.stack)
		} else {
			r.log.Error("refresh: cannot back a podcast off", "account", k.account, "podcast", k.podcast, "error", err)
		}
	}
}

// writeFailure writes a failure in place of the attempt's outcome, from its
// captured context and row (from those read now when it read none: then it
// answers every pending request), with its fetch's start time.
func (r *Refresher) writeFailure(ctx context.Context, k key, rec *attemptRecord, label string) error {
	cp, start := rec.cp, rec.start
	if cp == nil {
		now, err := r.capture(ctx, k)
		if errors.Is(err, errGone) {
			rec.finished = true
			return nil
		}
		if err != nil {
			return err
		}
		now.forced = true
		cp = &now
	}
	if start == 0 {
		start = r.nowMs()
	}
	failed := *cp
	failed.rec = rec
	return r.apply(ctx, k, failed, nil, start, nil, nil, &failure{label: label}, false)
}

// logPanic logs a panic a refresh turned into a failure: a fixed message and
// the stack, never the panic's text.
func (r *Refresher) logPanic(k key, p *panicked) {
	r.log.Error("refresh: a panic failed the refresh", "account", k.account, "podcast", k.podcast, "stack", p.stack)
}

// apply writes a fetch's outcome in one server commit: its catalog effects,
// the stored response, its schedule and, when due, its status. A panic in
// the commit rolls it back; once it has committed, the attempt's record says
// so, whatever its after-commit work does. unreliable: the response's host
// sends an unreliable ETag (unreliableETag).
func (r *Refresher) apply(ctx context.Context, k key, cp captured, creds *feed.Credentials, start int64, res *feed.FetchResult,
	parsed *feed.Feed, fail *failure, unreliable bool) error {
	rc := cp.rc
	scheduled := rc.State == "subscribed" && rc.KeepUpdated
	retries := rc.GenerationID != "" && !cp.populated && fail != nil // the first population is retried
	newKey := statusKey(fail)
	done := r.nowMs()
	notModified := res != nil && res.NotModified && fail == nil
	// Moves: a fetched new-feed-url wins over a permanent redirect (A redirects
	// to B, whose feed names C: the URL becomes C, and B and C are both
	// aliases). A 304 can still carry a permanent move.
	var move, newFeed string
	var aliases []string
	if parsed != nil || notModified {
		move, aliases = res.PermanentMove, hopTargets(res.Trace)
	}
	if parsed != nil {
		if nf := newFeedURL(parsed); nf != "" && nf != rc.RefreshURL {
			if nf == res.FinalURL || r.verified(ctx, k, nf, creds) {
				move, newFeed, aliases = nf, nf, append(aliases, nf)
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			done = r.nowMs()
		}
	}
	// The response is sealed inside the commit, with the revisions its fetch
	// stands for (a re-parse's bases).
	var stored *feed.StoredResponse
	if parsed != nil && r.svc.Box != nil {
		stored = &feed.StoredResponse{RepresentationKey: res.RepresentationKey, ETag: res.ETag, LastModified: res.LastModified,
			Source: rc.RefreshURL, Now: start, ParserVersion: feed.ParserVersion, Body: res.Body, ETagUnreliable: unreliable}
	}
	// The schedule after this attempt.
	next := storage.RefreshRow{PodcastID: k.podcast, LastAttempt: start, LastSuccess: cp.row.LastSuccess,
		StatusPublishedAt: cp.row.StatusPublishedAt, StatusKey: cp.row.StatusKey, Context: cp.row.Context, QuietSince: cp.row.QuietSince}
	if rc.GenerationID != "" && rc.State != "removed" {
		next.Context = rc.GenerationID + "\x00" + rc.RefreshURL + "\x00" + rc.SecretID
		// The quiet time belongs to the context the row was written for. A
		// fetch whose context the scheduler had not seen (an edit between
		// its dispatch and its capture) starts the new context's observation,
		// as the scheduler would have: from its first success, so a failure
		// keeps the reset pending. An edit after the capture still differs
		// from the context written here, and the next pass resets it.
		if cp.row.Context != next.Context {
			next.QuietSince = 0
		}
	}
	// A success's next attempt is one interval away (PROTOCOL §9.6), longer
	// for a podcast whose catalog the server's fetches have found unchanged
	// for 30 days or more. Its quiet time starts at its first success, and
	// again at each fetch that finds something new or changed: that is known
	// only in the commit, after the status is decided, so the status plans
	// the quiet attempt and the activity brings the real one forward. A clock
	// that went back counts as activity.
	jitter := 1.0
	quiet := next.QuietSince
	if quiet == 0 || start < quiet {
		quiet = start
	}
	if fail == nil {
		jitter = r.jitterFactor()
		next.LastSuccess, next.QuietSince = start, quiet
		next.NextAt = done + jittered(r.interval(quiet, done), jitter).Milliseconds()
	} else {
		next.Failures = cp.row.Failures + 1
		next.NextAt = done + r.backoff(next.Failures).Milliseconds()
		if fail.retryAfter > 0 {
			// A lower bound that jitter never brings forward.
			next.NotBefore = done + min(fail.retryAfter, retryAfterMax).Milliseconds()
			next.NextAt = max(next.NextAt, next.NotBefore)
		}
		b, err := contract.Canonical(fail.object())
		if err != nil {
			return err
		}
		next.LastError = string(b)
	}
	// The status (ops.RefreshStatus): published when due, otherwise carried
	// by a part 0 written for another reason (PROTOCOL §9.4).
	outcome := ops.FetchOutcome{FetchTime: start}
	if fail != nil {
		outcome.Error = fail.object()
		if cp.row.LastSuccess != 0 {
			last := cp.row.LastSuccess
			outcome.LastSuccess = &last
		}
	}
	if scheduled || retries {
		nextAt := next.NextAt
		outcome.NextAttempt = &nextAt
	}
	x := ops.ServerFetch{PodcastID: k.podcast, GenerationID: rc.GenerationID, RefreshBy: rc.RefreshBy, RefreshID: contract.NewUUID(),
		FetchTime: start, Feed: parsed, NotModified: notModified, Bases: rc.Bases, Move: move, Aliases: aliases, NewFeedURL: newFeed}
	if parsed != nil || notModified {
		x.MovedTo = res.PermanentMove
	}
	if stored != nil {
		x.Revisions = func(revs map[string]string) { stored.Revisions = revs }
	}
	var activity ops.FetchActivity
	x.Activity = func(a ops.FetchActivity) { activity = a }
	moved := false
	err := r.svc.ServerCommit(ctx, k.account, func(c *protocol.ApplyContext) error {
		activity = ops.FetchActivity{}
		// The outcome is the attempt's result once its transaction commits:
		// first among the commit's after-commit work, so a panic in the rest
		// (the queue publisher's) cannot undo it (recordFailure).
		if rec := cp.rec; rec != nil {
			c.AfterCommit(func(storage.Head) { rec.committed, rec.succeeded, rec.finished = true, fail == nil, true })
		}
		if r.fault != nil {
			if err := r.fault("outcome"); err != nil {
				return err
			}
		}
		if exists, err := c.Account.PodcastExists(k.podcast); err != nil || !exists {
			return err
		}
		x.Namespace = c.Namespace
		current, err := ops.RefreshStatusRecord(c.Account, k.podcast)
		if err != nil {
			return err
		}
		status, due := ops.RefreshStatus(current, outcome)
		x.Status, x.CurrentStatus = nil, nil
		if due {
			x.Status = status
			next.StatusKey, next.StatusPublishedAt = newKey, done
		} else {
			x.CurrentStatus = status
		}
		if err := ops.ApplyServerFetch(c, x); err != nil {
			return err
		}
		if move != "" {
			after, err := ops.CaptureRefresh(c, k.podcast)
			if err != nil {
				return err
			}
			moved = after.RefreshURL == move && after.GenerationID == rc.GenerationID
			// The schedule belongs to the context after this fetch's own move,
			// so the scheduler does not take the move for a user's change; a
			// move left out (the user changed the URL meanwhile) keeps the
			// context the fetch started from.
			if moved && after.GenerationID != "" && after.State != "removed" {
				next.Context = after.GenerationID + "\x00" + after.RefreshURL + "\x00" + after.SecretID
			}
		}
		if stored != nil {
			sealedResp, err := stored.Seal(r.svc.Box, k.account, k.podcast)
			if err != nil {
				return err
			}
			if err := c.Account.PutFeedResponse(k.podcast, sealedResp); err != nil {
				return err
			}
		}
		row := next
		if fail == nil && activity.Active() {
			row.QuietSince = start
			row.NextAt = done + jittered(r.interval(start, done), jitter).Milliseconds()
		}
		// A request's next_at = now written during the fetch was joined by it.
		if err := c.Account.PutRefreshSchedule(row); err != nil {
			return err
		}
		return c.Account.FinishRefreshAttempt(k.podcast, cp.row.RequestSeq, cp.forced)
	})
	if err != nil {
		return err
	}
	if moved {
		// The fetch's own move is not a change of context: the next scheduled
		// fetch uses the new URL (without validators, as its source differs).
		before := fetchContext(storage.RefreshCandidate{GenerationID: rc.GenerationID, RefreshURL: rc.RefreshURL, SecretID: rc.SecretID})
		r.mu.Lock()
		if cur, seen := r.contexts[k]; !seen || cur == before {
			r.contexts[k] = fetchContext(storage.RefreshCandidate{GenerationID: rc.GenerationID, RefreshURL: move, SecretID: rc.SecretID})
		}
		r.mu.Unlock()
	}
	return nil
}

// backOff backs a podcast off when no failed refresh could be recorded in
// place of its outcome (recordFailure): one more failure and its backoff, on
// its schedule row as it is now, nothing else written, so a request or an edit
// written meanwhile stays. It answers no request: nothing a person can see
// changed, so they stay pending and the worker holds the podcast.
func (r *Refresher) backOff(ctx context.Context, k key) error {
	return r.svc.Store.Write(ctx, func(tx *storage.WriteTx) error {
		acct := tx.Account(k.account)
		if exists, err := acct.PodcastExists(k.podcast); err != nil || !exists {
			return err
		}
		row, _, err := acct.RefreshSchedule(k.podcast)
		if err != nil {
			return err
		}
		row.PodcastID = k.podcast
		row.Failures++
		row.NextAt = r.nowMs() + r.backoff(row.Failures).Milliseconds()
		return acct.PutRefreshSchedule(row)
	})
}
