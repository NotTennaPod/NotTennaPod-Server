package refresh

// An attempt that ends without the outcome it set out to write (PROTOCOL
// §9.6): every source of such an end, the requests and edits written while
// it runs, a panic after its outcome committed, and storage that refuses the
// failure recorded in its place once.

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/feed"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// hookFetcher runs first (once) at the start of the first fetch, then panics
// if panicFirst is set; it answers body when set, else fetches with inner.
type hookFetcher struct {
	inner      Fetcher
	mu         sync.Mutex
	first      func()
	panicFirst bool
	body       []byte
}

func (f *hookFetcher) Fetch(ctx context.Context, req feed.FetchRequest) (*feed.FetchResult, error) {
	f.mu.Lock()
	hook, p, body := f.first, f.panicFirst, f.body
	f.first, f.panicFirst = nil, false
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	if p {
		panic("bad https://alice:secret_pw@example.org/feed")
	}
	if body != nil {
		return &feed.FetchResult{Body: body, FinalURL: req.URL}, nil
	}
	return f.inner.Fetch(ctx, req)
}

func (f *hookFetcher) answer(body []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.body = body
}

// pushFrom is env.push for another goroutine (a fetch in progress): it
// returns its error.
func (e *env) pushFrom(f map[string]any) error {
	a, err := protocol.ParseFact(f)
	if err != nil {
		return err
	}
	var h contract.Cursor
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		hd, err := r.Account(e.account).Head()
		h = contract.Cursor{LogID: hd.LogID, Epoch: hd.Epoch, Seq: hd.Seq, Digest: hd.Digest}
		return err
	}); err != nil {
		return err
	}
	acked := e.seq
	e.seq++
	inst := e.inst
	resp, err := e.svc.Push(context.Background(), protocol.PushRequest{AccountID: e.account, Cursor: h, InstallID: inst.InstallID,
		AckedInstallSeq: acked, Operations: []protocol.PushOp{{InstallSeq: e.seq, Fact: a}}},
		func(tx *storage.WriteTx) (*storage.Installation, error) {
			i, err := tx.Account(e.account).Installation(inst.InstallID)
			return &i, err
		})
	if err != nil {
		return err
	}
	if o, _ := resp.Results[0].Receipt["outcome"].(string); o != "applied" {
		return errors.New(f["type"].(string) + " not applied")
	}
	return nil
}

// requested lists the feed requests: each path, and whether it sent
// validators.
func requested(rs []request) string {
	if len(rs) == 0 {
		return "-"
	}
	var out []string
	for _, r := range rs {
		v := "noval"
		if r.ifNoneMatch != "" || r.ifModifiedSince != "" {
			v = "val"
		}
		out = append(out, r.path+"("+v+")")
	}
	return strings.Join(out, ",")
}

// afterCommitPanic replaces the queue publisher with one that, once armed,
// registers an after-commit callback that panics (the queue publisher's own
// callbacks run there). The test's later commits publish no queue, which
// none of its podcasts has.
func afterCommitPanic(e *env) (arm func()) {
	var mu sync.Mutex
	armed := false
	e.svc.Registry.RegisterQueuePublisher(func(c *protocol.ApplyContext, full, layout bool) error {
		mu.Lock()
		a := armed
		armed = false
		mu.Unlock()
		if a {
			c.AfterCommit(func(storage.Head) { panic("bad https://alice:secret_pw@example.org/feed") })
		}
		return nil
	})
	return func() {
		mu.Lock()
		armed = true
		mu.Unlock()
	}
}

// crashingFeed is a 124-byte feed of nested prefixed Atom elements, which must never crash the parser.
const crashingFeed = `<feed><x:outer xmlns:x="http://www.w3.org/2005/Atom"><atom:inner xmlns:atom="http://www.w3.org/2005/Atom"/></x:outer></feed>`

// An attempt that fails at any stage, for any reason, is recorded by one
// rule: a failure it can write is the podcast's status and live error (its
// label), one more failure and the backoff, and answers the request it
// started with; a panic's failure that cannot be written is recorded as an
// I/O failure instead. One it cannot write at all answers nothing (the status
// read says in progress and the visible status is unchanged), holds the
// podcast (its request runs after the hold, answered by a real outcome) and
// backs it off if that can be written. An outcome that committed is the
// attempt's result, whatever follows its commit. AfterAttempt hears of it
// once, the worker ends, the log never has a panic's text, and each panic
// leaves its fixed line.
// Three lifecycles: a first population, a populated podcast kept updated,
// and one with Keep updated off.
func TestAFailedAttemptAtAnyStage(t *testing.T) {
	type want struct {
		label        string // the status's error label, "ok", or "" for the status unchanged
		failures     int64
		backoff      bool // next attempt after the first backoff (else as before)
		answered     bool
		panicLine    bool // "a panic failed the refresh"
		recordPanics bool // "a panic stopped recording a failed refresh"
		afterLine    bool // "a panic after a refresh's outcome was written"
	}
	unchanged := func(failures int64, panicLine, recordPanics bool) want {
		return want{"", failures, failures > 0, false, panicLine, recordPanics, false}
	}
	recorded := func(label string, panicLine bool) want { return want{label, 1, true, true, panicLine, false, false} }
	for _, c := range []struct {
		src  string
		want want
	}{
		{"success", want{"ok", 0, false, true, false, false, false}},
		{"fetch error (500)", recorded("http_status", false)},
		{"parse error (no title)", recorded("parser_exception", false)},
		{"parse panic (the parser's own)", recorded("parser_exception", false)},
		{"fetch panic", recorded("parser_exception", true)},
		{"capture error", unchanged(0, false, false)},
		{"capture panic", recorded("parser_exception", true)},
		{"capture panic, again whenever recorded", unchanged(1, true, true)},
		{"capture panic, again once when recorded", want{"io", 1, true, true, true, true, false}},
		{"apply preparation panic", recorded("parser_exception", true)},
		{"apply commit (the service clock panics)", recorded("parser_exception", true)},
		{"inside the commit (a decision panics)", recorded("parser_exception", true)},
		{"outcome commit panic", recorded("parser_exception", true)},
		{"outcome commit error", recorded("io", false)},
		{"outcome commit error, again whenever recorded", unchanged(1, false, false)},
		{"outcome commit panic, again whenever recorded", unchanged(1, true, true)},
		{"fetch panic, its failure refused once", recorded("io", true)},
		{"outcome commit panic, its failure refused once", recorded("io", true)},
		{"a panic after the outcome committed", want{"ok", 0, false, true, false, false, true}},
		{"nothing writable", unchanged(0, false, false)},
	} {
		for _, setup := range []string{"first population", "populated", "kept updated off"} {
			if setup != "first population" && c.src == "inside the commit (a decision panics)" {
				continue // an unchanged feed's commit makes no decision
			}
			if setup == "first population" && c.src == "a panic after the outcome committed" {
				continue // it replaces the queue publisher, which a first population uses
			}
			t.Run(setup+"/"+c.src, func(t *testing.T) {
				w := c.want
				e := newEnv(t)
				fs := newFeedServer(t)
				var p string
				switch setup {
				case "populated":
					p = populated(t, e, fs, "/feed")
					e.clock.Advance(10 * time.Minute)
				case "kept updated off":
					p = keptUpdatedOff(t, e, fs)
					e.clock.Advance(10 * time.Minute)
				default:
					fs.set(item{"One", e.clock.ms() - day, true})
					p, _ = e.subscribe(fs.url("/feed"), nil)
				}
				hf := &hookFetcher{inner: testFetcher()}
				r := e.refresher(hf, Config{})
				var log bytes.Buffer
				r.log = slog.New(slog.NewTextHandler(&log, nil))
				var a attempts
				r.cfg.AfterAttempt = a.hook
				seq := ask(t, r, e.account, p, p)
				before, status := e.row(p), e.podcastRecord(p, "refresh_status")
				var mu sync.Mutex
				faulting, outcomes, clockCalls := true, 0, 0
				var arm func()
				if c.src == "a panic after the outcome committed" {
					arm = afterCommitPanic(e)
				}
				r.fault = func(stage string) error {
					mu.Lock()
					defer mu.Unlock()
					if !faulting {
						return nil
					}
					if stage == "outcome" {
						outcomes++
					}
					switch {
					case c.src == "capture error" && stage == "capture":
						faulting = false
						return errors.New("storage failed")
					case c.src == "outcome commit error" && stage == "outcome" && outcomes == 1,
						c.src == "outcome commit error, again whenever recorded" && stage == "outcome",
						c.src == "fetch panic, its failure refused once" && stage == "outcome" && outcomes == 1,
						c.src == "outcome commit panic, its failure refused once" && stage == "outcome" && outcomes == 2:
						return errors.New("storage failed")
					case c.src == "outcome commit panic" && stage == "outcome" && outcomes == 1,
						c.src == "outcome commit panic, again whenever recorded" && stage == "outcome",
						c.src == "outcome commit panic, its failure refused once" && stage == "outcome" && outcomes == 1:
						panic("bad https://alice:secret_pw@example.org/feed")
					case c.src == "a panic after the outcome committed" && stage == "outcome" && outcomes == 1:
						arm()
					}
					return nil
				}
				var undo func()
				switch c.src {
				case "fetch error (500)":
					fs.with(func(fs *feedServer) { fs.status = 500 })
					undo = func() { fs.with(func(fs *feedServer) { fs.status = 0 }) }
				case "parse error (no title)":
					hf.answer([]byte(`<rss version="2.0"><channel></channel></rss>`))
					undo = func() { hf.answer(nil) }
				case "parse panic (the parser's own)":
					hf.answer([]byte(crashingFeed))
					undo = func() { hf.answer(nil) }
				case "fetch panic", "fetch panic, its failure refused once":
					hf.panicFirst = true
				case "capture panic", "capture panic, again whenever recorded", "capture panic, again once when recorded":
					e.svc.Now = func() time.Time {
						mu.Lock()
						clockCalls++
						n, f := clockCalls, faulting
						mu.Unlock()
						if f && (n == 1 || (c.src == "capture panic, again once when recorded" && n == 2) ||
							c.src == "capture panic, again whenever recorded") {
							panic("bad https://alice:secret_pw@example.org/feed")
						}
						return e.clock.Now()
					}
				case "apply commit (the service clock panics)":
					e.svc.Now = func() time.Time {
						mu.Lock()
						clockCalls++
						n, f := clockCalls, faulting
						mu.Unlock()
						if f && n == 2 {
							panic("bad https://alice:secret_pw@example.org/feed")
						}
						return e.clock.Now()
					}
				case "inside the commit (a decision panics)":
					e.svc.Random = &panicOnFirstDecision{}
				case "apply preparation panic":
					r.cfg.Random = func() float64 {
						mu.Lock()
						clockCalls++
						n := clockCalls
						mu.Unlock()
						if n == 1 {
							panic("bad https://alice:secret_pw@example.org/feed")
						}
						return .5
					}
				case "nothing writable":
					// Storage refuses every write to the schedule once the
					// attempt has read its context (the pass's own write before
					// it would fail first).
					db := openRaw(t, e)
					hf.first = func() {
						db.Exec(`CREATE TRIGGER failed_attempt_fails BEFORE UPDATE ON refresh_schedule BEGIN SELECT RAISE(ABORT, 'storage failing'); END`)
					}
					undo = func() { exec(t, db, `DROP TRIGGER failed_attempt_fails`) }
				}
				if res, err := r.pass(context.Background(), false, false); err != nil || res.started != 1 {
					t.Fatalf("dispatch: %+v %v", res, err)
				}
				r.jobs.Wait()
				mu.Lock()
				faulting = false
				mu.Unlock()
				if undo != nil {
					undo()
				}
				fs.seen()
				// The worker ended: no fetch left running, its end recorded.
				r.mu.Lock()
				running, finished := len(r.running), r.finished[key{e.account, p}]
				r.mu.Unlock()
				if running != 0 || finished == 0 {
					t.Errorf("the attempt did not finish: %d running, finished at %d", running, finished)
				}
				now := e.clock.ms()
				row := e.row(p)
				got := e.podcastRecord(p, "refresh_status")
				switch {
				case w.label == "" && got != status:
					t.Errorf("the visible status changed: %s → %s", status, got)
				case w.label == "ok" && strings.Contains(got, `"label"`):
					t.Errorf("status %s", got)
				case w.label != "" && w.label != "ok" && !strings.Contains(got, `"label":"`+w.label+`"`):
					t.Errorf("status %s, want %s", got, w.label)
				}
				// The live status's error is the row's (statuses, request.go).
				switch {
				case w.label == "" && row.LastError != before.LastError:
					t.Errorf("live error changed: %q → %q", before.LastError, row.LastError)
				case w.label == "ok" && (row.LastError != "" || row.LastSuccess != now):
					t.Errorf("a success with live error %q, last success %d (now %d)", row.LastError, row.LastSuccess, now)
				case w.label != "" && w.label != "ok" && !strings.Contains(row.LastError, `"label":"`+w.label+`"`):
					t.Errorf("live error %q, want %s", row.LastError, w.label)
				}
				if row.Failures != w.failures {
					t.Errorf("failures %d, want %d", row.Failures, w.failures)
				}
				switch {
				case w.backoff && row.NextAt != now+backoffBase.Milliseconds():
					t.Errorf("next attempt in %d ms, want the first backoff", row.NextAt-now)
				case !w.backoff && w.label == "" && row.NextAt != before.NextAt:
					t.Errorf("next attempt moved: %d → %d", before.NextAt, row.NextAt)
				}
				if recorded := w.label != ""; recorded != (row.LastAttempt == now) || (!recorded && row.LastAttempt != before.LastAttempt) {
					t.Errorf("last attempt %d (before %d, now %d)", row.LastAttempt, before.LastAttempt, now)
				}
				if done := row.DoneSeq >= seq; done != w.answered {
					t.Errorf("request answered %v, want %v: %+v", done, w.answered, row)
				}
				if !w.answered {
					// Nothing a person can see changed: the status read says in progress.
					sts, err := r.Status(context.Background(), e.account, []string{p}, nil)
					if err != nil || len(sts) != 1 || !sts[0].InProgress || sts[0].DoneSeq >= seq {
						t.Errorf("status read of a pending request: %+v %v", sts, err)
					}
				}
				r.mu.Lock()
				_, held := r.held[key{e.account, p}]
				r.mu.Unlock()
				if held == w.answered {
					t.Errorf("held %v with the request answered %v", held, w.answered)
				}
				outcome := "failed"
				if w.label == "ok" {
					outcome = "succeeded"
				}
				if calls := a.got(); !slices.Equal(calls, []string{p + " " + outcome}) {
					t.Errorf("AfterAttempt %v", calls)
				}
				l := log.String()
				if strings.Contains(l, "secret_pw") || strings.Contains(l, "a panic failed the refresh") != w.panicLine ||
					strings.Contains(l, "a panic stopped recording a failed refresh") != w.recordPanics ||
					strings.Contains(l, "a panic after a refresh's outcome was written") != w.afterLine {
					t.Errorf("log: %s", l)
				}
				// Nothing runs again at once; a request left pending runs after the
				// hold and is answered by a real outcome; an answered one does not run.
				if res, err := r.pass(context.Background(), false, false); err != nil || res.started != 0 {
					t.Errorf("the next pass: %+v %v", res, err)
				}
				r.jobs.Wait()
				e.clock.Advance(holdAfter(1))
				runDue(t, r)
				rs := fs.seen()
				if w.answered {
					if len(rs) != 0 {
						t.Errorf("an answered attempt ran again: %+v", rs)
					}
					return
				}
				if len(rs) != 1 || rs[0].ifNoneMatch != "" {
					t.Errorf("after the hold: %+v", rs)
				}
				if row := e.row(p); row.DoneSeq < seq || row.LastSuccess != e.clock.ms() {
					t.Errorf("not answered by a success after the hold: %+v", row)
				}
			})
		}
	}
}

// A request or an edit written while an attempt runs (after its context was
// read) is not lost or delayed by that attempt's failure, whichever way the
// failure is recorded: a single podcast's request runs at once, a new URL or
// a new subscription is fetched at once (after the hold when nothing could be
// recorded), and an unsubscribed or no-longer-updated podcast is not fetched.
func TestAWriteDuringAFailedAttempt(t *testing.T) {
	type ladder struct {
		name       string
		fetchPanic bool
		outcome    string
	}
	ladders := []ladder{
		{"fetch panic", true, ""},
		{"outcome error, io recorded", false, "error-once"},
		{"outcome error, nothing recorded", false, "error-always"},
		{"outcome panic, failure recorded", false, "panic-once"},
		{"outcome panic, nothing recorded", false, "panic-always"},
		{"outcome committed, then a panic after it", false, "after-commit"},
	}
	recorded := func(l ladder) bool { return l.outcome != "error-always" && l.outcome != "panic-always" }
	for _, l := range ladders {
		for _, w := range []string{"none", "forced request", "forced request in the race window", "url change", "resubscribe", "unsubscribe", "keep updated off"} {
			t.Run(l.name+"/"+w, func(t *testing.T) {
				ctx := context.Background()
				e := newEnv(t)
				fs := newFeedServer(t)
				p := populated(t, e, fs, "/feed")
				g := decode(t, e.podcastRecord(p, "subscription"))["generation_id"].(string)
				e.clock.Advance(2 * time.Hour)
				var facts []map[string]any
				switch w {
				case "url change":
					facts = append(facts, e.fact("podcast.change_url", podTarget(p, g), map[string]any{"url": fs.url("/moved")}))
				case "unsubscribe":
					facts = append(facts, e.fact("podcast.unsubscribe", podTarget(p, g), map[string]any{}))
				case "keep updated off":
					facts = append(facts, e.fact("podcast.set_policy", podTarget(p, g), map[string]any{"keep_updated": false}))
				case "resubscribe":
					facts = append(facts, e.fact("podcast.unsubscribe", podTarget(p, g), map[string]any{}),
						e.fact("podcast.subscribe", []any{}, map[string]any{"feed_url": fs.url("/feed"),
							"observed": map[string]any{"podcast_id": p, "generation_id": g, "state": "removed"}}))
				}
				hf := &hookFetcher{inner: testFetcher(), panicFirst: l.fetchPanic}
				r := e.refresher(hf, Config{})
				var arm func()
				if l.outcome == "after-commit" {
					arm = afterCommitPanic(e)
				}
				var hookErr error
				hf.first = func() {
					switch w {
					case "forced request":
						_, hookErr = r.Request(ctx, e.account, p)
					case "forced request in the race window":
						// What a request writes when its check of the running
						// fetches missed this one: next_at = now and the request.
						hookErr = e.svc.Store.Write(ctx, func(tx *storage.WriteTx) error {
							acct := tx.Account(e.account)
							row, _, err := acct.RefreshSchedule(p)
							if err != nil {
								return err
							}
							row.NextAt = e.clock.ms()
							if err := acct.PutRefreshSchedule(row); err != nil {
								return err
							}
							_, err = acct.RecordRefreshRequest(p, true)
							return err
						})
					default:
						for _, f := range facts {
							if hookErr = e.pushFrom(f); hookErr != nil {
								return
							}
						}
					}
				}
				var mu sync.Mutex
				faulting, outcomes := true, 0
				r.fault = func(stage string) error {
					mu.Lock()
					defer mu.Unlock()
					if stage != "outcome" || !faulting {
						return nil
					}
					outcomes++
					switch {
					case l.outcome == "error-once" && outcomes == 1, l.outcome == "error-always":
						return errors.New("storage failed")
					case l.outcome == "panic-once" && outcomes == 1, l.outcome == "panic-always":
						panic("bad https://alice:secret_pw@example.org/feed")
					case l.outcome == "after-commit" && outcomes == 1:
						arm()
					}
					return nil
				}
				if res, err := r.pass(ctx, false, false); err != nil || res.started != 1 {
					t.Fatalf("dispatch: %+v %v", res, err)
				}
				r.jobs.Wait()
				mu.Lock()
				faulting = false
				mu.Unlock()
				if hookErr != nil {
					t.Fatal(hookErr)
				}
				fs.seen()
				if _, err := r.pass(ctx, false, false); err != nil {
					t.Fatal(err)
				}
				r.jobs.Wait()
				at0 := requested(fs.seen())
				e.clock.Advance(holdAfter(1))
				runDue(t, r)
				at1 := requested(fs.seen())
				e.clock.Advance(20 * time.Minute)
				runDue(t, r)
				at21 := requested(fs.seen())
				got := "now=" + at0 + " +1m=" + at1 + " +21m=" + at21
				// The failed podcast backs off (fetched at +21m), a success waits
				// for its interval; a request or a context change runs at once,
				// or after the hold when nothing could be recorded.
				var want string
				soon := "now=/feed(noval) +1m=- +21m=-"
				if !recorded(l) {
					soon = "now=- +1m=/feed(noval) +21m=-"
				}
				backedOff := "now=- +1m=- +21m=/feed(noval)"
				switch w {
				case "none":
					want = backedOff
					if l.outcome == "after-commit" {
						want = "now=- +1m=- +21m=-"
					}
				case "forced request", "forced request in the race window":
					want = "now=/feed(noval) +1m=- +21m=-"
				case "url change":
					want = strings.ReplaceAll(soon, "/feed", "/moved")
				case "resubscribe":
					want = soon
				case "unsubscribe", "keep updated off":
					want = "now=- +1m=- +21m=-"
				}
				if got != want {
					t.Errorf("fetches %s, want %s", got, want)
				}
				end := e.row(p)
				if end.RequestPending() {
					t.Errorf("a request is still pending: %+v", end)
				}
				state := decode(t, e.podcastRecord(p, "subscription"))["state"]
				if wantState := map[bool]string{true: "removed", false: "subscribed"}[w == "unsubscribe"]; state != wantState {
					t.Errorf("subscription %v, want %s", state, wantState)
				}
			})
		}
	}
}

// A podcast with four failures behind it is refreshed on request; the success
// commits, then a panic in the commit's after-commit work (the queue
// publisher's) reaches the worker. The success is the attempt's result: kept,
// the request answered, no failure, the next attempt after the interval, and
// AfterAttempt hears of a success.
func TestAPanicAfterTheOutcomeIsDurable(t *testing.T) {
	e := newEnv(t)
	fs := newFeedServer(t)
	p := populated(t, e, fs, "/feed")
	row := e.row(p)
	row.Failures, row.LastError, row.NextAt = 4, `{"label":"io"}`, e.clock.ms()
	e.putRow(row)
	earlier := row.LastSuccess
	e.clock.Advance(2 * time.Hour)
	r := e.refresher(testFetcher(), Config{})
	var log bytes.Buffer
	r.log = slog.New(slog.NewTextHandler(&log, nil))
	var a attempts
	r.cfg.AfterAttempt = a.hook
	seq := ask(t, r, e.account, p, p)
	arm := afterCommitPanic(e)
	var once sync.Once
	r.fault = func(stage string) error {
		if stage == "outcome" {
			once.Do(arm)
		}
		return nil
	}
	if res, err := r.pass(context.Background(), false, false); err != nil || res.started != 1 {
		t.Fatalf("dispatch: %+v %v", res, err)
	}
	r.jobs.Wait()
	now := e.clock.ms()
	got := e.row(p)
	if got.LastSuccess != now || got.LastSuccess == earlier || got.DoneSeq < seq {
		t.Errorf("the success or the answer was lost: %+v (earlier success %d)", got, earlier)
	}
	if got.Failures != 0 || got.LastError != "" || got.NextAt != now+time.Hour.Milliseconds() {
		t.Errorf("failures %d, live error %q, next in %d ms", got.Failures, got.LastError, got.NextAt-now)
	}
	if st := e.podcastRecord(p, "refresh_status"); strings.Contains(st, `"label"`) {
		t.Errorf("status %s", st)
	}
	if calls := a.got(); !slices.Equal(calls, []string{p + " succeeded"}) {
		t.Errorf("AfterAttempt %v", calls)
	}
	if strings.Contains(log.String(), "secret_pw") || !strings.Contains(log.String(), "a panic after a refresh's outcome was written") {
		t.Errorf("log: %s", log.String())
	}
}

// A panic, then storage refuses the failure recorded in place of the outcome
// once and writes again, on a scheduled refresh and on a single podcast's
// request with Keep updated off: the I/O failure is recorded instead (PROTOCOL
// §9.6) and the request answered, after a fetch panic (two writes) and after
// a panic in the outcome's commit (three: the outcome, the parser exception,
// the I/O failure).
func TestATransientWriteAfterAPanic(t *testing.T) {
	for _, where := range []string{"fetch", "outcome commit"} {
		for _, how := range []string{"scheduled", "requested, keep updated off"} {
			t.Run(where+"/"+how, func(t *testing.T) {
				e := newEnv(t)
				fs := newFeedServer(t)
				var p string
				var seq int64
				r := e.refresher(&hookFetcher{inner: testFetcher(), panicFirst: where == "fetch"}, Config{})
				if how == "scheduled" {
					p = populated(t, e, fs, "/feed")
					e.clock.Advance(2 * time.Hour)
				} else {
					p = keptUpdatedOff(t, e, fs)
					e.clock.Advance(10 * time.Minute)
					seq = ask(t, r, e.account, p, p)
				}
				var mu sync.Mutex
				writes := 0
				r.fault = func(stage string) error {
					if stage != "outcome" {
						return nil
					}
					mu.Lock()
					writes++
					n := writes
					mu.Unlock()
					switch {
					case where == "outcome commit" && n == 1:
						panic("bad https://alice:secret_pw@example.org/feed")
					case (where == "fetch" && n == 1) || (where == "outcome commit" && n == 2):
						return errors.New("storage failed")
					}
					return nil
				}
				if res, err := r.pass(context.Background(), false, false); err != nil || res.started != 1 {
					t.Fatalf("dispatch: %+v %v", res, err)
				}
				r.jobs.Wait()
				now := e.clock.ms()
				row := e.row(p)
				wantWrites := 2
				if where == "outcome commit" {
					wantWrites = 3
				}
				mu.Lock()
				n := writes
				mu.Unlock()
				if n != wantWrites {
					t.Errorf("%d outcome writes, want %d", n, wantWrites)
				}
				if !strings.Contains(row.LastError, `"label":"io"`) {
					t.Errorf("live error %q", row.LastError)
				}
				if st := e.podcastRecord(p, "refresh_status"); !strings.Contains(st, `"label":"io"`) {
					t.Errorf("status %s", st)
				}
				if row.Failures != 1 || row.NextAt != now+backoffBase.Milliseconds() {
					t.Errorf("failures %d, next in %d ms", row.Failures, row.NextAt-now)
				}
				if how != "scheduled" {
					sts, err := r.Status(context.Background(), e.account, []string{p}, nil)
					if err != nil || len(sts) != 1 || sts[0].DoneSeq < seq || sts[0].InProgress {
						t.Errorf("status read %+v %v", sts, err)
					}
				}
			})
		}
	}
}
