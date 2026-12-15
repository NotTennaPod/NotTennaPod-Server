package api

// Sync writes the client gave up on (PROTOCOL §6.4): a push or a recovery
// request the server read whole runs to its end, and the client's retry is
// answered from what it kept.

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// abandoning serves the env over a real connection and sends requests that
// the client abandons once the server has read them whole and started work.
type abandoning struct {
	t       *testing.T
	srv     *httptest.Server
	started chan context.Context // the server side's request context, as the handler starts
	ended   chan struct{}        // the handler returned
}

func newAbandoning(t *testing.T, e *env) *abandoning {
	a := &abandoning{t: t, started: make(chan context.Context, 1), ended: make(chan struct{}, 1)}
	a.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a.started <- r.Context()
		defer func() { a.ended <- struct{}{} }()
		e.srv.ServeHTTP(w, r)
	}))
	t.Cleanup(a.srv.Close)
	return a
}

// send posts body with token as a client that gives up: entered fires once
// the server holds the request inside the work; send then disconnects, waits
// until the server sees the disconnection, lets the work go on (resume) and
// waits for the handler to end.
func (a *abandoning) send(path, token string, body any, entered <-chan struct{}, resume func()) {
	a.t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		a.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, a.srv.URL+path, bytes.NewReader(raw))
	req.Host = testHost
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	done := make(chan error, 1)
	go func() {
		res, err := http.DefaultClient.Do(req)
		if err == nil {
			res.Body.Close()
		}
		done <- err
	}()
	serverCtx := <-a.started
	select {
	case <-entered:
	case <-time.After(time.Minute):
		a.t.Fatal("the request never reached its work")
	}
	cancel()
	if err := <-done; err == nil {
		a.t.Fatal("the client was answered before it gave up")
	}
	select {
	case <-serverCtx.Done():
	case <-time.After(time.Minute):
		a.t.Fatal("the server never saw the client go")
	}
	resume()
	select {
	case <-a.ended:
	case <-time.After(time.Minute):
		a.t.Fatal("the abandoned request never ended")
	}
}

// A push whose client gave up after sending it whole still commits; its
// retry is answered duplicate, with the receipts the commit made, at once.
func TestAbandonedPushCommits(t *testing.T) {
	e := newEnv(t, withSync(t))
	e.setupAdmin("root", "root-password-1")
	p := e.phoneOf("root", "root-password-1")
	svc := e.srv.cfg.Protocol
	entered, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	svc.SetPushBeforeCommitForTest(func() error {
		once.Do(func() {
			close(entered)
			<-resume
		})
		return nil
	})
	f1, f2 := p.noteFact("one"), p.noteFact("two")
	body := p.pushBody(op{1, f1, nil}, op{2, f2, nil})
	newAbandoning(t, e).send("/v1/push", p.token, body, entered, func() { close(resume) })
	if n := e.count(`SELECT COUNT(*) FROM transport_slots WHERE install_id = ?`, p.install); n != 2 {
		t.Fatalf("%d slots consumed after the client gave up; want 2", n)
	}
	start := time.Now()
	first := pushed(t, e.do(http.MethodPost, "/v1/push", body, p.cred))
	second := pushed(t, e.do(http.MethodPost, "/v1/push", body, p.cred))
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("the retries took %v", took)
	}
	if first.InstallWatermark != 2 || len(first.Results) != 2 {
		t.Fatalf("retry: %+v", first)
	}
	for i, r := range first.Results {
		if r.Status != "duplicate" || len(r.Receipt) == 0 {
			t.Fatalf("retry result %d: %+v", i, r)
		}
		if !bytes.Equal(r.Receipt, second.Results[i].Receipt) {
			t.Errorf("result %d: receipts differ between retries: %s, %s", i, r.Receipt, second.Results[i].Receipt)
		}
		var receipt map[string]any
		if err := json.Unmarshal(r.Receipt, &receipt); err != nil || receipt["outcome"] != "applied" {
			t.Errorf("result %d: receipt %s", i, r.Receipt)
		}
	}
	if n := e.count(`SELECT COUNT(*) FROM facts WHERE op_id IN (?, ?)`, f1["op_id"], f2["op_id"]); n != 2 {
		t.Errorf("%d facts; want 2", n)
	}
}

// holdPushes holds the first push that reaches its commit inside its
// transaction, holding the writer, until release; entered fires once it
// holds. release is idempotent.
func holdPushes(e *env) (entered <-chan struct{}, release func()) {
	in, resume := make(chan struct{}), make(chan struct{})
	var once, released sync.Once
	e.srv.cfg.Protocol.SetPushBeforeCommitForTest(func() error {
		once.Do(func() {
			close(in)
			<-resume
		})
		return nil
	})
	release = func() { released.Do(func() { close(resume) }) }
	e.t.Cleanup(release)
	return in, release
}

// pushAsync sends a push and delivers its answer.
func pushAsync(e *env, body map[string]any, cred opt) <-chan *response {
	out := make(chan *response, 1)
	go func() { out <- e.do(http.MethodPost, "/v1/push", body, cred) }()
	return out
}

// answeredBusy expects r to be answered server_busy with retry_after within
// limit.
func answeredBusy(t *testing.T, r <-chan *response, limit time.Duration, what string) bool {
	t.Helper()
	select {
	case res := <-r:
		res.expect(http.StatusServiceUnavailable, "server_busy")
		if s := res.retryAfter(); s < 10 || s > 30 {
			t.Errorf("%s: retry_after %d", what, s)
		}
		return true
	case <-time.After(limit):
		t.Errorf("%s was not answered within %v", what, limit)
		return false
	}
}

// A push that arrives while another of its installation runs waits for it,
// then is busy with retry_after; nothing is admitted twice, and once the
// first ends the same push is answered duplicate.
func TestConcurrentPushOfOneInstallationIsBusy(t *testing.T) {
	e := newEnv(t, withSync(t))
	e.setupAdmin("root", "root-password-1")
	p := e.phoneOf("root", "root-password-1")
	other := e.phoneOf("root", "root-password-1")
	svc := e.srv.cfg.Protocol
	svc.SetPushWaitForTest(300*time.Millisecond, nil)
	entered, release := holdPushes(e)
	f1 := p.noteFact("one")
	body := p.pushBody(op{1, f1, nil})
	first := pushAsync(e, body, p.cred)
	<-entered
	second := pushAsync(e, body, p.cred)
	answeredBusy(t, second, 20*time.Second, "the second push, while the first ran")
	// The first, still running, is answered busy too; it goes on.
	answeredBusy(t, first, 20*time.Second, "the first push, still running")
	// Another installation is not turned away: it waits for the writer.
	svc.SetPushWaitForTest(0, nil)
	otherDone := pushAsync(e, other.pushBody(op{1, other.noteFact("other"), nil}), other.cred)
	release()
	if st := other.statuses(<-otherDone); len(st) != 1 || st[0] != "accepted" {
		t.Fatalf("the other installation's push: %v", st)
	}
	svc.WaitPushes()
	if st := p.statuses(e.do(http.MethodPost, "/v1/push", body, p.cred)); len(st) != 1 || st[0] != "duplicate" {
		t.Fatalf("the retry after the first ended: %v", st)
	}
	if n := e.count(`SELECT COUNT(*) FROM facts WHERE op_id = ?`, f1["op_id"]); n != 1 {
		t.Errorf("%d copies of the fact", n)
	}
	if n := e.count(`SELECT COUNT(*) FROM transport_slots WHERE install_id = ?`, p.install); n != 1 {
		t.Errorf("%d slots", n)
	}
}

// A device's retry while its long push holds the writer reaches its turn
// and is answered server_busy within the push wait, even when the device's
// activity stamp is due: nothing before the turn waits for the writer.
func TestRetryDuringALongPushIsAnsweredInTime(t *testing.T) {
	e := newEnv(t, withSync(t))
	e.setupAdmin("root", "root-password-1")
	p := e.phoneOf("root", "root-password-1")
	svc := e.srv.cfg.Protocol
	const wait = time.Second
	svc.SetPushWaitForTest(wait, nil)
	entered, release := holdPushes(e)
	f1 := p.noteFact("one")
	body := p.pushBody(op{1, f1, nil})
	first := pushAsync(e, body, p.cred)
	<-entered
	// The device was last seen longer ago than the activity stamp's interval.
	e.clock.Advance(2 * touchInterval)
	retry := pushAsync(e, body, p.cred)
	// The first push holds the writer until the retry is answered (or, if
	// it never is, past every client's 30 s).
	if !answeredBusy(t, retry, wait+4*time.Second, "the retry, while the first push held the writer") {
		select {
		case <-retry:
		case <-time.After(30 * time.Second):
		}
	}
	answeredBusy(t, first, 30*time.Second, "the first push, still running")
	release()
	svc.WaitPushes()
	if st := p.statuses(e.do(http.MethodPost, "/v1/push", body, p.cred)); len(st) != 1 || st[0] != "duplicate" {
		t.Fatalf("the retry after the first ended: %v", st)
	}
	if n := e.count(`SELECT COUNT(*) FROM facts WHERE op_id = ?`, f1["op_id"]); n != 1 {
		t.Errorf("%d copies of the fact", n)
	}
}

// A push whose own work outlasts the push wait is answered server_busy
// with retry_after before its client gives up, and goes on to its commit;
// the retry receives its receipts as duplicates, once.
// Another device's push, arriving while one device's push holds the writer,
// is answered within PushWait too: nothing before its turn (the activity
// stamp of a device last seen long ago) waits for the writer. Both commit.
func TestOtherDevicesPushDuringALongPushIsAnsweredInTime(t *testing.T) {
	e := newEnv(t, withSync(t))
	e.setupAdmin("root", "root-password-1")
	p := e.phoneOf("root", "root-password-1")
	q := e.phoneOf("root", "root-password-1")
	svc := e.srv.cfg.Protocol
	const wait = time.Second
	svc.SetPushWaitForTest(wait, nil)
	entered, release := holdPushes(e)
	f1, f2 := p.noteFact("one"), q.noteFact("two")
	first := pushAsync(e, p.pushBody(op{1, f1, nil}), p.cred)
	<-entered
	// The other device was last seen longer ago than the activity stamp's interval.
	e.clock.Advance(2 * touchInterval)
	other := pushAsync(e, q.pushBody(op{1, f2, nil}), q.cred)
	if !answeredBusy(t, other, wait+4*time.Second, "the other device's push, while the first held the writer") {
		select {
		case <-other:
		case <-time.After(30 * time.Second):
		}
	}
	answeredBusy(t, first, 30*time.Second, "the first push, still running")
	release()
	svc.WaitPushes()
	for _, f := range []map[string]any{f1, f2} {
		if n := e.count(`SELECT COUNT(*) FROM facts WHERE op_id = ?`, f["op_id"]); n != 1 {
			t.Errorf("%d copies of fact %v", n, f["op_id"])
		}
	}
}

func TestLongPushIsAnsweredBusyAndCommits(t *testing.T) {
	e := newEnv(t, withSync(t))
	e.setupAdmin("root", "root-password-1")
	p := e.phoneOf("root", "root-password-1")
	svc := e.srv.cfg.Protocol
	const wait = 500 * time.Millisecond
	svc.SetPushWaitForTest(wait, nil)
	entered, release := holdPushes(e)
	f1, f2 := p.noteFact("one"), p.noteFact("two")
	body := p.pushBody(op{1, f1, nil}, op{2, f2, nil})
	first := pushAsync(e, body, p.cred)
	<-entered
	if !answeredBusy(t, first, wait+4*time.Second, "the long push") {
		release()
		<-first
	}
	release()
	svc.WaitPushes()
	if n := e.count(`SELECT COUNT(*) FROM transport_slots WHERE install_id = ?`, p.install); n != 2 {
		t.Fatalf("%d slots consumed after the push was answered busy; want 2", n)
	}
	svc.SetPushWaitForTest(0, nil)
	retry := pushed(t, e.do(http.MethodPost, "/v1/push", body, p.cred))
	again := pushed(t, e.do(http.MethodPost, "/v1/push", body, p.cred))
	if retry.InstallWatermark != 2 || len(retry.Results) != 2 {
		t.Fatalf("retry: %+v", retry)
	}
	for i, r := range retry.Results {
		if r.Status != "duplicate" || len(r.Receipt) == 0 || !bytes.Equal(r.Receipt, again.Results[i].Receipt) {
			t.Fatalf("retry result %d: %+v, then %+v", i, r, again.Results[i])
		}
	}
	if n := e.count(`SELECT COUNT(*) FROM facts WHERE op_id IN (?, ?)`, f1["op_id"], f2["op_id"]); n != 2 {
		t.Errorf("%d facts; want 2", n)
	}
}

// A retry waiting for its installation's earlier push takes its turn as
// soon as that push ends, within the push wait, and is answered from the
// slots it consumed.
func TestConcurrentRetryIsAnsweredOnceTheFirstEnds(t *testing.T) {
	e := newEnv(t, withSync(t))
	e.setupAdmin("root", "root-password-1")
	p := e.phoneOf("root", "root-password-1")
	svc := e.srv.cfg.Protocol
	const wait = 10 * time.Second
	waiting := make(chan struct{}, 8)
	svc.SetPushWaitForTest(wait, func() { waiting <- struct{}{} })
	entered, release := holdPushes(e)
	f1 := p.noteFact("one")
	body := p.pushBody(op{1, f1, nil})
	first := pushAsync(e, body, p.cred)
	<-entered
	e.clock.Advance(2 * touchInterval)
	retry := pushAsync(e, body, p.cred)
	select {
	case <-waiting:
	case <-time.After(wait):
		t.Fatal("the retry never waited for the first push")
	}
	start := time.Now()
	release()
	if st := p.statuses(<-first); len(st) != 1 || st[0] != "accepted" {
		t.Fatalf("the first push: %v", st)
	}
	select {
	case r := <-retry:
		if st := p.statuses(r); len(st) != 1 || st[0] != "duplicate" {
			t.Fatalf("the retry: %v", st)
		}
	case <-time.After(wait):
		t.Fatal("the retry was not answered within the push wait")
	}
	if took := time.Since(start); took >= wait-wait/10 {
		t.Errorf("the retry took %v after the first ended", took)
	}
	if n := e.count(`SELECT COUNT(*) FROM facts WHERE op_id = ?`, f1["op_id"]); n != 1 {
		t.Errorf("%d copies of the fact", n)
	}
}

// A shutdown stops an abandoned push: it rolls back, consuming nothing, and
// the device's retry after the restart admits it, once.
func TestShutdownStopsAnAbandonedPush(t *testing.T) {
	e := newEnv(t, withSync(t))
	e.setupAdmin("root", "root-password-1")
	p := e.phoneOf("root", "root-password-1")
	entered, release := holdPushes(e)
	f1, f2 := p.noteFact("one"), p.noteFact("two")
	body := p.pushBody(op{1, f1, nil}, op{2, f2, nil})
	newAbandoning(t, e).send("/v1/push", p.token, body, entered, func() {
		e.srv.Shutdown()
		release()
	})
	e.srv.cfg.Protocol.WaitPushes()
	if n := e.count(`SELECT COUNT(*) FROM transport_slots WHERE install_id = ?`, p.install); n != 0 {
		t.Fatalf("%d slots consumed by a push the shutdown stopped; want 0", n)
	}
	e.srv.Close()
	if err := e.store.Close(); err != nil {
		t.Fatal(err)
	}
	e.reopen(withSync(t))
	if st := p.statuses(e.do(http.MethodPost, "/v1/push", body, p.cred)); len(st) != 2 || st[0] != "accepted" || st[1] != "accepted" {
		t.Fatalf("the retry after the restart: %v", st)
	}
	if st := p.statuses(e.do(http.MethodPost, "/v1/push", body, p.cred)); len(st) != 2 || st[0] != "duplicate" || st[1] != "duplicate" {
		t.Fatalf("the next retry: %v", st)
	}
	if n := e.count(`SELECT COUNT(*) FROM facts WHERE op_id IN (?, ?)`, f1["op_id"], f2["op_id"]); n != 2 {
		t.Errorf("%d facts; want 2", n)
	}
	if n := e.count(`SELECT COUNT(*) FROM transport_slots WHERE install_id = ?`, p.install); n != 2 {
		t.Errorf("%d slots; want 2", n)
	}
}

// A recovery upload whose client gave up after sending it whole still keeps
// what it stored; the retry is answered the same, at once.
func TestAbandonedRecoveryUploadKeepsItsPart(t *testing.T) {
	r := newRecoveryEnv(t)
	r.raise()
	child, cr := r.fact(1)
	parts := frame(t, child, 80)
	if len(parts) < 2 {
		t.Fatalf("%d parts", len(parts))
	}
	entry := map[string]any{"part": parts[0], "receipt": cr}
	entered, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	r.svc().SetRecoveryJobHooksForTest(func(point string) error {
		if point == "cheap" {
			once.Do(func() {
				close(entered)
				<-resume
			})
		}
		return nil
	}, 0, 0)
	newAbandoning(t, r.e).send("/v1/sync/recovery/upload", r.p.token, map[string]any{"recovery_id": r.rid, "entries": []any{entry}},
		entered, func() { close(resume) })
	if n := r.e.count("SELECT count(*) FROM push_parts WHERE account_id=? AND install_seq<0", r.account); n != 1 {
		t.Fatalf("%d parts stored after the client gave up; want 1", n)
	}
	start := time.Now()
	if st := uploadStatus(t, r.upload(entry)); st != "part_stored" {
		t.Fatalf("retry: %s", st)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("the retry took %v", took)
	}
	if n := r.e.count("SELECT count(*) FROM push_parts WHERE account_id=? AND install_seq<0", r.account); n != 1 {
		t.Errorf("%d parts after the retry", n)
	}
}

// A recovery inventory and a finish whose client gave up after sending them
// whole still record what they record (a conflict; the finish's outcome),
// and their retries are answered the same (PROTOCOL §17.20).
func TestAbandonedInventoryAndFinishComplete(t *testing.T) {
	r := newRecoveryEnv(t)
	f, rc := r.fact(1)
	r.upload(map[string]any{"fact": f, "receipt": rc}).must(http.StatusOK)
	for _, point := range []string{"inventory", "finish"} {
		entered, resume := make(chan struct{}), make(chan struct{})
		var once sync.Once
		r.svc().SetRecoveryJobHooksForTest(func(p string) error {
			if p == point {
				once.Do(func() {
					close(entered)
					<-resume
				})
			}
			return nil
		}, 0, 0)
		body := map[string]any{"recovery_id": r.rid, "complete": true}
		if point == "inventory" {
			// The fact under another content: a conflict, which the recovery records.
			body = map[string]any{"recovery_id": r.rid, "entries": []any{map[string]any{"kind": "fact", "op_id": f["op_id"],
				"content_hash": strings.Repeat("c", 64), "position": []any{1, 1, 0}}}}
		}
		newAbandoning(t, r.e).send("/v1/sync/recovery/"+point, r.p.token, body, entered, func() { close(resume) })
		r.svc().SetRecoveryJobHooksForTest(nil, 0, 0)
		if point == "inventory" {
			if n := r.e.count(`SELECT COUNT(*) FROM recoveries WHERE account_id = ? AND recovery_id = ? AND problems LIKE '%conflict%'`, r.account, r.rid); n != 1 {
				t.Fatalf("the abandoned inventory recorded no conflict")
			}
			continue
		}
		if n := r.e.count(`SELECT COUNT(*) FROM recoveries WHERE account_id = ? AND recovery_id = ? AND finished_at IS NOT NULL`, r.account, r.rid); n != 1 {
			t.Fatalf("the abandoned finish recorded nothing")
		}
		r.e.do(http.MethodPost, "/v1/sync/recovery/finish", body, r.p.cred).must(http.StatusOK)
	}
}
