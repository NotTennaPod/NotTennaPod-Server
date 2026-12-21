package api

import (
	"bytes"
	"compress/gzip"
	"database/sql"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

func init() {
	for code, status := range map[string]int{"history_expired": 410, "unsupported_media_type": 415} {
		if _, ok := errorStatus[code]; !ok {
			errorStatus[code] = []int{status}
		}
	}
}

func v2() opt { return hdr("NotTennaPod-Protocol", "2") }

// exec runs a statement on the database file through a separate
// connection (a state the test sets up by hand).
func (e *env) exec(query string, args ...any) {
	e.t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(e.dir, "nottennapod.db")+"?_pragma=busy_timeout(5000)")
	if err != nil {
		e.t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(query, args...); err != nil {
		e.t.Fatalf("%s: %v", query, err)
	}
}

func (p *phone) pullBody() map[string]any {
	return map[string]any{"cursor": p.cursor, "install_id": p.install, "acked_install_seq": p.acked}
}

// TestProtocol1ServedBeforeCompactionAnd426After: the server offers
// protocol 2 and serves protocol 1 to an account until its first
// compaction's run is recorded; from then on a protocol-1 sync request or
// web read answers 426 version_unsupported and a protocol-2 one is served
// (PROTOCOL §17.1).
func TestProtocol1ServedBeforeCompactionAnd426After(t *testing.T) {
	e := newEnv(t, withSync(t), withReads(t))
	session, account := e.setupAdmin("owner", "correct horse battery")
	info := e.do(http.MethodGet, "/v1/info", nil).must(200)
	if got := info.obj("protocol"); got["max"] != float64(2) || got["min"] != float64(1) {
		t.Errorf("GET /v1/info offers %v, want protocols 1 to 2", got)
	}
	bounds := info.obj("bounds")
	for k, want := range map[string]float64{"history_window_days": 30, "recovery_open_running_days": 30, "max_frontier_page": 4096,
		"max_snapshot_keys": 20000, "push_wait_seconds": 20} {
		if bounds[k] != want {
			t.Errorf("GET /v1/info's %s is %v, want %v", k, bounds[k], want)
		}
	}
	if enc, _ := bounds["request_encodings"].([]any); len(enc) != 1 || enc[0] != "gzip" {
		t.Errorf("GET /v1/info's request_encodings %v", bounds["request_encodings"])
	}
	p := e.phoneOf("owner", "correct horse battery")
	p.push(op{seq: 1, fact: p.noteFact("one")}).must(200)
	e.do(http.MethodPost, "/v1/pull", p.pullBody(), p.cred).must(200)
	e.exec(`INSERT INTO compaction_state (account_id, first_at) VALUES (?, 0)`, account)
	e.do(http.MethodPost, "/v1/pull", p.pullBody(), p.cred).expect(426, "version_unsupported")
	p.push(op{seq: 2, fact: p.noteFact("two")}).expect(426, "version_unsupported")
	e.do(http.MethodPost, "/v1/snapshot", map[string]any{"mode": "attach", "install_id": p.install, "acked_install_seq": 0}, p.cred).
		expect(426, "version_unsupported")
	e.do(http.MethodPost, "/v1/pull", p.pullBody(), p.cred, v2()).must(200)
	// The web client's reads likewise: a protocol-1 browser reads no
	// compacted history.
	e.registerWeb(session, newID(), newID()).must(http.StatusOK)
	web := browser(session)
	e.do(http.MethodGet, "/v1/read/summary", nil, web).expect(426, "version_unsupported")
	e.do(http.MethodGet, "/v1/read/summary", nil, web, v2()).must(200)
}

// TestGateWaitsForRecentInstallations: an installation records the highest
// protocol its requests carried; an account's first compaction waits for
// every installation seen in the last 30 days to declare protocol 2, and
// the service page names what holds it; an installation not seen for 30
// days does not (PROTOCOL §17.1).
func TestGateWaitsForRecentInstallations(t *testing.T) {
	e := newEnv(t, withSync(t))
	_, account := e.setupAdmin("owner", "correct horse battery")
	old := e.newPhone("owner", "correct horse battery", deviceAt("iPad", "1.4"))
	current := e.newPhone("owner", "correct horse battery", deviceAt("iPhone", "2.0"))
	e.do(http.MethodPost, "/v1/pull", current.pullBody(), current.cred, v2()).must(200)
	e.do(http.MethodPost, "/v1/pull", old.pullBody(), old.cred).must(200)
	gate := func() string {
		var reason string
		if err := e.store.Read(t.Context(), func(r *storage.ReadTx) error {
			var err error
			reason, err = r.Account(account).ProtocolGate(e.clock.Now().UnixMilli())
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return reason
	}
	if got := gate(); got != "Waiting for: iPad (app 1.4) to update" {
		t.Errorf("the gate: %q, want it to wait for the iPad", got)
	}
	e.clock.Advance(31 * 24 * time.Hour)
	e.do(http.MethodPost, "/v1/pull", current.pullBody(), current.cred, v2()).must(200)
	if got := gate(); got != "" {
		t.Errorf("an installation not seen for 31 days holds the gate: %q", got)
	}
	// Declaring protocol 2 opens it too.
	e.do(http.MethodPost, "/v1/pull", old.pullBody(), old.cred, v2()).must(200)
	if got := gate(); got != "" {
		t.Errorf("after every installation declared protocol 2: %q", got)
	}
}

// TestGateIgnoresRevokedAndSupersededInstallations: a protocol-1
// installation seen in the last 30 days holds an account's first compaction
// only while it can still sync: once revoked, or superseded by a successor
// (which declares protocol 2), it no longer does (PROTOCOL §17.1).
func TestGateIgnoresRevokedAndSupersededInstallations(t *testing.T) {
	e := newEnv(t, withSync(t))
	_, account := e.setupAdmin("owner", "correct horse battery")
	current := e.newPhone("owner", "correct horse battery", deviceAt("iPhone", "2.0"))
	revoked := e.newPhone("owner", "correct horse battery", deviceAt("iPad", "1.4"))
	copied := e.newPhone("owner", "correct horse battery", deviceAt("Pixel", "1.3"))
	e.do(http.MethodPost, "/v1/pull", current.pullBody(), current.cred, v2()).must(200)
	for _, p := range []*phone{revoked, copied} {
		e.do(http.MethodPost, "/v1/pull", p.pullBody(), p.cred).must(200)
	}
	gate := func() string {
		var reason string
		if err := e.store.Read(t.Context(), func(r *storage.ReadTx) error {
			var err error
			reason, err = r.Account(account).ProtocolGate(e.clock.Now().UnixMilli())
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return reason
	}
	if got := gate(); !strings.Contains(got, "iPad") || !strings.Contains(got, "Pixel") {
		t.Fatalf("the gate: %q, want it to wait for the iPad and the Pixel", got)
	}
	e.revoke(current.cred, revoked.install).must(200)
	if got := gate(); strings.Contains(got, "iPad") || !strings.Contains(got, "Pixel") {
		t.Errorf("after the iPad's revocation the gate is %q, want it to wait for the Pixel only", got)
	}
	successor := newID()
	tok := e.successor(copied.cred, successor, copied.nonce).must(200).str("token")
	e.do(http.MethodPost, "/v1/pull", map[string]any{"cursor": copied.cursor, "install_id": successor, "acked_install_seq": 0}, bearer(tok),
		v2()).must(200)
	if got := gate(); got != "" {
		t.Errorf("after the Pixel's successor declared protocol 2 the gate is %q, want it open", got)
	}
}

func deviceAt(name, version string) map[string]any {
	d := device(name)
	d["app_version"] = version
	return d
}

// newPhone signs a device in under a name and app version.
func (e *env) newPhone(username, password string, dev map[string]any) *phone {
	e.t.Helper()
	id, nonce := newID(), newID()
	tok := e.signInAs(username, password, id, nonce, dev).must(200).str("token")
	p := &phone{e: e, cred: bearer(tok), token: tok, install: id, nonce: nonce, author: newID()}
	p.cursor = p.attach(0).head
	return p
}

func gzipped(t *testing.T, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// TestGzipRequestBodyBounded: a protocol-2 push may be compressed and is
// answered as the plain one; a body that inflates past max_request_bytes is
// 413 without inflating it whole; protocol 1 sends no compressed bodies
// (PROTOCOL §17.20).
func TestGzipRequestBodyBounded(t *testing.T) {
	e := newEnv(t, withSync(t))
	e.setupAdmin("owner", "correct horse battery")
	p := e.phoneOf("owner", "correct horse battery")
	plain := encode(t, http.MethodPost, p.pushBody(op{seq: 1, fact: p.noteFact("one")}))
	enc := hdr("Content-Encoding", "gzip")
	e.do(http.MethodPost, "/v1/push", rawBody(gzipped(t, plain)), p.cred, enc).expect(415, "unsupported_media_type")
	r := e.do(http.MethodPost, "/v1/push", rawBody(gzipped(t, plain)), p.cred, enc, v2()).must(200)
	if res := r.body["results"].([]any)[0].(map[string]any); res["status"] != "accepted" {
		t.Errorf("the compressed push: %v", res)
	}
	// A body that inflates past the bound: the plain push's bytes padded
	// with spaces past max_request_bytes.
	bomb := append(bytes.TrimSuffix(plain, []byte("}")), []byte(strings.Repeat(" ", protocol.MaxRequestBytes)+"}")...)
	e.do(http.MethodPost, "/v1/push", rawBody(gzipped(t, bomb)), p.cred, enc, v2()).expect(413, "payload_too_large")
}

func TestProtocol2FastSnapshotReturnsFirstPage(t *testing.T) {
	e := newEnv(t, withSync(t))
	e.setupAdmin("owner", "correct horse battery")
	p := e.phoneOf("owner", "correct horse battery")
	p.push(op{seq: 1, fact: p.noteFact("one")}).must(200)
	body := map[string]any{"mode": "state", "install_id": p.install, "acked_install_seq": 1}
	r := e.do(http.MethodPost, "/v1/snapshot", body, p.cred, v2()).must(200)
	if decodePage(t, r).Manifest == nil {
		t.Fatal("missing snapshot manifest on the first request")
	}
}

// TestProtocol2SnapshotIsAJob: a protocol-2 snapshot whose view is being
// materialized answers 202 with its progress after a brief wait, and its repeat joins
// the same job; a protocol-1 snapshot never gets 202: it waits for the view
// and then answers server_busy (PROTOCOL §17.11, §17.20).
func TestProtocol2SnapshotIsAJob(t *testing.T) {
	var svc *protocol.Service
	e := newEnv(t, withSync(t), func(c *Config) { svc = c.Protocol })
	e.setupAdmin("owner", "correct horse battery")
	p := e.phoneOf("owner", "correct horse battery")
	p.push(op{seq: 1, fact: p.noteFact("one")}).must(200)
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) }) // a failed check leaves no build waiting
	var builds atomic.Int32
	svc.Views.SetViewWaitForTest(200*time.Millisecond, func() { builds.Add(1); <-release })
	t.Cleanup(func() { svc.Views.SetViewWaitForTest(0, nil) })
	body := map[string]any{"mode": "state", "install_id": p.install, "acked_install_seq": 1}
	for range 2 {
		start := time.Now()
		r := e.do(http.MethodPost, "/v1/snapshot", body, p.cred, v2()).must(202)
		if took := time.Since(start); took > time.Second {
			t.Errorf("the 202 took %v", took)
		}
		if r.obj("building") == nil || r.retryAfter() < 1 {
			t.Errorf("the 202's body %s", r.raw)
		}
	}
	attach := map[string]any{"mode": "attach", "install_id": p.install, "acked_install_seq": 0}
	r := e.do(http.MethodPost, "/v1/snapshot", attach, p.cred)
	r.expect(503, "server_busy")
	once.Do(func() { close(release) })
	svc.Views.Wait()
	if n := builds.Load(); n != 2 {
		t.Errorf("%d builds, want one per request kind (the repeat joins its job)", n)
	}
	pg := decodePage(t, e.do(http.MethodPost, "/v1/snapshot", body, p.cred, v2()))
	if pg.Manifest == nil {
		t.Error("the repeat after the build did not get the snapshot")
	}
	e.do(http.MethodPost, "/v1/snapshot", body, p.cred).expect(400, "invalid_request") // protocol 1 has no state snapshot
}

// TestSignInNamesTheLibrary: a protocol-2 device sign-in names the
// account's library (PROTOCOL §17.16); a protocol-1 one is unchanged.
func TestSignInNamesTheLibrary(t *testing.T) {
	e := newEnv(t, withSync(t))
	e.setupAdmin("owner", "correct horse battery")
	r := e.signInAs("owner", "correct horse battery", newID(), newID(), deviceAt("iPhone", "2.0"), v2()).must(200)
	if lib := r.obj("library"); lib == nil || lib["log_id"] == "" {
		t.Errorf("the protocol-2 sign-in's library: %v", r.body)
	}
	r = e.signInAs("owner", "correct horse battery", newID(), newID(), deviceAt("iPhone", "1.0")).must(200)
	if _, ok := r.body["library"]; ok {
		t.Error("a protocol-1 sign-in names a library")
	}
}

// TestReadResponsesCarryTheStampAtTheHead: a protocol-2 browser's read-API
// response at the account's current head carries a top-level sync_stamp of
// that head, and the stamp is recorded for its installation; a protocol-1
// response carries none (PROTOCOL §17.8).
func TestReadResponsesCarryTheStampAtTheHead(t *testing.T) {
	r := newReadEnv(t)
	if _, ok := r.get("/v1/read/summary").must(200).body["sync_stamp"]; ok {
		t.Error("a protocol-1 read response carries a sync stamp")
	}
	if n := r.count(`SELECT COUNT(*) FROM installations WHERE stamp_time > 0`); n != 0 {
		t.Fatalf("%d installations have a stamp before any was issued", n)
	}
	res := r.do(http.MethodGet, "/v1/read/summary", nil, r.web, v2()).must(200)
	stamp := res.obj("sync_stamp")
	if stamp == nil || stamp["head_seq"] != head(res)["seq"] || stamp["mac"] == "" {
		t.Fatalf("the protocol-2 read response's stamp %v at head %v", stamp, head(res))
	}
	if n := r.count(`SELECT COUNT(*) FROM installations WHERE stamp_time > 0`); n != 1 {
		t.Errorf("the issued stamp was recorded for %d installations, want 1", n)
	}
	// The response may have been lost: reading a view again presents no
	// cursor, so it acknowledges nothing; the cursor the browser itself
	// sends to GET /v1/read/frontier does.
	r.do(http.MethodGet, "/v1/read/summary", nil, r.web, v2()).must(200)
	if n := r.count(`SELECT COUNT(*) FROM installations WHERE last_synced_at IS NOT NULL`); n != 0 {
		t.Errorf("a view read again acknowledged a stamp whose response may have been lost")
	}
	// The installations list carries it, for the Replace confirmation.
	synced := func() any {
		for _, v := range r.do(http.MethodGet, "/v1/installations", nil, r.web).must(200).body["installations"].([]any) {
			if i := v.(map[string]any); i["current"] == true {
				return i["last_synced_at"]
			}
		}
		t.Fatal("the installations list has no current installation")
		return nil
	}
	if got := synced(); got != nil {
		t.Errorf("the installations list says last synchronized %v before any acknowledgement", got)
	}
	r.do(http.MethodGet, "/v1/read/frontier?cursor="+head(res)["cursor"].(string), nil, r.web, v2()).must(200)
	if n := r.count(`SELECT COUNT(*) FROM installations WHERE last_synced_at IS NOT NULL`); n != 1 {
		t.Errorf("the cursor the browser sent did not acknowledge its stamp")
	}
	if got, ok := synced().(float64); !ok || got <= 0 {
		t.Errorf("the installations list says last synchronized %v after the acknowledgement", synced())
	}
}

// A final pull can be the last thing a device does before going to sleep.
func TestInstallationSyncStatus(t *testing.T) {
	e := newEnv(t, withSync(t))
	e.setupAdmin("owner", "correct horse battery")
	reader := e.phoneOf("owner", "correct horse battery")
	p := e.phoneOf("owner", "correct horse battery")
	device := func() map[string]any {
		t.Helper()
		for _, row := range e.do(http.MethodGet, "/v1/installations", nil, reader.cred).must(200).body["installations"].([]any) {
			d := row.(map[string]any)
			if d["install_id"] == p.install {
				return d
			}
		}
		t.Fatal("missing phone")
		return nil
	}
	if _, ok := device()["sync_status"]; ok {
		t.Error("protocol 1 supplied no stamp, show only last seen")
	}
	e.do(http.MethodGet, "/v1/installations", nil, p.cred, v2()).must(200)
	if v, ok := device()["sync_status"]; !ok || v != nil {
		t.Fatalf("expected explicit null before the first sync, got %v", device())
	}
	pull := func() any {
		return e.do(http.MethodPost, "/v1/pull", p.pullBody(), p.cred, v2()).must(200).obj("sync_stamp")["time"]
	}
	check := func(atHead bool, sent any) {
		t.Helper()
		s, ok := device()["sync_status"].(map[string]any)
		if !ok || s["at_head"] != atHead || s["sent_at"] != sent {
			t.Fatalf("got %v, want at_head=%v sent_at=%v", s, atHead, sent)
		}
	}
	first := pull()
	check(true, first)
	if device()["last_synced_at"] != nil {
		t.Fatal("an idle phone did not confirm receipt")
	}
	pushed(t, reader.push(op{seq: 1, fact: reader.noteFact("new")}))
	check(false, first)
	check(true, pull())
	e.revoke(reader.cred, p.install).must(200)
	if _, ok := device()["sync_status"]; ok {
		t.Fatal("removed device still has a status")
	}
}
