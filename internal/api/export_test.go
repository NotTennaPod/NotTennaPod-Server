package api

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	mrand "math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/export"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/reference"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/viewstest"
)

func init() {
	errorStatus["export_busy"] = []int{409}
	errorStatus["export_expired"] = []int{410}
}

// exportEnv is a server with the library export, its free space and its
// secrets' unsealing under the test's control, and its log captured.
type exportEnv struct {
	*readEnv
	jobs     *export.Jobs
	free     atomic.Int64 // the disk's free bytes; negative: unknown
	sealFail atomic.Bool  // secrets do not unseal
	logs     *syncBuf
}

func withExports(x *exportEnv) func(*Config) {
	return func(c *Config) {
		x.logs = &syncBuf{}
		x.free.Store(1 << 50)
		x.jobs = &export.Jobs{Store: c.Store, Dir: filepath.Join(c.Store.Dir(), "exports"), Now: c.Now,
			FreeBytes: func(string) (int64, error) {
				if n := x.free.Load(); n >= 0 {
					return n, nil
				}
				return 0, errors.New("unknown")
			},
			Open: func(account, id string, sealed []byte) (map[string]any, error) {
				if x.sealFail.Load() {
					return nil, errors.New("the secret does not open")
				}
				return c.Protocol.OpenSecret(account, id, sealed)
			},
			Log: slog.New(slog.NewTextHandler(x.logs, nil))}
		c.Exports = x.jobs
	}
}

func newExportEnv(t *testing.T) *exportEnv {
	x := &exportEnv{}
	x.readEnv = newReadEnv(t, withExports(x))
	if err := x.jobs.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(x.jobs.Stop) // before the store closes
	return x
}

// exportBody is a POST /v1/export body.
func exportBody(kind string, offset int) map[string]any {
	return map[string]any{"kind": kind, "utc_offset_minutes": offset}
}

func (x *exportEnv) start(o opt, kind string, offset int) *response {
	x.t.Helper()
	return x.do(http.MethodPost, "/v1/export", exportBody(kind, offset), o)
}

func exportOf(r *response) map[string]any { return r.obj("export") }

func exportID(r *response) string {
	id, _ := exportOf(r)["export_id"].(string)
	return id
}

// wait polls the export until it is no longer building.
func (x *exportEnv) wait(o opt, id string) map[string]any {
	x.t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		st := exportOf(x.do(http.MethodGet, "/v1/export/"+id, nil, o).must(http.StatusOK))
		if st["status"] != "building" {
			return st
		}
		if time.Now().After(deadline) {
			x.t.Fatalf("export %s still building", id)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// file downloads an export's file.
func (x *exportEnv) file(o opt, id string, extra ...opt) *httptest.ResponseRecorder {
	x.t.Helper()
	return x.rawDo(http.MethodGet, "/v1/export/"+id+"/file", nil, append([]opt{o}, extra...)...)
}

// exportFiles lists the files in the exports folder.
func (x *exportEnv) exportFiles() []string {
	x.t.Helper()
	entries, err := os.ReadDir(filepath.Join(x.dir, "exports"))
	if err != nil {
		x.t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

// buildGate holds the next build that reaches a hook until released; a
// test that ends first releases it, so the build's goroutine can end.
type buildGate struct {
	armed   atomic.Bool
	reached chan string
	release chan struct{}
	once    sync.Once
}

func newBuildGate(t *testing.T) *buildGate {
	g := &buildGate{reached: make(chan string, 1), release: make(chan struct{})}
	t.Cleanup(g.open)
	return g
}

// open releases the held build (and every later one).
func (g *buildGate) open() { g.once.Do(func() { close(g.release) }) }

func (g *buildGate) arm() *buildGate { g.armed.Store(true); return g }

func (g *buildGate) hook(id string) {
	if g.armed.CompareAndSwap(true, false) {
		g.reached <- id
		<-g.release
	}
}

func (g *buildGate) wait(t *testing.T) string {
	t.Helper()
	select {
	case id := <-g.reached:
		return id
	case <-time.After(time.Minute):
		t.Fatal("no build reached the hook")
		return ""
	}
}

// openDB opens an exported database file read-only.
func openDB(t *testing.T, data []byte) *sql.DB {
	t.Helper()
	path := filepath.Join(t.TempDir(), "export.db")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func scalar(t *testing.T, db *sql.DB, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := db.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A full export of both kinds: the job, its status, the file's headers and
// bytes, an Android 3.12.1 database and OPML.
func TestExportEndpoints(t *testing.T) {
	x := newExportEnv(t)
	x.importInto(x.account, "emulator-parity-library.db")
	for _, c := range []struct {
		kind, ctype, name, ext string
		offset                 int
	}{
		{export.KindDatabase, "application/x-sqlite3", "NotTennaPodBackup-", ".db", 330},
		{export.KindOPML, "text/x-opml", "nottennapod-feeds-", ".opml", -570},
	} {
		started := x.start(x.web, c.kind, c.offset).must(http.StatusOK)
		st := exportOf(started)
		if st["status"] != "building" || st["kind"] != c.kind || st["utc_offset_minutes"] != float64(c.offset) {
			t.Fatalf("started %s", started.raw)
		}
		created := int64(st["created_at"].(float64))
		wantName := export.FileName(c.kind, created, c.offset)
		if st["file_name"] != wantName || !strings.HasPrefix(wantName, c.name) || !strings.HasSuffix(wantName, c.ext) {
			t.Fatalf("file name %v, want %s", st["file_name"], wantName)
		}
		done := x.wait(x.web, exportID(started))
		if done["status"] != "ready" || done["size"] == nil || done["expires_at"] == nil {
			t.Fatalf("finished %v", done)
		}
		if exp := int64(done["expires_at"].(float64)); exp != x.clock.Now().Add(time.Hour).UnixMilli() {
			t.Fatalf("expires at %d, want an hour after it became ready", exp)
		}
		res := x.file(x.web, exportID(started))
		body := res.Body.Bytes()
		if res.Code != http.StatusOK || res.Header().Get("Content-Type") != c.ctype || res.Header().Get("Cache-Control") != "no-store" ||
			res.Header().Get("Content-Disposition") != `attachment; filename="`+wantName+`"` || int64(len(body)) != int64(done["size"].(float64)) {
			t.Fatalf("%s file: %d %v, %d bytes", c.kind, res.Code, res.Header(), len(body))
		}
		if c.kind == export.KindDatabase {
			db := openDB(t, body)
			if v := scalar(t, db, "PRAGMA user_version"); v != 3110000 {
				t.Fatalf("user_version %d", v)
			}
			if n := scalar(t, db, "SELECT COUNT(*) FROM FeedItems"); n == 0 {
				t.Fatal("no items")
			}
		} else if !bytes.HasPrefix(body, []byte(`<?xml version="1.0" encoding="UTF-8" standalone="no"?>`)) || !bytes.Contains(body, []byte("xmlUrl=")) {
			t.Fatalf("OPML %q", body)
		}
	}
	// The files are the data directory's own.
	fi, err := os.Stat(filepath.Join(x.dir, "exports"))
	if err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("exports folder: %v %v", fi.Mode(), err)
	}
	for _, name := range x.exportFiles() {
		if fi, err := os.Stat(filepath.Join(x.dir, "exports", name)); err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("%s: %v %v", name, fi.Mode(), err)
		}
	}
	// Bad requests.
	x.do(http.MethodPost, "/v1/export", map[string]any{"kind": "html"}, x.web).expect(http.StatusBadRequest, "invalid_request")
	x.do(http.MethodPost, "/v1/export", exportBody("opml", 841), x.web).expect(http.StatusBadRequest, "invalid_request")
	x.do(http.MethodPost, "/v1/export", exportBody("opml", -841), x.web).expect(http.StatusBadRequest, "invalid_request")
	x.do(http.MethodPost, "/v1/export", rawBody(`{"kind":"opml","utc_offset_minutes":1.5}`), x.web).expect(http.StatusBadRequest, "invalid_request")
	x.do(http.MethodPost, "/v1/export", rawBody(`{"kind":"opml","extra":1}`), x.web).expect(http.StatusBadRequest, "invalid_request")
	x.do(http.MethodGet, "/v1/export/"+newID()+"?x=1", nil, x.web).expect(http.StatusBadRequest, "invalid_request")
	// Absent, the offset is UTC.
	st := exportOf(x.do(http.MethodPost, "/v1/export", map[string]any{"kind": "opml"}, x.web).must(http.StatusOK))
	if st["utc_offset_minutes"] != float64(0) {
		t.Fatalf("absent offset: %v", st)
	}
	x.wait(x.web, st["export_id"].(string))
}

// Who may export: a web session bound to the account's web installation,
// with our Origin on the POST; nothing reaches another account's export.
func TestExportAuthorization(t *testing.T) {
	x := newExportEnv(t)
	x.importInto(x.account, "emulator-parity-library.db")
	id := exportID(x.start(x.web, "opml", 0).must(http.StatusOK))
	x.wait(x.web, id)
	paths := []string{"/v1/export/" + id, "/v1/export/" + id + "/file"}

	// A device token.
	tok := x.token("owner", "correct horse battery", newID(), newID())
	x.do(http.MethodPost, "/v1/export", exportBody("opml", 0), bearer(tok)).expect(http.StatusUnauthorized, "unauthorized")
	for _, p := range paths {
		x.do(http.MethodGet, p, nil, bearer(tok)).expect(http.StatusUnauthorized, "unauthorized")
	}
	// A web session not bound to a web installation.
	unbound := x.env.session("owner", "correct horse battery")
	x.do(http.MethodPost, "/v1/export", exportBody("opml", 0), browser(unbound)).expect(http.StatusForbidden, "forbidden")
	for _, p := range paths {
		x.do(http.MethodGet, p, nil, browser(unbound)).expect(http.StatusForbidden, "forbidden")
	}
	// Origin: another one, or none on the POST.
	x.do(http.MethodPost, "/v1/export", exportBody("opml", 0), x.web, withOrigin("http://evil.example")).expect(http.StatusForbidden, "forbidden")
	x.do(http.MethodPost, "/v1/export", exportBody("opml", 0), cookieOnly(x.session)).expect(http.StatusForbidden, "forbidden")
	x.do(http.MethodPost, "/v1/export", exportBody("opml", 0), x.web, ctype("text/plain")).expect(http.StatusUnsupportedMediaType, "unsupported_media_type")
	// Another account, an administrator's included: 404, as an unknown ID.
	other := x.createAccount(x.session, "listener", "listener-password", true)
	otherSession := x.env.session("listener", "listener-password")
	x.registerWeb(otherSession, newID(), newID()).must(http.StatusOK)
	for _, p := range paths {
		x.do(http.MethodGet, p, nil, browser(otherSession)).expect(http.StatusNotFound, "not_found")
		x.do(http.MethodGet, strings.Replace(p, id, newID(), 1), nil, x.web).expect(http.StatusNotFound, "not_found")
	}
	otherID := exportID(x.start(browser(otherSession), "opml", 0).must(http.StatusOK))
	x.wait(browser(otherSession), otherID)
	x.do(http.MethodGet, "/v1/export/"+otherID, nil, x.web).expect(http.StatusNotFound, "not_found")
	x.do(http.MethodGet, "/v1/export/"+otherID+"/file", nil, x.web).expect(http.StatusNotFound, "not_found")
	// A disabled account.
	x.setState(x.session, other, "disabled").must(http.StatusOK)
	x.do(http.MethodPost, "/v1/export", exportBody("opml", 0), browser(otherSession)).refused()
	x.do(http.MethodGet, "/v1/export/"+otherID+"/file", nil, browser(otherSession)).refused()
	for _, r := range []*response{x.do(http.MethodPost, "/v1/export", exportBody("opml", 0), browser(otherSession)),
		x.do(http.MethodGet, "/v1/export/"+otherID, nil, browser(otherSession))} {
		if r.status != http.StatusForbidden && r.status != http.StatusUnauthorized {
			t.Fatalf("a disabled account's export: %d %s", r.status, r.raw)
		}
	}
	// The owner's own still works.
	if res := x.file(x.web, id); res.Code != http.StatusOK {
		t.Fatalf("own file: %d", res.Code)
	}
}

// The same request with no commit since the building job's snapshot shares
// it; another kind or offset, or a job whose snapshot head is not recorded
// yet, answers export_busy naming the building job.
func TestExportReuseAndBusy(t *testing.T) {
	x := newExportEnv(t)
	x.importInto(x.account, "emulator-parity-library.db")
	after, before := newBuildGate(t).arm(), newBuildGate(t)
	x.jobs.HookForTesting(export.JobHooks{AfterSnapshot: after.hook, BeforeSnapshot: before.hook})
	a := exportID(x.start(x.web, "android_db", 60).must(http.StatusOK))
	if after.wait(t) != a {
		t.Fatal("another build")
	}
	if again := exportID(x.start(x.web, "android_db", 60).must(http.StatusOK)); again != a {
		t.Fatalf("the same request started %s, not %s", again, a)
	}
	for _, b := range []map[string]any{exportBody("opml", 60), exportBody("android_db", 0)} {
		busy := x.do(http.MethodPost, "/v1/export", b, x.web).expect(http.StatusConflict, "export_busy")
		if exportID(busy) != a || exportOf(busy)["status"] != "building" || busy.retryAfter() < 1 {
			t.Fatalf("busy: %s", busy.raw)
		}
	}
	after.open()
	x.wait(x.web, a)

	// Held before its snapshot head is recorded: not shared.
	before.arm()
	b := exportID(x.start(x.web, "android_db", 60).must(http.StatusOK))
	before.wait(t)
	busy := x.start(x.web, "android_db", 60).expect(http.StatusConflict, "export_busy")
	if exportID(busy) != b {
		t.Fatalf("busy names %s, not %s", exportID(busy), b)
	}
	before.open()
	if st := x.wait(x.web, b); st["status"] != "ready" {
		t.Fatalf("%v", st)
	}
}

// pusher is a phone of the account making real changes over HTTP.
func (x *exportEnv) pusher() *commitRun {
	s := &commitRun{readEnv: x.readEnv, t: x.t, r: mrand.New(mrand.NewPCG(1, 2)), bins: map[string]int{}, outcomes: map[string]int{},
		applied: map[string]int{}}
	s.p = x.readPhone()
	s.ref = s.snapshotRef()
	return s
}

// The held-open snapshot: tab A's build holds its snapshot; tab B's queue
// and position changes are acknowledged after it; B's request for the same
// file is busy (A's snapshot does not hold B's changes), and once A has
// published B's own request builds a file that holds them both.
func TestExportHeldOpenSnapshot(t *testing.T) {
	x := newExportEnv(t)
	x.importInto(x.account, "emulator-parity-library.db")
	tabB := x.env.session("owner", "correct horse battery")
	x.registerWeb(tabB, newID(), newID()).must(http.StatusOK)
	s := x.pusher()

	g := newBuildGate(t).arm()
	x.jobs.HookForTesting(export.JobHooks{AfterSnapshot: g.hook})
	a := exportID(x.start(x.web, "android_db", 0).must(http.StatusOK))
	g.wait(t)
	// B's changes, acknowledged: an episode queued, another's position.
	queued := s.episode(func(e *reference.Episode) bool { return !e.Queued })
	k, pid := newQueueKey(t, s.lastQueueKey())
	re := s.epRef(queued)
	if s.push(s.fact("queue.add", target(re), map[string]any{"members": []any{map[string]any{"episode": re, "key": k, "position_id": pid}},
		"place": map[string]any{"kind": "end"}})) != "applied" {
		t.Fatal("queue.add not applied")
	}
	const position = 4_321_000
	moved := s.episode(func(e *reference.Episode) bool { return e.HasMedia && e.Position != position && e.ID != queued.ID })
	if !s.pushEpisode("episode.restore_state", moved, map[string]any{"play_state": "unplayed", "position": int64(position)}) {
		t.Fatal("position not applied")
	}
	busy := x.start(browser(tabB), "android_db", 0).expect(http.StatusConflict, "export_busy")
	if exportID(busy) != a {
		t.Fatalf("busy names %s, not %s", exportID(busy), a)
	}
	g.open()
	if st := x.wait(browser(tabB), a); st["status"] != "ready" {
		t.Fatalf("A: %v", st)
	}
	// Tab A downloads its file (B's, of the same kind, replaces it).
	fileA := x.file(x.web, a)
	b := exportID(x.start(browser(tabB), "android_db", 0).must(http.StatusOK))
	if b == a {
		t.Fatal("B was given A's job")
	}
	if st := x.wait(browser(tabB), b); st["status"] != "ready" {
		t.Fatalf("B: %v", st)
	}
	fileB := x.file(browser(tabB), b)
	if fileA.Code != http.StatusOK || fileB.Code != http.StatusOK {
		t.Fatalf("files: %d %d", fileA.Code, fileB.Code)
	}
	holds := func(data []byte) (queue int64, atPosition bool) {
		db := openDB(t, data)
		return scalar(t, db, "SELECT COUNT(*) FROM Queue"), scalar(t, db, "SELECT COUNT(*) FROM FeedMedia WHERE position = ?", position) > 0
	}
	queueA, posA := holds(fileA.Body.Bytes())
	queueB, posB := holds(fileB.Body.Bytes())
	if posA || !posB || queueB != queueA+1 {
		t.Fatalf("A's file: queue %d, position %v; B's: queue %d, position %v", queueA, posA, queueB, posB)
	}
	if queueA != int64(len(s.ref.Queue)) {
		t.Fatalf("A's queue %d, the library's before B's changes %d", queueA, len(s.ref.Queue))
	}
}

// A restore transition between A's snapshot and B's request: A is fenced
// (no file, its job gone), and B's request starts a new job.
func TestExportRestoreBetweenSnapshotAndRequest(t *testing.T) {
	x := newExportEnv(t)
	x.importInto(x.account, "emulator-parity-library.db")
	g := newBuildGate(t).arm()
	x.jobs.HookForTesting(export.JobHooks{AfterSnapshot: g.hook})
	a := exportID(x.start(x.web, "android_db", 0).must(http.StatusOK))
	g.wait(t)
	if err := x.store.Write(context.Background(), func(w *storage.WriteTx) error { return w.RestoreTransition("a test") }); err != nil {
		t.Fatal(err)
	}
	// Every session went with the transition: the browser signs in again.
	session := x.env.session("owner", "correct horse battery")
	x.registerWeb(session, newID(), newID()).must(http.StatusOK)
	web := browser(session)
	b := exportID(x.start(web, "android_db", 0).must(http.StatusOK))
	if b == a {
		t.Fatal("the request after a restore shares the old timeline's build")
	}
	g.open()
	if st := x.wait(web, b); st["status"] != "ready" {
		t.Fatalf("B: %v", st)
	}
	x.do(http.MethodGet, "/v1/export/"+a, nil, web).expect(http.StatusNotFound, "not_found")
	x.do(http.MethodGet, "/v1/export/"+a+"/file", nil, web).expect(http.StatusNotFound, "not_found")
	x.waitFiles(t, []string{b + ".db"})
}

// waitFiles waits until the exports folder holds exactly these files (a
// fenced build removes its own once it ends).
func (x *exportEnv) waitFiles(t *testing.T, want []string) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		got := x.exportFiles()
		slices.Sort(got)
		slices.Sort(want)
		if slices.Equal(got, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("exports folder %v, want %v", got, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Fencing: a build held at its publication point while a restore
// transition, or the account's deletion, runs and cleans up publishes
// nothing and leaves no file once released; ready files go too.
func TestExportFencing(t *testing.T) {
	for _, c := range []string{"restore transition", "account deletion"} {
		t.Run(c, func(t *testing.T) {
			x := newExportEnv(t)
			listener := x.createAccount(x.session, "listener", "listener-password", false)
			x.importInto(listener, "emulator-parity-library.db")
			session := x.env.session("listener", "listener-password")
			x.registerWeb(session, newID(), newID()).must(http.StatusOK)
			web := browser(session)
			ready := exportID(x.start(web, "opml", 0).must(http.StatusOK))
			x.wait(web, ready)
			g := newBuildGate(t).arm()
			x.jobs.HookForTesting(export.JobHooks{BeforePublish: g.hook})
			held := exportID(x.start(web, "android_db", 0).must(http.StatusOK))
			g.wait(t)
			// A download opened before the cleanup finishes.
			open, _, err := x.jobs.OpenFile(listener, ready)
			if err != nil {
				t.Fatal(err)
			}
			want, _ := io.ReadAll(open)
			open.Close()
			open, _, err = x.jobs.OpenFile(listener, ready)
			if err != nil {
				t.Fatal(err)
			}
			defer open.Close()
			if c == "restore transition" {
				if err := x.store.Write(context.Background(), func(w *storage.WriteTx) error { return w.RestoreTransition("a test") }); err != nil {
					t.Fatal(err)
				}
			} else {
				x.adminDo(x.session, http.MethodPost, "/v1/admin/accounts/"+listener+"/delete", map[string]any{"confirm_username": "listener"}).
					must(http.StatusOK)
			}
			if files := x.exportFiles(); slices.Contains(files, ready+".opml") {
				t.Fatalf("the ready file is still there: %v", files)
			}
			g.open()
			x.waitFiles(t, nil)
			for _, id := range []string{ready, held} {
				if _, err := x.jobs.Get(listener, id); !errors.Is(err, export.ErrNotFound) {
					t.Fatalf("%s: %v", id, err)
				}
			}
			if got, _ := io.ReadAll(open); !bytes.Equal(got, want) || len(want) == 0 {
				t.Fatalf("the open download got %d of %d bytes", len(got), len(want))
			}
			if !strings.Contains(x.logs.String(), "outcome=fenced") {
				t.Fatalf("log: %s", x.logs.String())
			}
		})
	}
}

// Two builds hold both slots. A third export is busy, but a push to
// an account being exported must commit while both snapshots are open.
func TestExportTwoBuildsServerWide(t *testing.T) {
	x := newExportEnv(t)
	var webs []opt
	for i := range 3 {
		name := fmt.Sprintf("listener%d", i)
		x.createAccount(x.session, name, name+"-password", false)
		session := x.env.session(name, name+"-password")
		x.registerWeb(session, newID(), newID()).must(http.StatusOK)
		webs = append(webs, browser(session))
	}
	p := x.phoneOf("listener0", "listener0-password")
	g1, g2 := newBuildGate(t).arm(), newBuildGate(t)
	x.jobs.HookForTesting(export.JobHooks{AfterSnapshot: func(id string) { g1.hook(id); g2.hook(id) }})
	first := exportID(x.start(webs[0], "opml", 0).must(http.StatusOK))
	g1.wait(t)
	g2.arm()
	second := exportID(x.start(webs[1], "opml", 0).must(http.StatusOK))
	g2.wait(t)
	if st := p.statuses(p.push(op{seq: p.acked + 1, fact: p.noteFact("a save")})); len(st) != 1 || st[0] != "accepted" {
		t.Fatalf("push while both builds hold their snapshots: %v", st)
	}
	busy := x.start(webs[2], "opml", 0).expect(http.StatusServiceUnavailable, "server_busy")
	if busy.retryAfter() < 1 {
		t.Fatalf("%s", busy.raw)
	}
	g1.open()
	x.wait(webs[0], first)
	third := exportID(x.start(webs[2], "opml", 0).must(http.StatusOK))
	g2.open()
	x.wait(webs[1], second)
	if st := x.wait(webs[2], third); st["status"] != "ready" {
		t.Fatalf("%v", st)
	}
}

// Too little free space fails the job with insufficient_space, before it
// writes anything; unknown free space too.
func TestExportInsufficientSpace(t *testing.T) {
	x := newExportEnv(t)
	x.importInto(x.account, "emulator-parity-library.db")
	for _, free := range []int64{1 << 20, -1} {
		x.free.Store(free)
		st := x.wait(x.web, exportID(x.start(x.web, "android_db", 0).must(http.StatusOK)))
		if st["status"] != "failed" || st["reason"] != "insufficient_space" || st["message"] == "" || st["size"] != nil {
			t.Fatalf("free %d: %v", free, st)
		}
		if r := x.do(http.MethodGet, "/v1/export/"+st["export_id"].(string)+"/file", nil, x.web).expect(http.StatusNotFound, "not_found"); r.str("message") != "This export has no file to download." {
			t.Fatalf("a failed export's file: %s", r.raw)
		}
		x.waitFiles(t, nil)
	}
	x.free.Store(1 << 50)
	if st := x.wait(x.web, exportID(x.start(x.web, "android_db", 0).must(http.StatusOK))); st["status"] != "ready" {
		t.Fatalf("%v", st)
	}
}

// Credentials that do not unseal fail a database export (it would break
// that subscription on restore) but not OPML, which carries none.
func TestExportUnsealingFailure(t *testing.T) {
	x := newExportEnv(t)
	x.importInto(x.account, "archived-credentials-library.db")
	ok := x.wait(x.web, exportID(x.start(x.web, "android_db", 0).must(http.StatusOK)))
	if ok["status"] != "ready" {
		t.Fatalf("%v", ok)
	}
	db := openDB(t, x.file(x.web, ok["export_id"].(string)).Body.Bytes())
	if scalar(t, db, "SELECT COUNT(*) FROM Feeds WHERE password IS NOT NULL") == 0 {
		t.Fatal("the backup carries no credentials")
	}
	x.sealFail.Store(true)
	st := x.wait(x.web, exportID(x.start(x.web, "android_db", 0).must(http.StatusOK)))
	if st["status"] != "failed" || st["reason"] != "credentials_unavailable" || st["message"] == "" {
		t.Fatalf("%v", st)
	}
	if st := x.wait(x.web, exportID(x.start(x.web, "opml", 0).must(http.StatusOK))); st["status"] != "ready" {
		t.Fatalf("OPML: %v", st)
	}
	// The earlier ready database file is still the account's.
	if res := x.file(x.web, ok["export_id"].(string)); res.Code != http.StatusOK {
		t.Fatalf("%d", res.Code)
	}
}

// A start removes every file in the exports folder: a restart forgets every
// export.
func TestExportRestartCleanup(t *testing.T) {
	x := newExportEnv(t)
	x.importInto(x.account, "emulator-parity-library.db")
	id := exportID(x.start(x.web, "opml", 0).must(http.StatusOK))
	x.wait(x.web, id)
	stray := filepath.Join(x.dir, "exports", newID()+".tmp")
	if err := os.WriteFile(stray, []byte("left by a crash"), 0o600); err != nil {
		t.Fatal(err)
	}
	if len(x.exportFiles()) != 2 {
		t.Fatalf("%v", x.exportFiles())
	}
	x.jobs.Stop()
	if r := x.start(x.web, "opml", 0).expect(http.StatusServiceUnavailable, "server_busy"); r.retryAfter() < 1 ||
		r.str("message") != "The server is shutting down. Try again once it is back." {
		t.Fatalf("while stopped: %s", r.raw)
	}
	if err := x.jobs.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if files := x.exportFiles(); len(files) != 0 {
		t.Fatalf("after a start: %v", files)
	}
	x.do(http.MethodGet, "/v1/export/"+id, nil, x.web).expect(http.StatusNotFound, "not_found")
	x.do(http.MethodGet, "/v1/export/"+id+"/file", nil, x.web).expect(http.StatusNotFound, "not_found")
}

// blockingWriter holds a download at its first body write until released.
type blockingWriter struct {
	h       http.Header
	code    int
	buf     bytes.Buffer
	first   sync.Once
	reached chan struct{}
	release chan struct{}
}

func (w *blockingWriter) Header() http.Header  { return w.h }
func (w *blockingWriter) WriteHeader(code int) { w.code = code }
func (w *blockingWriter) Write(p []byte) (int, error) {
	w.first.Do(func() {
		close(w.reached)
		<-w.release
	})
	return w.buf.Write(p)
}

// Expiry: absolute, an hour after the file became ready (a read at 59
// minutes does not extend it); a download opened before it finishes after
// it; any later request, a Range resume included, is 410. Range resumes
// before it.
func TestExportExpiryAndRange(t *testing.T) {
	x := newExportEnv(t)
	x.importInto(x.account, "emulator-parity-library.db")
	id := exportID(x.start(x.web, "android_db", 0).must(http.StatusOK))
	st := x.wait(x.web, id)
	full := x.file(x.web, id).Body.Bytes()
	if len(full) < 64<<10 {
		t.Fatalf("the file has only %d bytes: too small to be read after its first write", len(full))
	}
	// Range resume.
	part := x.file(x.web, id, hdr("Range", "bytes=1000-"))
	if part.Code != http.StatusPartialContent || !bytes.Equal(part.Body.Bytes(), full[1000:]) {
		t.Fatalf("range: %d, %d bytes", part.Code, part.Body.Len())
	}
	resumed := x.file(x.web, id, hdr("Range", "bytes=1000-"), hdr("If-Range", `"`+id+`"`))
	if resumed.Code != http.StatusPartialContent || !bytes.Equal(resumed.Body.Bytes(), full[1000:]) {
		t.Fatalf("If-Range resume: %d", resumed.Code)
	}
	// Another file's validator: the whole file, never a part of this one
	// spliced onto another's.
	whole := x.file(x.web, id, hdr("Range", "bytes=1000-"), hdr("If-Range", `"`+newID()+`"`))
	if whole.Code != http.StatusOK || !bytes.Equal(whole.Body.Bytes(), full) {
		t.Fatalf("If-Range of another file: %d, %d bytes", whole.Code, whole.Body.Len())
	}
	// A read at 59 minutes does not renew it.
	x.clock.Advance(59 * time.Minute)
	if res := x.file(x.web, id, hdr("Range", "bytes=0-99")); res.Code != http.StatusPartialContent {
		t.Fatalf("at 59 minutes: %d", res.Code)
	}
	// A download opened before the hour, held at its first write.
	w := &blockingWriter{h: http.Header{}, reached: make(chan struct{}), release: make(chan struct{})}
	req := httptest.NewRequest(http.MethodGet, testOrigin+"/v1/export/"+id+"/file", nil)
	req.RemoteAddr = loopbackPeer
	x.web(req)
	served := make(chan struct{})
	go func() {
		defer close(served)
		x.srv.ServeHTTP(w, req)
	}()
	<-w.reached
	x.clock.Advance(time.Minute)
	expired := x.do(http.MethodGet, "/v1/export/"+id, nil, x.web).must(http.StatusOK)
	if exportOf(expired)["expires_at"] != st["expires_at"] {
		t.Fatalf("expiry moved: %v → %v", st["expires_at"], exportOf(expired)["expires_at"])
	}
	x.waitFiles(t, nil)
	x.do(http.MethodGet, "/v1/export/"+id+"/file", nil, x.web).expect(http.StatusGone, "export_expired")
	x.do(http.MethodGet, "/v1/export/"+id+"/file", nil, x.web, hdr("Range", "bytes=1000-")).expect(http.StatusGone, "export_expired")
	close(w.release)
	<-served
	if w.code != http.StatusOK || !bytes.Equal(w.buf.Bytes(), full) {
		t.Fatalf("the download opened before expiry: %d, %d of %d bytes", w.code, w.buf.Len(), len(full))
	}
}

// A newer ready file of the same kind replaces the older at its
// publication; the other kind's stays.
func TestExportReplacement(t *testing.T) {
	x := newExportEnv(t)
	x.importInto(x.account, "emulator-parity-library.db")
	opml := exportID(x.start(x.web, "opml", 0).must(http.StatusOK))
	x.wait(x.web, opml)
	first := exportID(x.start(x.web, "android_db", 0).must(http.StatusOK))
	x.wait(x.web, first)
	second := exportID(x.start(x.web, "android_db", 0).must(http.StatusOK))
	x.wait(x.web, second)
	x.do(http.MethodGet, "/v1/export/"+first+"/file", nil, x.web).expect(http.StatusGone, "export_expired")
	for _, id := range []string{second, opml} {
		if res := x.file(x.web, id); res.Code != http.StatusOK {
			t.Fatalf("%s: %d", id, res.Code)
		}
	}
	x.waitFiles(t, []string{second + ".db", opml + ".opml"})
}

// The job's log line carries counts and its outcome, never a title, an
// address or a credential.
func TestExportLogScrubbing(t *testing.T) {
	x := newExportEnv(t)
	x.importInto(x.account, "archived-credentials-library.db")
	id := exportID(x.start(x.web, "android_db", 0).must(http.StatusOK))
	x.wait(x.web, id)
	opml := exportID(x.start(x.web, "opml", 0).must(http.StatusOK))
	x.wait(x.web, opml)
	x.sealFail.Store(true)
	x.wait(x.web, exportID(x.start(x.web, "android_db", 0).must(http.StatusOK)))
	db := openDB(t, x.file(x.web, id).Body.Bytes())
	var known []string
	for _, q := range []string{"SELECT title FROM Feeds", "SELECT download_url FROM Feeds", "SELECT username FROM Feeds",
		"SELECT password FROM Feeds", "SELECT title FROM FeedItems", "SELECT download_url FROM FeedMedia"} {
		rows, err := db.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var v sql.NullString
			rows.Scan(&v)
			if v.Valid && len(v.String) >= 4 {
				known = append(known, v.String)
			}
		}
		rows.Close()
	}
	if len(known) < 5 {
		t.Fatalf("only %d known values", len(known))
	}
	logs := x.logs.String()
	if strings.Count(logs, "library export") != 3 || !strings.Contains(logs, "account="+x.account) || !strings.Contains(logs, "kind=android_db") ||
		!strings.Contains(logs, "reason=credentials_unavailable") {
		t.Fatalf("log: %s", logs)
	}
	// The OPML line counts the podcasts the file lists.
	outlines := bytes.Count(x.file(x.web, opml).Body.Bytes(), []byte("<outline "))
	if outlines == 0 {
		t.Fatal("the OPML lists no podcast")
	}
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, "kind=opml") && !strings.Contains(line, fmt.Sprintf(" podcasts=%d ", outlines)) {
			t.Fatalf("the OPML line does not count its %d podcasts: %s", outlines, line)
		}
	}
	for _, v := range known {
		if strings.Contains(logs, v) {
			t.Fatalf("the log holds %q:\n%s", v, logs)
		}
	}
}

// deadlineWriter records the write deadlines a download sets around its
// writes.
type deadlineWriter struct {
	h                 http.Header
	code              int
	body              bytes.Buffer
	renewed           bool // a deadline was set since the last write
	writes, unrenewed int
	short             time.Duration // the shortest deadline set, from when it was set
}

func (w *deadlineWriter) Header() http.Header  { return w.h }
func (w *deadlineWriter) WriteHeader(code int) { w.code = code }
func (w *deadlineWriter) SetWriteDeadline(d time.Time) error {
	w.renewed = true
	if left := time.Until(d); w.short == 0 || left < w.short {
		w.short = left
	}
	return nil
}
func (w *deadlineWriter) Write(p []byte) (int, error) {
	w.writes++
	if !w.renewed {
		w.unrenewed++
	}
	w.renewed = false
	return w.body.Write(p)
}

// A download renews its write deadline before each write, so a slow but
// moving download is never cut, however long the whole file takes.
func TestExportDownloadRenewsItsWriteDeadline(t *testing.T) {
	x := newExportEnv(t)
	x.importInto(x.account, "emulator-parity-library.db")
	id := exportID(x.start(x.web, "android_db", 0).must(http.StatusOK))
	x.wait(x.web, id)
	full := x.file(x.web, id).Body.Bytes()
	w := &deadlineWriter{h: http.Header{}}
	req := httptest.NewRequest(http.MethodGet, testOrigin+"/v1/export/"+id+"/file", nil)
	req.RemoteAddr = loopbackPeer
	x.web(req)
	x.srv.ServeHTTP(w, req)
	if w.code != http.StatusOK || !bytes.Equal(w.body.Bytes(), full) {
		t.Fatalf("%d, %d of %d bytes", w.code, w.body.Len(), len(full))
	}
	if w.writes < 2 || w.unrenewed != 0 || w.short < time.Minute {
		t.Fatalf("%d writes, %d without a new deadline; the shortest deadline %v", w.writes, w.unrenewed, w.short)
	}
}

// An expired, replaced or failed export answers its status for an hour
// after it ended, then is forgotten (404); each refusal says what happened.
func TestExportForgottenAfterAnHour(t *testing.T) {
	x := newExportEnv(t)
	x.importInto(x.account, "emulator-parity-library.db")
	status := func(id string) *response { return x.do(http.MethodGet, "/v1/export/"+id, nil, x.web) }
	fileOf := func(id string) *response { return x.do(http.MethodGet, "/v1/export/"+id+"/file", nil, x.web) }
	const gone = "This export no longer exists. Export again."
	opml := exportID(x.start(x.web, "opml", 0).must(http.StatusOK))
	x.wait(x.web, opml)
	x.free.Store(1 << 20)
	failed := exportID(x.start(x.web, "android_db", 0).must(http.StatusOK))
	if st := x.wait(x.web, failed); st["status"] != "failed" {
		t.Fatalf("%v", st)
	}
	x.free.Store(1 << 50)
	replaced := exportID(x.start(x.web, "android_db", 0).must(http.StatusOK))
	x.wait(x.web, replaced)
	newer := exportID(x.start(x.web, "android_db", 0).must(http.StatusOK))
	x.wait(x.web, newer)
	if r := fileOf(replaced).expect(http.StatusGone, "export_expired"); r.str("message") != "A newer export replaced this one. Export again." {
		t.Fatalf("replaced: %s", r.raw)
	}

	x.clock.Advance(59 * time.Minute)
	for _, id := range []string{failed, replaced} {
		status(id).must(http.StatusOK)
	}
	if res := x.file(x.web, opml); res.Code != http.StatusOK {
		t.Fatalf("the OPML file at 59 minutes: %d", res.Code)
	}
	x.clock.Advance(time.Minute)
	for _, id := range []string{failed, replaced} {
		if r := status(id).expect(http.StatusNotFound, "not_found"); r.str("message") != gone {
			t.Fatalf("forgotten: %s", r.raw)
		}
		if r := fileOf(id).expect(http.StatusNotFound, "not_found"); r.str("message") != gone {
			t.Fatalf("forgotten file: %s", r.raw)
		}
	}
	// The OPML file expired now: its status stays an hour more.
	if exportOf(status(opml).must(http.StatusOK))["status"] != "ready" {
		t.Fatal("expired status")
	}
	if r := fileOf(opml).expect(http.StatusGone, "export_expired"); r.str("message") != "This export has expired. Export again." {
		t.Fatalf("expired: %s", r.raw)
	}
	x.clock.Advance(59 * time.Minute)
	status(opml).must(http.StatusOK)
	x.clock.Advance(time.Minute)
	if r := status(opml).expect(http.StatusNotFound, "not_found"); r.str("message") != gone {
		t.Fatalf("forgotten: %s", r.raw)
	}
}

// Builds never slow or block sync: pushes over HTTP while two database
// exports build at once (two accounts' generated libraries) take about what
// they take without them, and none waits for a build.
func TestExportBuildsDoNotSlowPushes(t *testing.T) {
	t.Setenv("TMPDIR", "") // Measure pushes on the drive.
	ctx := context.Background()
	x := newExportEnv(t)
	// The test measures pushes, not the read model's per-commit check.
	viewstest.Skip(x.store)
	listener := x.createAccount(x.session, "listener", "listener-password", false)
	session := x.env.session("listener", "listener-password")
	x.registerWeb(session, newID(), newID()).must(http.StatusOK)
	webs := []opt{x.web, browser(session)}
	p := x.phoneOf("owner", "correct horse battery")
	podcasts := make([]int, 60)
	for i := range podcasts {
		podcasts[i] = 250
	}
	for i, a := range []string{x.account, listener} {
		lib, err := viewstest.Generate(ctx, x.store, a, viewstest.Spec{Seed: uint64(i + 1), Podcasts: podcasts, Queue: 100,
			Now: viewstest.FixedNow, Months: 36, Prefix: fmt.Sprintf("load%d", i)})
		if err != nil {
			t.Fatal(err)
		}
		// The generator names credentials without storing their secrets,
		// and its statistics units are not the fold's (some were played
		// after their episode): neither is what this test measures.
		if err := x.store.Write(ctx, func(w *storage.WriteTx) error {
			if err := w.SuspendViewCapture(a); err != nil {
				return err
			}
			for i, p := range lib.Podcasts {
				if _, err := w.Account(a).DeleteRecord("podcast", p, "credentials"); err != nil {
					return err
				}
				for _, e := range lib.Episodes[i] {
					if _, err := w.Account(a).DeleteRecord("episode", e, "statistics_units"); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	push := func() time.Duration {
		// Give successive saves successive times. A frozen server clock
		// clamps every save to the same millisecond, so random operation
		// IDs insert saves into old gaps and time causal rank respacing.
		x.clock.Advance(time.Millisecond)
		began := time.Now()
		fact := p.noteFact("a save")
		fact["client_time"] = x.clock.Now().UnixMilli()
		if st := p.statuses(p.push(op{seq: p.acked + 1, fact: fact})); len(st) != 1 || st[0] != "accepted" {
			t.Fatalf("push: %v", st)
		}
		return time.Since(began)
	}
	quantile := func(d []time.Duration, q float64) time.Duration {
		s := slices.Clone(d)
		slices.Sort(s)
		return s[min(len(s)-1, int(float64(len(s))*q))]
	}
	var baseline []time.Duration
	for range 300 {
		baseline = append(baseline, push())
	}
	building := func(ids []string) bool {
		for i, id := range ids {
			st, err := x.jobs.Get([]string{x.account, listener}[i], id)
			if err != nil {
				t.Fatal(err)
			}
			if st.Status == export.StatusBuilding {
				return true
			}
		}
		return false
	}
	// Rounds of two simultaneous builds, until enough pushes ran during
	// them for the tail to be the builds', not the machine's: a stall of a
	// shared machine's disk, with no build running, slows about ten pushes
	// in a row, a few times a minute. The 95th percentile of 500 pushes is
	// the 25th worst, beyond two such stalls.
	const enough, maxRounds = 500, 40
	var during []time.Duration
	var took time.Duration
	rounds := 0
	for ; len(during) < enough; rounds++ {
		if rounds == maxRounds {
			t.Fatalf("only %d pushes during %d rounds of builds (%v): the libraries are too small to measure", len(during), rounds, took)
		}
		began := time.Now()
		var ids []string
		for _, w := range webs {
			ids = append(ids, exportID(x.start(w, "android_db", 0).must(http.StatusOK)))
		}
		var these []time.Duration
		for building(ids) {
			these = append(these, push())
		}
		roundTook := time.Since(began)
		for i, id := range ids {
			if st := x.wait(webs[i], id); st["status"] != "ready" {
				t.Fatalf("%v", st)
			}
		}
		// No push waits for a build.
		if len(these) > 0 {
			if worst := quantile(these, 1); worst > 2*time.Second || worst > roundTook/2 {
				t.Errorf("a push waited %v during builds of %v", worst, roundTook)
			}
		}
		during = append(during, these...)
		took += roundTook
	}
	t.Logf("%d rounds of two builds in %v; pushes: baseline median %v p95 %v p99 %v; during the builds %d, median %v p95 %v p99 %v max %v",
		rounds, took.Round(time.Millisecond), quantile(baseline, 0.5), quantile(baseline, 0.95), quantile(baseline, 0.99), len(during),
		quantile(during, 0.5), quantile(during, 0.95), quantile(during, 0.99), quantile(during, 1))
	bound := 3*quantile(baseline, 0.95) + 100*time.Millisecond
	over := 0
	for _, d := range during {
		if d > bound {
			over++
		}
	}
	t.Logf("pushes during the builds over %v: %d", bound, over)
	if p95 := quantile(during, 0.95); p95 > bound {
		t.Errorf("pushes during the builds: p95 %v, over %v", p95, bound)
	}
}
