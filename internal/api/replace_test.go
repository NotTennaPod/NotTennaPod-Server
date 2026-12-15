package api

// PROTOCOL §17.16 over HTTP: Replace library's fence, its pre-replace
// backup, its publication, and its undo by restoring that backup.

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/importer"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/ops"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/sealed"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

func init() {
	errorStatus["lineage_unknown"] = []int{409}
}

// replacement is a small library a replace imports: one podcast.
var replacement = []byte(`<?xml version="1.0"?><opml version="2.0"><body><outline type="rss" text="A" xmlUrl="https://example.com/a.xml"/></body></opml>`)

// replaceGate is the free space a replace's runner sees: the pre-replace
// backup's folder can be held (each check waits while held) or short of
// space.
type replaceGate struct {
	mu      sync.Mutex
	backups string
	held    chan struct{} // closed to release; nil: not held
	waiting chan struct{} // receives once a backup check waits
	short   bool
}

func (g *replaceGate) free(dir string) (int64, error) {
	g.mu.Lock()
	held, short, backup := g.held, g.short, dir == g.backups
	g.mu.Unlock()
	if !backup {
		return 1 << 40, nil
	}
	if short {
		return 1 << 20, nil
	}
	if held != nil {
		select {
		case g.waiting <- struct{}{}:
		default:
		}
		<-held
	}
	return 1 << 40, nil
}

func (g *replaceGate) hold() {
	g.mu.Lock()
	g.held, g.waiting = make(chan struct{}), make(chan struct{}, 1)
	g.mu.Unlock()
}

// release lets the held checks go on (also deferred, so a failing test
// never leaves the runner waiting).
func (g *replaceGate) release() {
	g.mu.Lock()
	if g.held != nil {
		close(g.held)
		g.held = nil
	}
	g.mu.Unlock()
}

// withReplace serves imports with a real runner whose free space the gate
// decides.
func withReplace(t *testing.T, g *replaceGate) func(*Config) {
	return func(c *Config) {
		box, err := sealed.LoadOrCreate(c.Store.Dir())
		if err != nil {
			t.Fatal(err)
		}
		reg := protocol.NewRegistry()
		ops.Register(reg)
		svc := &protocol.Service{Store: c.Store, Registry: reg, Box: box, Now: time.Now}
		g.backups = filepath.Join(c.Store.Dir(), "backups")
		r := &importer.Runner{Store: c.Store, Service: svc, Dir: filepath.Join(c.Store.Dir(), "imports"), FreeBytes: g.free,
			OpenStaging: importer.StagingOpener(c.Store)}
		if err := r.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(r.Stop)
		c.Imports = r
	}
}

// replaceOverHTTP reserves a replace of the session's account's library by
// data, uploads it and finishes it confirmed with username.
func (e *env) replaceOverHTTP(session, username string, data []byte) string {
	e.t.Helper()
	sum := sha256.Sum256(data)
	reserve := map[string]any{"kind": "opml", "fingerprint": hex.EncodeToString(sum[:]), "size": len(data), "file_name": "feeds.opml", "replace": true}
	r := e.do(http.MethodPost, "/v1/import", reserve, browser(session)).must(http.StatusCreated)
	if r.body["replace"] != true {
		e.t.Fatalf("the reservation is not a replace: %s", r.raw)
	}
	id := r.str("import_id")
	e.do(http.MethodPut, "/v1/import/"+id+"/chunks/0", map[string]any{"data": base64.StdEncoding.EncodeToString(data)}, browser(session)).
		must(http.StatusOK)
	e.do(http.MethodPost, "/v1/import/"+id+"/finish", map[string]any{"confirm": "not-" + username}, browser(session)).
		expect(http.StatusBadRequest, "invalid_request")
	e.do(http.MethodPost, "/v1/import/"+id+"/finish", map[string]any{"confirm": username}, browser(session)).must(http.StatusOK)
	return id
}

// importOf reads an import as the store holds it.
func (e *env) importOf(account, id string) storage.Import {
	e.t.Helper()
	var im storage.Import
	if err := e.store.Read(context.Background(), func(r *storage.ReadTx) error {
		var err error
		im, err = r.Account(account).Import(id)
		return err
	}); err != nil {
		e.t.Fatal(err)
	}
	return im
}

// settled waits for the import to be published or failed.
func (e *env) settled(account, id string) storage.Import {
	e.t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		im := e.importOf(account, id)
		if im.Status == "published" || im.Status == "failed" {
			return im
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("the import is still %s (%s)", im.Status, im.Phase)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (e *env) headOf(account string) storage.Head {
	e.t.Helper()
	var h storage.Head
	if err := e.store.Read(context.Background(), func(r *storage.ReadTx) error {
		var err error
		h, err = r.Account(account).Head()
		return err
	}); err != nil {
		e.t.Fatal(err)
	}
	return h
}

// A push that meets the fence answers 503 server_busy with retry_after and
// changes nothing; after publication the phone's next request is 401 and the
// change stays with the phone, in neither the new library nor the
// pre-replace backup. The replacing browser is signed out too (rebind).
func TestReplaceFenceHoldsPush(t *testing.T) {
	gate := &replaceGate{}
	e := newEnv(t, withSyncBox(t), withReplace(t, gate))
	admin, _ := e.setupAdmin("root", "root-password-1")
	account := e.createAccount(admin, "alice", "alice-password-1", false)
	alice := e.phoneOf("alice", "alice-password-1")
	before := alice.noteFact("before the replace")
	if got := alice.statuses(alice.push(op{seq: 1, fact: before})); !slices.Equal(got, []string{"accepted"}) {
		t.Fatalf("push: %v", got)
	}
	session := e.session("alice", "alice-password-1")
	e.registerWeb(session, newID(), newID()).must(http.StatusOK)
	pre := e.headOf(account)
	gate.hold()
	defer gate.release()
	id := e.replaceOverHTTP(session, "alice", replacement)
	<-gate.waiting
	held := alice.noteFact("held by the fence")
	r := alice.push(op{seq: 2, fact: held}).expect(http.StatusServiceUnavailable, "server_busy")
	if r.retryAfter() < 1 {
		t.Errorf("the fence's answer has no retry_after: %s", r.raw)
	}
	if h := e.headOf(account); h.Seq != pre.Seq || h.LogID != pre.LogID {
		t.Fatalf("the head moved behind the fence: %+v", h)
	}
	gate.release()
	im := e.settled(account, id)
	if im.Status != "published" {
		t.Fatalf("the replace: %+v", im)
	}
	alice.push(op{seq: 2, fact: held}).expect(http.StatusUnauthorized, "unauthorized")
	e.do(http.MethodGet, "/v1/import/"+id, nil, browser(session)).expect(http.StatusUnauthorized, "unauthorized")
	if n := e.count(`SELECT COUNT(*) FROM facts WHERE account_id = ? AND op_id IN (?, ?)`, account, before["op_id"], held["op_id"]); n != 0 {
		t.Fatalf("the new library holds %d of the earlier library's facts", n)
	}
	if libs := backupLibraries(t, e, im.PreBackup); !atHeadOf(libs[account], pre) {
		t.Fatalf("the pre-replace backup holds %+v, want H_pre %+v", libs[account], pre)
	}
}

// backupLibraries reads a backup folder's manifest entries by account.
func backupLibraries(t *testing.T, e *env, name string) map[string]storage.BackupLibrary {
	t.Helper()
	out := map[string]storage.BackupLibrary{}
	for _, m := range e.store.BackupManifests(context.Background(), filepath.Join(e.dir, "backups")) {
		if m.Kind != storage.BackupPreReplace {
			continue
		}
		for _, l := range m.Libraries {
			out[l.AccountID] = l
		}
	}
	if len(out) == 0 {
		t.Fatalf("no pre-replace backup %s", name)
	}
	return out
}

func atHeadOf(l storage.BackupLibrary, h storage.Head) bool {
	return l.LogID == h.LogID && l.Epoch == h.Epoch && l.HeadSeq == h.Seq && l.HeadDigest == hex.EncodeToString(h.Digest)
}

// While the pre-replace backup is taken, pushes from every device keep
// meeting the fence: the backup's head of the account is exactly H_pre,
// the head the fence recorded.
func TestReplaceBackupHeadEqualsHPre(t *testing.T) {
	gate := &replaceGate{}
	e := newEnv(t, withSyncBox(t), withReplace(t, gate))
	admin, _ := e.setupAdmin("root", "root-password-1")
	account := e.createAccount(admin, "alice", "alice-password-1", false)
	phones := []*phone{e.phoneOf("alice", "alice-password-1"), e.phoneOf("alice", "alice-password-1")}
	for i, p := range phones {
		if got := p.statuses(p.push(op{seq: 1, fact: p.noteFact("before")})); !slices.Equal(got, []string{"accepted"}) {
			t.Fatalf("phone %d: %v", i, got)
		}
	}
	pre := e.headOf(account)
	session := e.session("alice", "alice-password-1")
	e.registerWeb(session, newID(), newID()).must(http.StatusOK)
	gate.hold()
	defer gate.release()
	id := e.replaceOverHTTP(session, "alice", replacement)
	<-gate.waiting
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	answers := map[int]int{}
	for _, p := range phones {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				r := e.do(http.MethodPost, "/v1/push", p.pushBody(op{seq: 2, fact: p.noteFact("racing the backup")}), p.cred)
				mu.Lock()
				answers[r.status]++
				mu.Unlock()
				if r.status == http.StatusUnauthorized {
					return
				}
			}
		}()
	}
	time.Sleep(50 * time.Millisecond)
	gate.release()
	im := e.settled(account, id)
	close(stop)
	wg.Wait()
	if im.Status != "published" || im.PreHead == nil || !sameHeads(*im.PreHead, pre) {
		t.Fatalf("the replace %+v, H_pre %+v", im, pre)
	}
	if libs := backupLibraries(t, e, im.PreBackup); !atHeadOf(libs[account], pre) {
		t.Fatalf("the pre-replace backup holds %+v, want H_pre %+v", libs[account], pre)
	}
	if answers[http.StatusOK] != 0 || answers[http.StatusServiceUnavailable] == 0 {
		t.Fatalf("the pushes racing the backup were answered %v", answers)
	}
}

func sameHeads(a, b storage.Head) bool {
	return a.LogID == b.LogID && a.Epoch == b.Epoch && a.Seq == b.Seq && hex.EncodeToString(a.Digest) == hex.EncodeToString(b.Digest)
}

// A pre-replace backup that fails for want of space fails the replace with
// insufficient_space: the fence is cleared, pushes go on, the library is
// unchanged and no pre-replace backup is left.
func TestReplaceInsufficientSpaceClearsFence(t *testing.T) {
	gate := &replaceGate{short: true}
	e := newEnv(t, withSyncBox(t), withReplace(t, gate))
	admin, _ := e.setupAdmin("root", "root-password-1")
	account := e.createAccount(admin, "alice", "alice-password-1", false)
	alice := e.phoneOf("alice", "alice-password-1")
	alice.statuses(alice.push(op{seq: 1, fact: alice.noteFact("before")}))
	pre := e.headOf(account)
	session := e.session("alice", "alice-password-1")
	e.registerWeb(session, newID(), newID()).must(http.StatusOK)
	id := e.replaceOverHTTP(session, "alice", replacement)
	im := e.settled(account, id)
	if im.Status != "failed" || !strings.HasPrefix(im.Reason, "insufficient_space") {
		t.Fatalf("the replace without space: %+v", im)
	}
	if got := e.do(http.MethodGet, "/v1/import/"+id, nil, browser(session)).must(http.StatusOK); got.str("status") != "failed" {
		t.Fatalf("the browser sees %s", got.raw)
	}
	if got := alice.statuses(alice.push(op{seq: 2, fact: alice.noteFact("after")})); !slices.Equal(got, []string{"accepted"}) {
		t.Fatalf("a push after the failed replace: %v", got)
	}
	if h := e.headOf(account); h.LogID != pre.LogID || h.Seq != pre.Seq+1 {
		t.Fatalf("the library after the failed replace: %+v, before %+v", h, pre)
	}
	entries, _ := os.ReadDir(filepath.Join(e.dir, "backups"))
	for _, en := range entries {
		if !strings.HasPrefix(en.Name(), ".") {
			t.Errorf("a backup was left: %s", en.Name())
		}
	}
}

// The undo, over HTTP (PROTOCOL §17.16, "Undo"): the restore command with
// the pre-replace backup. A phone that never switched keeps its token: its
// next request meets lineage_mismatch, not 401, and it recovers by its
// successor. The phone that signed in to the new library holds a token for
// its post-replace installation I_new, which the restore carried: its next
// request names the new library and meets lineage_unknown; it hands its
// earlier library to I_new: a successor of I_new, a recovery whose cursor
// the restored chain holds (a prefix, nothing to upload), and the change the
// fence held pushed under the successor with its author. The account then
// holds exactly the earlier library plus that change.
func TestReplaceUndoHandoffToNewInstallation(t *testing.T) {
	ctx := context.Background()
	gate := &replaceGate{}
	e := newEnv(t, withSyncBox(t), withReplace(t, gate))
	admin, _ := e.setupAdmin("root", "root-password-1")
	account := e.createAccount(admin, "alice", "alice-password-1", false)
	switcher := e.phoneOf("alice", "alice-password-1")
	stayer := e.phoneOf("alice", "alice-password-1")
	first := switcher.noteFact("before the replace")
	if got := switcher.statuses(switcher.push(op{seq: 1, fact: first})); !slices.Equal(got, []string{"accepted"}) {
		t.Fatalf("push: %v", got)
	}
	again := pushed(t, switcher.push(op{seq: 1, fact: first}))
	switcher.cursor, stayer.cursor = again.Head, again.Head
	var receipt struct{ Epoch, Seq, Index int64 }
	if err := json.Unmarshal(again.Results[0].Receipt, &receipt); err != nil {
		t.Fatal(err)
	}
	session := e.session("alice", "alice-password-1")
	e.registerWeb(session, newID(), newID()).must(http.StatusOK)
	gate.hold()
	defer gate.release()
	id := e.replaceOverHTTP(session, "alice", replacement)
	<-gate.waiting
	outbox := switcher.noteFact("held by the fence")
	switcher.push(op{seq: 2, fact: outbox}).expect(http.StatusServiceUnavailable, "server_busy")
	gate.release()
	im := e.settled(account, id)
	if im.Status != "published" {
		t.Fatalf("the replace: %+v", im)
	}
	// The switching phone meets 401 and signs in to the new library with a
	// new installation.
	switcher.push(op{seq: 2, fact: outbox}).expect(http.StatusUnauthorized, "unauthorized")
	// A protocol-2 sign-in names the new library and when it replaced the
	// earlier one (PROTOCOL §17.16).
	lib := e.signInAs("alice", "alice-password-1", newID(), newID(), deviceAt("iPhone", "2.0"), v2()).must(http.StatusOK).obj("library")
	if lib == nil || lib["log_id"] != im.LogID || lib["replaced_at"] == nil || lib["created_at"] != lib["replaced_at"] {
		t.Fatalf("the sign-in after the replace names the library %v, want %s replaced", lib, im.LogID)
	}
	newInstall := newID()
	newToken := e.token("alice", "alice-password-1", newInstall, switcher.nonce)
	onNew := &phone{e: e, cred: bearer(newToken), token: newToken, install: newInstall, nonce: switcher.nonce, author: newID()}
	onNew.cursor = onNew.attach(0).head

	// The undo.
	bundle := filepath.Join(t.TempDir(), "keys.json")
	pass := []byte("a long passphrase")
	if err := e.store.ExportKeys(ctx, bundle, pass); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(bundle)
	e.store.Close()
	if _, err := storage.Restore(ctx, storage.RestoreOptions{DataDir: e.dir, Backup: filepath.Join(e.dir, "backups", im.PreBackup), Bundle: data,
		Passphrase: pass}); err != nil {
		t.Fatal(err)
	}
	e.reopen(withSyncBox(t))
	if h := e.headOf(account); h.LogID != im.PreHead.LogID || h.Seq != im.PreHead.Seq || h.Epoch <= im.PreHead.Epoch {
		t.Fatalf("after the undo the account's library is %+v, want %+v at a new epoch", h, im.PreHead)
	}

	// The phone that never switched: lineage_mismatch, then its successor.
	stayer.push(op{seq: 1, fact: stayer.noteFact("on the old cursor")}).expect(http.StatusConflict, "lineage_mismatch")
	r := e.successor(stayer.cred, newID(), stayer.nonce).must(http.StatusOK)
	next := &phone{e: e, cred: bearer(r.str("token")), token: r.str("token"), install: r.str("install_id"), nonce: stayer.nonce, author: stayer.author}
	next.cursor = next.attach(0).head

	// The phone that switched: lineage_unknown, naming the earlier library
	// again (no longer a replaced one), then the handoff to I_new.
	lib = e.do(http.MethodPost, "/v1/pull", map[string]any{"cursor": onNew.cursor, "install_id": onNew.install, "acked_install_seq": 0}, onNew.cred,
		v2()).expect(http.StatusConflict, "lineage_unknown").obj("library")
	if _, replaced := lib["replaced_at"]; lib == nil || lib["log_id"] != im.PreHead.LogID || replaced {
		t.Fatalf("the lineage_unknown after the undo names the library %v, want the earlier %s", lib, im.PreHead.LogID)
	}
	r = e.successor(onNew.cred, newID(), onNew.nonce).must(http.StatusOK)
	succ := &phone{e: e, cred: bearer(r.str("token")), token: r.str("token"), install: r.str("install_id"), nonce: onNew.nonce,
		author: switcher.author, seq: switcher.seq}
	recoveryID := newID()
	snap := e.do(http.MethodPost, "/v1/snapshot", map[string]any{"mode": "recovery", "recovery_id": recoveryID, "install_id": succ.install,
		"acked_install_seq": 0, "cursor": switcher.cursor}, succ.cred).must(http.StatusOK)
	if snap.body["prefix"] != true {
		t.Fatalf("the earlier library's cursor is not a prefix of the restored chain: %s", snap.raw)
	}
	inv := e.do(http.MethodPost, "/v1/sync/recovery/inventory", map[string]any{"recovery_id": recoveryID, "entries": []any{map[string]any{
		"kind": "fact", "op_id": first["op_id"], "content_hash": contentHash(t, first), "position": []any{receipt.Epoch, receipt.Seq, receipt.Index}}}}, succ.cred).
		must(http.StatusOK)
	for _, x := range inv.body["results"].([]any) {
		if s := x.(map[string]any)["status"]; s != "have" {
			t.Fatalf("the recovery's inventory: %s", inv.raw)
		}
	}
	e.do(http.MethodPost, "/v1/sync/recovery/finish", map[string]any{"recovery_id": recoveryID, "complete": true}, succ.cred).must(http.StatusOK)
	succ.cursor = snap.str("cursor")
	if got := succ.statuses(succ.push(op{seq: 1, fact: outbox})); !slices.Equal(got, []string{"accepted"}) {
		t.Fatalf("the outbox under the successor: %v", got)
	}
	if n := e.count(`SELECT COUNT(*) FROM facts WHERE account_id = ? AND op_id IN (?, ?) AND json_extract(CAST(fact AS TEXT), '$.author_id') = ?`,
		account, first["op_id"], outbox["op_id"], switcher.author); n != 2 {
		t.Fatalf("%d of the phone's two facts are in the account under its author", n)
	}
	if n := e.count(`SELECT COUNT(*) FROM facts WHERE account_id = ?`, account); n != 2 {
		t.Fatalf("the account holds %d facts, want the earlier library's one and the outbox's", n)
	}
}
