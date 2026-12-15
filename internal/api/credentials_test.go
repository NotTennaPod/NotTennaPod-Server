package api

// PROTOCOL §17.15 over HTTP: credentials kept and re-established across a
// restore, the browser's bound session, every deletion recorded as ended,
// and held credentials checked against their login.

import (
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/auth"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// stoppedCopy stops the server, copies its database files as a file-level
// backup taken while it was stopped would, and starts it again.
func (e *env) stoppedCopy(opts ...func(*Config)) map[string][]byte {
	e.t.Helper()
	e.store.Close()
	out := map[string][]byte{}
	for _, sfx := range []string{"", "-wal"} {
		if data, err := os.ReadFile(filepath.Join(e.dir, "nottennapod.db"+sfx)); err == nil {
			out[sfx] = data
		}
	}
	e.reopen(opts...)
	return out
}

// rollBackTo stops the server, writes the copy over its database in place
// (an older file put back, a VM snapshot) and starts it again.
func (e *env) rollBackTo(copy map[string][]byte, opts ...func(*Config)) {
	e.t.Helper()
	e.store.Close()
	path := filepath.Join(e.dir, "nottennapod.db")
	os.Remove(path + "-shm")
	os.Remove(path + "-wal")
	for sfx, data := range copy {
		f, err := os.OpenFile(path+sfx, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			e.t.Fatal(err)
		}
		if _, err := f.Write(data); err != nil {
			e.t.Fatal(err)
		}
		f.Close()
	}
	e.reopen(opts...)
}

func claimsOf(t *testing.T, secret string) auth.Claims {
	t.Helper()
	c, err := auth.ParseClaims(secret)
	if err != nil {
		t.Fatalf("%q is not an ntp2_ credential: %v", secret, err)
	}
	return c
}

// webSync attaches the browser's installation and reads through it: the
// calls a bound session serves.
func (e *env) webSync(session, install string, opts ...opt) {
	e.t.Helper()
	o := append([]opt{browser(session)}, opts...)
	e.do(http.MethodPost, "/v1/snapshot", map[string]any{"mode": "attach", "install_id": install, "acked_install_seq": 0}, o...).must(http.StatusOK)
	e.do(http.MethodGet, "/v1/read/summary", nil, o...).must(http.StatusOK)
}

// A detected restore with r_B = R keeps every credential: the devices meet
// lineage_mismatch, run the successor request with their token and
// recover, and the browser keeps syncing; no 401.
func TestRestoreKeepsCredentialsWithoutRemoval(t *testing.T) {
	t.Parallel()
	e := newFreshEnv(t, withReads(t))
	admin, _ := e.setupAdmin("root", "root-password-1")
	e.createAccount(admin, "alice", "alice-password-1", false)
	alice := e.phoneOf("alice", "alice-password-1")
	session, web := e.session("alice", "alice-password-1"), newID()
	e.registerWeb(session, web, newID()).must(http.StatusOK)
	if got := alice.statuses(alice.push(op{seq: 1, fact: alice.noteFact("before")})); len(got) != 1 || got[0] != "accepted" {
		t.Fatalf("push: %v", got)
	}
	copy := e.stoppedCopy(withReads(t))
	alice.statuses(alice.push(op{seq: 2, fact: alice.noteFact("after")}))
	e.rollBackTo(copy, withReads(t))

	alice.push(op{seq: 3, fact: alice.noteFact("on the old lineage")}).expect(http.StatusConflict, "lineage_mismatch")
	r := e.successor(alice.cred, newID(), alice.nonce).must(http.StatusOK)
	next := &phone{e: e, cred: bearer(r.str("token")), token: r.str("token"), install: r.str("install_id"), nonce: alice.nonce, author: newID()}
	next.cursor = next.attach(0).head
	e.webSync(session, web)
	e.list(browser(admin)).must(http.StatusOK)
}

// A device and a browser signed in after the backup are re-established at
// their first use, with their installations' identity, and their recovery
// proceeds.
func TestRestoreReestablishesLaterCredential(t *testing.T) {
	t.Parallel()
	e := newFreshEnv(t, withReads(t))
	admin, _ := e.setupAdmin("root", "root-password-1")
	e.createAccount(admin, "alice", "alice-password-1", false)
	first := e.phoneOf("alice", "alice-password-1")
	first.statuses(first.push(op{seq: 1, fact: first.noteFact("before")}))
	copy := e.stoppedCopy(withReads(t))
	later := e.phoneOf("alice", "alice-password-1")
	session, web := e.session("alice", "alice-password-1"), newID()
	e.registerWeb(session, web, newID()).must(http.StatusOK)
	later.statuses(later.push(op{seq: 1, fact: later.noteFact("after")}))
	e.rollBackTo(copy, withReads(t))
	if e.count(`SELECT COUNT(*) FROM installations WHERE install_id IN (?, ?)`, later.install, web) != 0 {
		t.Fatal("the backup holds the later installations")
	}

	later.push(op{seq: 2, fact: later.noteFact("on the old lineage")}).expect(http.StatusConflict, "lineage_mismatch")
	if _, ok := e.installations(later.cred)[later.install]; !ok {
		t.Fatal("the device's installation was not re-established")
	}
	r := e.successor(later.cred, newID(), later.nonce).must(http.StatusOK)
	next := &phone{e: e, cred: bearer(r.str("token")), token: r.str("token"), install: r.str("install_id"), nonce: later.nonce, author: newID()}
	next.cursor = next.attach(0).head
	if got := e.do(http.MethodGet, "/v1/session", nil, browser(session)).must(http.StatusOK).body["install_id"]; got != web {
		t.Fatalf("the browser's session is bound to %v, want %s", got, web)
	}
	e.webSync(session, web)
}

// POST /v1/installations from a signed-in browser answers with a bound
// session's cookie and clears the one it signed in with, which is bound in
// place: the other tabs' requests sent with it keep working, and the
// installation's sign-out ends both. Resuming the installation does the
// same. After a restore the bound session is re-established with its
// installation and the browser's sync and read calls succeed. A protocol-1
// web client keeps working across the cookie change.
func TestWebBindReissuesBoundCookie(t *testing.T) {
	t.Parallel()
	e := newFreshEnv(t, withReads(t))
	admin, _ := e.setupAdmin("root", "root-password-1")
	alice := e.createAccount(admin, "alice", "alice-password-1", false)
	unbound := e.session("alice", "alice-password-1")
	if c := claimsOf(t, unbound); c.InstallID != nil || c.Kind != "web" {
		t.Fatalf("sign-in issued %+v", c)
	}
	install, nonce := newID(), newID()
	r := e.registerWeb(unbound, install, nonce).must(http.StatusOK)
	set := r.cookie()
	if set == nil || set.Value == unbound {
		t.Fatal("registration set no new session cookie")
	}
	bound := set.Value
	if c := claimsOf(t, bound); c.InstallID == nil || *c.InstallID != install || *c.NonceSHA256 != auth.NonceSHA256(nonce) {
		t.Fatalf("the new session's claims %+v", c)
	}
	if set.Name != sessionCookieName(auth.HashCredential(bound)) {
		t.Fatalf("the bound session's cookie is named %s", set.Name)
	}
	cleared := false
	for _, c := range r.cookies {
		cleared = cleared || (c.Name == sessionCookieName(auth.HashCredential(unbound)) && c.MaxAge < 0)
	}
	if !cleared {
		t.Fatal("the unbound session's cookie was not cleared")
	}
	e.webSync(bound, install, asSent())
	// Another tab's requests, sent with the cookie it signed in with.
	e.do(http.MethodPost, "/v1/installations", map[string]any{"install_id": install, "instance_nonce": nonce, "name": "Firefox",
		"app_version": "1.0", "capabilities": []string{"queue"}}, browser(unbound), asSent()).must(http.StatusOK)
	e.clock.Advance(3 * time.Minute)
	if got := e.do(http.MethodGet, "/v1/session", nil, browser(unbound), asSent()).must(http.StatusOK).body["install_id"]; got != install {
		t.Fatalf("the session it signed in with is bound to %v, want %s", got, install)
	}
	e.webSync(bound, install, asSent())

	// Signing in again resumes the installation with a new bound session;
	// the earlier one is ended.
	again := e.session("alice", "alice-password-1")
	resumed := e.registerWeb(again, install, nonce).must(http.StatusOK).cookie()
	if resumed == nil || resumed.Value == again || resumed.Value == bound {
		t.Fatal("resuming the installation set no new bound session")
	}
	for _, s := range []string{bound, unbound} {
		e.do(http.MethodGet, "/v1/session", nil, browser(s), asSent()).expect(http.StatusUnauthorized, "unauthorized")
	}

	// After a restore the bound session is re-established with its
	// installation: a copy taken before the sign-in.
	copy := e.stoppedCopy(withReads(t))
	fresh, freshInstall := e.session("alice", "alice-password-1"), newID()
	e.registerWeb(fresh, freshInstall, newID()).must(http.StatusOK)
	p := e.phoneOf("alice", "alice-password-1")
	p.statuses(p.push(op{seq: 1, fact: p.noteFact("after the copy")}))
	e.rollBackTo(copy, withReads(t))
	e.webSync(fresh, freshInstall)

	// A protocol-1 web client: its ntp1_ session, unbound, registers and is
	// given a bound session; an ntp1_ session bound earlier keeps working.
	old, hash := earlierCredential()
	expires := e.clock.Now().Add(sessionLifetime).UnixMilli()
	if err := e.store.Write(t.Context(), func(tx *storage.WriteTx) error {
		return tx.Account(alice).InsertCredential(hash, "web", "", &expires)
	}); err != nil {
		t.Fatal(err)
	}
	oldInstall := newID()
	if c := e.registerWeb(old, oldInstall, newID()).must(http.StatusOK).cookie(); c == nil || claimsOf(t, c.Value).InstallID == nil {
		t.Fatal("an earlier server's session was not given a bound session")
	}
	e.webSync(old, oldInstall)
	boundOld, hash2 := earlierCredential()
	if err := e.store.Write(t.Context(), func(tx *storage.WriteTx) error {
		return tx.Account(alice).InsertCredential(hash2, "web", oldInstall, &expires)
	}); err != nil {
		t.Fatal(err)
	}
	e.webSync(boundOld, oldInstall, asSent())
}

// Every path that deletes a credential records it in ended_credentials
// with its cause; every revocation records its cause; an ended web
// session's row goes once its expiry has passed.
func TestEveryCredentialDeletionRecordsEnded(t *testing.T) {
	t.Parallel()
	e := newFreshEnv(t, withReads(t))
	admin, _ := e.setupAdmin("root", "root-password-1")
	alice := e.createAccount(admin, "alice", "alice-password-1", false)
	bob := e.createAccount(admin, "bob", "bob-password-1", false)
	cause := func(secret string) string {
		t.Helper()
		var c string
		e.store.Read(t.Context(), func(r *storage.ReadTx) error {
			for _, id := range []string{alice, bob} {
				list, err := r.EndedCredentials(id)
				if err != nil {
					return err
				}
				for _, x := range list {
					if string(x.Hash) == string(auth.HashCredential(secret)) {
						c = x.Cause
					}
				}
			}
			return nil
		})
		return c
	}
	want := map[string]string{}

	// Sign-out: a device, a browser.
	signedOut := e.phoneOf("alice", "alice-password-1")
	e.do(http.MethodPost, "/v1/auth/device/sign-out", nil, signedOut.cred).must(http.StatusOK)
	want["a device's sign-out"] = signedOut.token + "|sign_out"
	web := e.session("alice", "alice-password-1")
	webInstall := newID()
	bound := e.registerWeb(web, webInstall, newID()).must(http.StatusOK).cookie().Value
	e.do(http.MethodPost, "/v1/auth/web/sign-out", nil, browser(bound), asSent()).must(http.StatusOK)
	want["a browser's sign-out"] = bound + "|sign_out"
	want["a browser's sign-out, the session it signed in with"] = web + "|sign_out"
	// Revocation.
	revoked := e.phoneOf("alice", "alice-password-1")
	e.revoke(bearer(e.token("alice", "alice-password-1", newID(), newID())), revoked.install).must(http.StatusOK)
	want["a revocation"] = revoked.token + "|revoke"
	// Re-registration: a device signing in again on its installation.
	again := e.phoneOf("alice", "alice-password-1")
	e.token("alice", "alice-password-1", again.install, again.nonce)
	want["a re-registration"] = again.token + "|reregister"
	// Password change and reset.
	changed := e.phoneOf("alice", "alice-password-1")
	keep := e.session("alice", "alice-password-1")
	e.do(http.MethodPost, "/v1/account/password", map[string]any{"current": "alice-password-1", "new": "alice-password-2"}, browser(keep)).
		must(http.StatusOK)
	want["a password change"] = changed.token + "|password"
	reset := e.phoneOf("alice", "alice-password-2")
	e.resetPassword(admin, alice, "alice-password-3").must(http.StatusOK)
	want["a password reset"] = reset.token + "|password"
	// Account deletion: the account's records go with it, and the
	// access-removal journal's entry lists what it ended, which a
	// transition that brings the account back records again.
	deleted := e.phoneOf("bob", "bob-password-1")
	e.adminDo(admin, http.MethodPost, "/v1/admin/accounts/"+bob+"/delete", map[string]any{"confirm_username": "bob"}).must(http.StatusOK)
	var st struct {
		AuthJournal struct {
			Entries []struct {
				Account, Cause string
				Ended          []struct{ Hash string }
			}
		} `json:"auth_journal"`
	}
	data, _ := os.ReadFile(filepath.Join(e.dir, "restore-state.json"))
	if err := json.Unmarshal(data, &st); err != nil {
		t.Fatal(err)
	}
	journaled := false
	for _, en := range st.AuthJournal.Entries {
		for _, x := range en.Ended {
			journaled = journaled || (en.Account == bob && en.Cause == "account_deleted" && x.Hash == hex.EncodeToString(auth.HashCredential(deleted.token)))
		}
	}
	if !journaled {
		t.Error("an account deletion's ended credentials are not in the journal")
	}

	for path, w := range want {
		secret, c, _ := cut(w)
		if got := cause(secret); got != c {
			t.Errorf("%s: ended with cause %q, want %q", path, got, c)
		}
	}
	var revokeCause string
	e.store.Read(t.Context(), func(r *storage.ReadTx) error {
		list, err := r.Account(alice).Installations()
		for _, i := range list {
			if i.InstallID == revoked.install {
				revokeCause = i.RevokeCause
			}
		}
		return err
	})
	if revokeCause != "revoke" {
		t.Errorf("the revocation's cause is %q", revokeCause)
	}
}

// earlierCredential is a credential as an earlier server issued it (ntp1_).
func earlierCredential() (string, []byte) {
	b := make([]byte, 32)
	rand.Read(b)
	secret := auth.TokenPrefix + base64.RawURLEncoding.EncodeToString(b)
	return secret, auth.HashCredential(secret)
}

// setVersion sets the login's credentials version directly, leaving its
// credentials, as a faulty put-back would.
func (e *env) setVersion(account string, version int64) {
	e.t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(e.dir, "nottennapod.db")+"?_pragma=busy_timeout(5000)")
	if err != nil {
		e.t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`UPDATE account_logins SET credentials_version = ? WHERE account_id = ?`, version, account); err != nil {
		e.t.Fatal(err)
	}
}

func cut(s string) (string, string, bool) {
	for i := len(s) - 1; i >= 0; i-- {
		if s[i] == '|' {
			return s[:i], s[i+1:], true
		}
	}
	return s, "", false
}

// A held ntp2_ credential whose claims' credentials version differs from
// its login's (put in directly, as a faulty put-back would) answers 401;
// one that matches is accepted.
func TestHeldCredentialChecksCredentialsVersion(t *testing.T) {
	t.Parallel()
	e := newFreshEnv(t, withReads(t))
	admin, _ := e.setupAdmin("root", "root-password-1")
	alice := e.createAccount(admin, "alice", "alice-password-1", false)
	p := e.phoneOf("alice", "alice-password-1")
	session := e.session("alice", "alice-password-1")
	e.list(p.cred).must(http.StatusOK)
	e.list(browser(session)).must(http.StatusOK)
	if err := e.store.Write(t.Context(), func(tx *storage.WriteTx) error {
		return tx.Account(alice).RehashPassword("same-password-new-parameters", 1) // no version change: still accepted
	}); err != nil {
		t.Fatal(err)
	}
	e.list(p.cred).must(http.StatusOK)
	// The login's version moves without the credentials going.
	e.setVersion(alice, 2)
	e.list(p.cred).expect(http.StatusUnauthorized, "unauthorized")
	e.list(browser(session)).expect(http.StatusUnauthorized, "unauthorized")
	e.setVersion(alice, 1)
	e.list(p.cred).must(http.StatusOK)
}

// A browser that signed out stays signed out across a detected restore: no
// session it held answers again, the one it signed in with included, from a
// copy taken before its sign-in or between its sign-in and its
// registration.
func TestSignedOutBrowserStaysSignedOutAcrossARestore(t *testing.T) {
	t.Parallel()
	for _, when := range []string{"before the sign-in", "between the sign-in and the registration"} {
		t.Run("a copy "+when, func(t *testing.T) {
			t.Parallel()
			e := newFreshEnv(t, withReads(t))
			admin, _ := e.setupAdmin("root", "root-password-1")
			e.createAccount(admin, "alice", "alice-password-1", false)
			var copy map[string][]byte
			if when == "before the sign-in" {
				copy = e.stoppedCopy(withReads(t))
			}
			unbound := e.session("alice", "alice-password-1")
			if copy == nil {
				copy = e.stoppedCopy(withReads(t))
			}
			bound := e.registerWeb(unbound, newID(), newID()).must(http.StatusOK).cookie().Value
			e.do(http.MethodPost, "/v1/auth/web/sign-out", nil, browser(bound), asSent()).must(http.StatusOK)
			e.rollBackTo(copy, withReads(t))
			for name, s := range map[string]string{"the session it signed in with": unbound, "its bound session": bound} {
				if r := e.do(http.MethodGet, "/v1/session", nil, browser(s), asSent()); r.status != http.StatusUnauthorized {
					t.Errorf("%s answers %d after the restore", name, r.status)
				}
			}
		})
	}
}

// Two requests of a browser that both find its session absent (a rollback
// lost its row) both re-establish it: the one whose write comes second finds
// the row the first put back and is answered too, so the browser stays
// signed in.
func TestConcurrentRequestsReestablishOneSession(t *testing.T) {
	t.Parallel()
	e := newFreshEnv(t, withReads(t))
	admin, _ := e.setupAdmin("root", "root-password-1")
	e.createAccount(admin, "alice", "alice-password-1", false)
	copy := e.stoppedCopy(withReads(t))
	install := newID()
	bound := e.registerWeb(e.session("alice", "alice-password-1"), install, newID()).must(http.StatusOK).cookie().Value
	e.rollBackTo(copy, withReads(t))
	// The other request reads the session absent too, and writes first.
	e.afterSessionRead.set(func() {
		e.do(http.MethodGet, "/v1/session", nil, browser(bound), asSent()).must(http.StatusOK)
	})
	r := e.do(http.MethodGet, "/v1/session", nil, browser(bound), asSent()).must(http.StatusOK)
	if e.afterSessionRead.pending() {
		t.Fatal("the hook did not run")
	}
	if got := r.body["install_id"]; got != install {
		t.Fatalf("the session is bound to %v, want %s", got, install)
	}
	if len(clearedNames(r)) != 0 {
		t.Fatalf("a cookie was cleared: %v", r.cookies)
	}
}
