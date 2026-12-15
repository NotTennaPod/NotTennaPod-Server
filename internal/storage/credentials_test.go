package storage

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/auth"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/keys"
)

// PROTOCOL §17.15: self-checking credentials, kept, re-established or
// refused across every kind of restore.

// credFx is a server with two accounts that have logins and commits, on a
// clock the test moves.
type credFx struct {
	t   *testing.T
	dir string
	s   *Store
	now time.Time
	ids []string
	// forged is a test's made-up credential (TestReestablishRefusals).
	forged *string
}

func newCredFx(t *testing.T) *credFx {
	t.Helper()
	fx := &credFx{t: t, dir: t.TempDir(), now: time.Now().Truncate(time.Millisecond)}
	fx.open()
	fx.ids = createAccounts(t, fx.s, 2)
	for i, id := range fx.ids {
		if err := fx.s.Write(context.Background(), func(w *WriteTx) error {
			return w.CreateLogin(id, "user"+string(rune('a'+i)), "user"+string(rune('a'+i)), "hash", i == 0)
		}); err != nil {
			t.Fatal(err)
		}
		fx.commit(id)
	}
	return fx
}

func (fx *credFx) clock() time.Time { return fx.now }

func (fx *credFx) open() {
	fx.t.Helper()
	fx.s = openTest(fx.t, config{dataDir: fx.dir, now: fx.clock})
}

// restart stops the server and starts it again.
func (fx *credFx) restart() {
	fx.t.Helper()
	fx.s.Close()
	fx.open()
}

func (fx *credFx) commit(account string) {
	fx.t.Helper()
	if _, err := appendWithCallerRow(context.Background(), fx.s, account); err != nil {
		fx.t.Fatal(err)
	}
}

func (fx *credFx) write(fn func(w *WriteTx) error) {
	fx.t.Helper()
	if err := fx.s.Write(context.Background(), fn); err != nil {
		fx.t.Fatal(err)
	}
}

// installation registers one and returns its ID and nonce.
func (fx *credFx) installation(account, platform string) (install, nonce string) {
	fx.t.Helper()
	install, nonce = contract.NewUUID(), contract.NewUUID()
	fx.write(func(w *WriteTx) error {
		return w.Account(account).InsertInstallation(Installation{InstallID: install, InstanceNonce: nonce, Name: "n", Platform: platform,
			AppVersion: "1", Capabilities: "[]"})
	})
	return install, nonce
}

// issue issues a credential as sign-in does: a device token, or a web
// session (bound when install is set) expiring after the web lifetime.
func (fx *credFx) issue(account, kind, install string) string {
	fx.t.Helper()
	var out *IssuedCredential
	fx.write(func(w *WriteTx) error {
		var expires *int64
		if kind == "web" {
			v := fx.now.Add(WebSessionLifetime).UnixMilli()
			expires = &v
		}
		out = w.Account(account).IssueCredential(kind, install, expires)
		return nil
	})
	return out.Secret
}

// device registers a phone and signs it in.
func (fx *credFx) device(account string) (install, secret string) {
	fx.t.Helper()
	install, _ = fx.installation(account, "ios")
	return install, fx.issue(account, "device", install)
}

// works presents the credential as authentication does: a held one must
// match its claims and be usable; an absent one is re-established at its
// first use when its checks pass.
func (fx *credFx) works(secret string) bool {
	return credentialWorks(fx.t, fx.s, secret)
}

func credentialWorks(t *testing.T, s *Store, secret string) bool {
	t.Helper()
	ok := false
	if err := s.Write(context.Background(), func(w *WriteTx) error {
		c, err := w.CredentialByHash(auth.HashCredential(secret))
		if errors.Is(err, ErrNotFound) && strings.HasPrefix(secret, auth.ClaimsPrefix) {
			c, err = w.Reestablish(secret)
		}
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		ok = c.RefusalFor(secret, w.nowMillis()) == CredentialUsable
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return ok
}

// held reports whether the database holds the credential's row.
func (fx *credFx) held(secret string) bool {
	fx.t.Helper()
	var n int
	if err := fx.s.reader.QueryRow(`SELECT COUNT(*) FROM auth_tokens WHERE token_hash = ?`, auth.HashCredential(secret)).Scan(&n); err != nil {
		fx.t.Fatal(err)
	}
	return n == 1
}

// dropRow deletes a credential's row as a rollback that lost it would,
// recording nothing.
func (fx *credFx) dropRow(secret string) {
	fx.t.Helper()
	fx.write(func(w *WriteTx) error {
		_, err := w.tx.ExecContext(w.ctx, `DELETE FROM auth_tokens WHERE token_hash = ?`, auth.HashCredential(secret))
		return err
	})
}

func (fx *credFx) copyDB() []byte { return rawCopy(fx.t, fx.s) }

// rollBack stops the server, writes the earlier copy over its database in
// place and starts it again.
func (fx *credFx) rollBack(data []byte) {
	fx.t.Helper()
	fx.s.Close()
	writeInPlace(fx.t, fx.dir, data)
	fx.open()
}

func (fx *credFx) credentialKey() []byte {
	fx.t.Helper()
	data, err := os.ReadFile(filepath.Join(fx.dir, credentialKeyName))
	if err != nil {
		fx.t.Fatal(err)
	}
	return data
}

func (fx *credFx) meta(key string) int64 {
	fx.t.Helper()
	var v int64
	if err := fx.s.reader.QueryRow(`SELECT COALESCE((SELECT CAST(value AS INTEGER) FROM server_meta WHERE key = ?), 0)`, key).Scan(&v); err != nil {
		fx.t.Fatal(err)
	}
	return v
}

func (fx *credFx) version(account string) int64 {
	fx.t.Helper()
	var v int64
	if err := fx.s.reader.QueryRow(`SELECT credentials_version FROM account_logins WHERE account_id = ?`, account).Scan(&v); err != nil {
		fx.t.Fatal(err)
	}
	return v
}

func (fx *credFx) endedCause(secret string) string {
	fx.t.Helper()
	var cause string
	err := fx.s.reader.QueryRow(`SELECT cause FROM ended_credentials WHERE token_hash = ?`, auth.HashCredential(secret)).Scan(&cause)
	if err != nil && !strings.Contains(err.Error(), "no rows") {
		fx.t.Fatal(err)
	}
	return cause
}

// backupAndBundle takes an on-demand backup and exports the key bundle.
func (fx *credFx) backupAndBundle() (backup string, bundle []byte) {
	fx.t.Helper()
	info, err := fx.s.Backup(context.Background(), fx.t.TempDir())
	if err != nil {
		fx.t.Fatal(err)
	}
	path := filepath.Join(fx.t.TempDir(), "keys.json")
	if err := fx.s.ExportKeys(context.Background(), path, []byte(fixturePass)); err != nil {
		fx.t.Fatal(err)
	}
	if bundle, err = os.ReadFile(path); err != nil {
		fx.t.Fatal(err)
	}
	return info.Path, bundle
}

// restoreCommand stops the server, runs the restore command into dir and
// starts the server there.
func (fx *credFx) restoreCommand(dir, backup string, bundle []byte) *RestoreReport {
	fx.t.Helper()
	fx.s.Close()
	rep, err := restore(context.Background(), config{dataDir: dir, syncDir: noSync, now: fx.clock},
		RestoreOptions{DataDir: dir, Backup: backup, Bundle: bundle, Passphrase: []byte(fixturePass)})
	if err != nil {
		fx.t.Fatal(err)
	}
	fx.dir = dir
	fx.open()
	return rep
}

// earlierCredential is a credential as an earlier server issued it (ntp1_).
func earlierCredential() (string, []byte) {
	b := make([]byte, 32)
	rand.Read(b)
	secret := auth.TokenPrefix + base64.RawURLEncoding.EncodeToString(b)
	return secret, auth.HashCredential(secret)
}

// ---- the token form

// An ntp2_ credential carries its claims and verifies only under this data
// directory's credential.key; a changed byte or another key fails; ntp1_
// credentials keep working.
func TestCredentialTokenForm(t *testing.T) {
	fx := newCredFx(t)
	a := fx.ids[0]
	install, nonce := fx.installation(a, "ios")
	device := fx.issue(a, "device", install)
	web, webNonce := fx.installation(a, "web")
	session := fx.issue(a, "web", web)
	unbound := fx.issue(a, "web", "")
	revision := fx.meta(metaAuthRevision)
	for _, tc := range []struct {
		name, secret, install, nonce string
		web                          bool
	}{{"device token", device, install, nonce, false}, {"bound web session", session, web, webNonce, true}, {"unbound web session", unbound, "", "", true}} {
		if !strings.HasPrefix(tc.secret, "ntp2_") || !auth.WellFormed(tc.secret) {
			t.Fatalf("%s: %q is not an ntp2_ credential", tc.name, tc.secret)
		}
		c, err := auth.Verify(tc.secret, fx.s.credentialMACKey)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		kind := "device"
		if tc.web {
			kind = "web"
		}
		if c.V != 1 || c.Kind != kind || c.AccountID != a || c.CredentialsVersion != 1 || c.AuthRevision != revision || c.KeyID != "k1" ||
			c.IssuedAt != fx.now.UnixMilli() || len(c.Random) != 43 {
			t.Fatalf("%s: claims %+v", tc.name, c)
		}
		if (c.InstallID == nil) != (tc.install == "") || (c.InstallID != nil && (*c.InstallID != tc.install || *c.NonceSHA256 != auth.NonceSHA256(tc.nonce))) {
			t.Fatalf("%s: installation claims %+v", tc.name, c)
		}
		if tc.web != (c.ExpiresAt != nil) || (c.ExpiresAt != nil && *c.ExpiresAt != fx.now.Add(30*24*time.Hour).UnixMilli()) {
			t.Fatalf("%s: expires_at %v", tc.name, c.ExpiresAt)
		}
		// The claims are canonical JSON with every member.
		raw, _ := base64.RawURLEncoding.DecodeString(strings.SplitN(strings.TrimPrefix(tc.secret, "ntp2_"), ".", 2)[0])
		for _, member := range []string{`"v":1`, `"kind":`, `"account_id":`, `"install_id":`, `"nonce_sha256":`, `"credentials_version":1`,
			`"auth_revision":`, `"issued_at":`, `"expires_at":`, `"key_id":"k1"`, `"random":`} {
			if !bytes.Contains(raw, []byte(member)) {
				t.Fatalf("%s: claims %s lack %s", tc.name, raw, member)
			}
		}
		// Its row lost, it is re-established; a changed byte never is.
		fx.dropRow(tc.secret)
		for i := len("ntp2_"); i < len(tc.secret); i += 7 {
			changed := []byte(tc.secret)
			if changed[i] == 'A' {
				changed[i] = 'B'
			} else {
				changed[i] = 'A'
			}
			if fx.works(string(changed)) {
				t.Fatalf("%s: a credential with byte %d changed works", tc.name, i)
			}
		}
		if !fx.works(tc.secret) {
			t.Fatalf("%s: not re-established", tc.name)
		}
	}
	// The same claims and random under another credential.key fail.
	c, _ := auth.ParseClaims(device)
	other, _, _ := auth.IssueClaims(c, auth.MACKey(fx.s.receiptKeys[0].Secret, bytes.Repeat([]byte{9}, 32)))
	if other == device {
		t.Fatal("the credential key is not part of the MAC")
	}
	fx.dropRow(device)
	if fx.works(other) {
		t.Fatal("a credential made under another credential.key works")
	}
	// An ntp1_ credential keeps working.
	old, hash := earlierCredential()
	fx.write(func(w *WriteTx) error { return w.Account(a).InsertCredential(hash, "device", install, nil) })
	if !auth.WellFormed(old) || !fx.works(old) {
		t.Fatal("an ntp1_ token does not work")
	}
}

// ---- restore detection by content (on credentials of this form)

// An identical copy, a data folder moved to another disk and a volume
// recreated from a copy taken while stopped are no restore: no transition,
// nobody signs in, nothing recovers; the new file identity is recorded.
func TestIdenticalCopyIsNotARestore(t *testing.T) {
	for _, how := range []string{"an identical copy written in place", "a data folder moved to another disk", "a volume recreated from a copy taken while stopped"} {
		t.Run(how, func(t *testing.T) {
			fx := newCredFx(t)
			_, device := fx.device(fx.ids[0])
			web, _ := fx.installation(fx.ids[1], "web")
			session := fx.issue(fx.ids[1], "web", web)
			fx.commit(fx.ids[0])
			before := epochsOf(t, fx.s)
			incarnation := readState(t, fx.dir).Incarnation
			switch how {
			case "an identical copy written in place":
				data := fx.copyDB()
				fx.rollBack(data)
			default:
				fx.s.Close()
				moved := filepath.Join(t.TempDir(), "data")
				copyTree(t, fx.dir, moved)
				if how == "a data folder moved to another disk" {
					os.RemoveAll(fx.dir)
				}
				fx.dir = moved
				fx.open()
			}
			if detected(t, before, fx.s) || fx.s.restoredBecause != "" {
				t.Fatalf("taken for a restore: %q", fx.s.restoredBecause)
			}
			st := readState(t, fx.dir)
			id, err := identityOf(filepath.Join(fx.dir, databaseName))
			if err != nil {
				t.Fatal(err)
			}
			if st.DBFile == nil || !st.DBFile.sameFile(id) {
				t.Fatalf("the file identity recorded is %+v, the file's %+v", st.DBFile, id)
			}
			if st.Incarnation == incarnation || st.PendingAuthRevision != 0 {
				t.Fatalf("metadata after the start: %+v", st)
			}
			for name, secret := range map[string]string{"device": device, "browser": session} {
				if !fx.held(secret) || !fx.works(secret) {
					t.Errorf("the %s must sign in again", name)
				}
			}
		})
	}
}

// copyTree copies a stopped server's data directory, file by file (new
// inodes, as another disk or a recreated volume gives).
func copyTree(t *testing.T, from, to string) {
	t.Helper()
	if err := os.MkdirAll(to, 0o700); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(from)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		src, dst := filepath.Join(from, e.Name()), filepath.Join(to, e.Name())
		if e.IsDir() {
			copyTree(t, src, dst)
			continue
		}
		if !e.Type().IsRegular() {
			continue
		}
		data, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// An older copy written in place (the same inode, no access removal since)
// and each way a database can lack a recorded head are restores; every row
// of the startup detection matrix still detects.
func TestRolledBackHeadIsARestore(t *testing.T) {
	t.Run("an older copy in place, no access removal", func(t *testing.T) {
		fx := newCredFx(t)
		_, device := fx.device(fx.ids[0])
		data := fx.copyDB()
		fx.commit(fx.ids[0])
		before := epochsOf(t, fx.s)
		id, _ := identityOf(filepath.Join(fx.dir, databaseName))
		fx.rollBack(data)
		after, _ := identityOf(filepath.Join(fx.dir, databaseName))
		if !id.sameFile(after) {
			t.Fatal("the copy was not written in place")
		}
		if !detected(t, before, fx.s) || !strings.Contains(fx.s.restoredBecause, "lacks commits") {
			t.Fatalf("an older copy in place was not detected: %q", fx.s.restoredBecause)
		}
		if !fx.works(device) {
			t.Fatal("no access removal since the copy, yet the device must sign in")
		}
	})
	edits := map[string]func(h map[string]logHead, account string){
		"a head with another digest": func(h map[string]logHead, a string) {
			r := h[a]
			r.Digest = hex.EncodeToString(bytes.Repeat([]byte{7}, 32))
			h[a] = r
		},
		"a head of a later epoch":       func(h map[string]logHead, a string) { r := h[a]; r.Epoch++; h[a] = r },
		"a head of another log":         func(h map[string]logHead, a string) { r := h[a]; r.LogID = contract.NewUUID(); h[a] = r },
		"an account the database lacks": func(h map[string]logHead, a string) { h[contract.NewUUID()] = h[a] },
	}
	for name, edit := range edits {
		t.Run(name, func(t *testing.T) {
			fx := newCredFx(t)
			before := epochsOf(t, fx.s)
			fx.s.Close()
			editState(t, fx.dir, func(st *restoreState) { edit(st.Heads, fx.ids[0]) })
			fx.open()
			if !detected(t, before, fx.s) {
				t.Fatal("not detected")
			}
		})
	}
	t.Run("the startup detection matrix", TestStartupDetectionMatrix)
}

// ---- the record of heads

// A write's answer goes out only after its head is in restore-state.json;
// a crash between the commit and the record is not a restore; commits that
// land together share one rewrite. The record's cost per committing request
// is measured.
func TestHeadRecordedBeforeAnswer(t *testing.T) {
	ctx := context.Background()
	t.Run("recorded before Write returns", func(t *testing.T) {
		fx := newCredFx(t)
		for i := 0; i < 5; i++ {
			seq, err := appendWithCallerRow(ctx, fx.s, fx.ids[i%2])
			if err != nil {
				t.Fatal(err)
			}
			if got := readState(t, fx.dir).Heads[fx.ids[i%2]].Seq; got != seq {
				t.Fatalf("commit %d answered with the record at seq %d", seq, got)
			}
		}
	})
	t.Run("a crash between the commit and the record", func(t *testing.T) {
		fx := newCredFx(t)
		before := epochsOf(t, fx.s)
		fx.s.hooks.beforeStateWrite = only("heads", errors.New("power cut"))
		seq, _ := appendWithCallerRow(ctx, fx.s, fx.ids[0])
		if seq == 0 {
			t.Fatal("the commit did not happen")
		}
		fx.s.Close()
		fx.open()
		if detected(t, before, fx.s) {
			t.Fatal("a database ahead of the record was taken for a restore")
		}
		if got := readState(t, fx.dir).Heads[fx.ids[0]].Seq; got != seq {
			t.Fatalf("the start recorded seq %d, want %d", got, seq)
		}
	})
	t.Run("commits that land together share one rewrite", func(t *testing.T) {
		// Commits serialize in the observer's gate otherwise.
		prev := commitObserver.Swap(nil)
		defer commitObserver.Store(prev)
		fx := newCredFx(t)
		held, release := make(chan struct{}), make(chan struct{})
		writes := 0
		fx.s.hooks.beforeStateWrite = func(phase string) error {
			if phase == "heads" {
				writes++
				if writes == 1 {
					close(held)
					<-release
				}
			}
			return nil
		}
		const together = 4
		errs := make(chan error, together+1)
		check := func(account string, seq int64, err error) {
			if err == nil {
				if got := readState(t, fx.dir).Heads[account].Seq; got < seq {
					err = errors.New("a commit was answered before its head was recorded")
				}
			}
			errs <- err
		}
		go func() { seq, err := appendWithCallerRow(ctx, fx.s, fx.ids[0]); check(fx.ids[0], seq, err) }()
		<-held
		gen := fx.s.writeGen.Load()
		for i := 0; i < together; i++ {
			go func() { seq, err := appendWithCallerRow(ctx, fx.s, fx.ids[1]); check(fx.ids[1], seq, err) }()
		}
		// Every later commit has committed and waits for the record.
		for {
			fx.s.meta.postMu.Lock()
			posted := fx.s.meta.postedGen
			fx.s.meta.postMu.Unlock()
			if posted >= gen+together {
				break
			}
			time.Sleep(time.Millisecond)
		}
		close(release)
		for i := 0; i < together+1; i++ {
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
		}
		if writes != 2 {
			t.Fatalf("%d rewrites for one held commit and %d that landed together, want 2", writes, together)
		}
	})
	t.Run("a commit beside an access removal's first phase", func(t *testing.T) {
		// A push commits; before its record, a revocation writes its first
		// phase and then fails before its commit. The push is answered
		// with its head recorded.
		prev := commitObserver.Swap(nil)
		defer commitObserver.Store(prev)
		fx := newCredFx(t)
		install, _ := fx.device(fx.ids[1])
		committed, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		fx.s.hooks.afterCommit = func() {
			once.Do(func() {
				close(committed)
				<-release
			})
		}
		type result struct {
			seq int64
			err error
		}
		done := make(chan result, 1)
		go func() {
			seq, err := appendWithCallerRow(ctx, fx.s, fx.ids[0])
			done <- result{seq, err}
		}()
		<-committed
		fx.s.hooks.beforeCommit = func() error { return errors.New("the revocation fails before its commit") }
		if err := fx.s.Write(ctx, func(w *WriteTx) error { return w.Account(fx.ids[1]).RevokeInstallation(install) }); err == nil {
			t.Fatal("the revocation committed")
		}
		fx.s.hooks.beforeCommit = nil
		close(release)
		r := <-done
		if r.err != nil {
			t.Fatal(r.err)
		}
		if got := readState(t, fx.dir).Heads[fx.ids[0]].Seq; got != r.seq {
			t.Fatalf("commit %d answered with the record at seq %d", r.seq, got)
		}
	})
	t.Run("cost per committing request", func(t *testing.T) {
		fx := newCredFx(t)
		var spent time.Duration
		var start time.Time
		fx.s.hooks.beforeStateWrite = func(string) error { start = time.Now(); return nil }
		fx.s.hooks.afterStateWrite = func(string) error { spent += time.Since(start); return nil }
		const n = 100
		begin := time.Now()
		for i := 0; i < n; i++ {
			if _, err := appendWithCallerRow(ctx, fx.s, fx.ids[i%2]); err != nil {
				t.Fatal(err)
			}
		}
		total := time.Since(begin)
		t.Logf("heads record: %v per commit of %v (%d commits)", spent/n, total/n, n)
	})
}

// ---- re-establishment

// Each check refuses an absent credential: an ended hash, a revoked or
// superseded installation, another nonce hash, a changed credentials
// version, a disabled or deleted account, a claimed revision below the floor
// or above the database's, and an expired web session.
func TestReestablishRefusals(t *testing.T) {
	cases := []struct {
		name   string
		refuse func(fx *credFx, account, install, secret string)
	}{
		{"none (it is re-established)", nil},
		{"an ended_credentials hash", func(fx *credFx, a, i, secret string) {
			fx.write(func(w *WriteTx) error {
				return w.recordEnded(auth.HashCredential(secret), a, "device", i, nil, 1, "sign_out")
			})
		}},
		{"a revoked installation", func(fx *credFx, a, i, _ string) {
			fx.write(func(w *WriteTx) error { return w.Account(a).RevokeInstallation(i) })
		}},
		{"a superseded installation", func(fx *credFx, a, i, _ string) {
			next, _ := fx.installation(a, "ios")
			fx.write(func(w *WriteTx) error { return w.Account(a).Supersede(i, next) })
		}},
		{"another nonce hash", func(fx *credFx, a, i, _ string) {
			fx.write(func(w *WriteTx) error {
				_, err := w.tx.ExecContext(w.ctx, `UPDATE installations SET instance_nonce = ? WHERE install_id = ?`, contract.NewUUID(), i)
				return err
			})
		}},
		{"a changed credentials version", func(fx *credFx, a, _, _ string) {
			fx.write(func(w *WriteTx) error { return w.Account(a).SetPassword("other") })
		}},
		{"a disabled account", func(fx *credFx, a, _, _ string) {
			fx.write(func(w *WriteTx) error { return w.Account(a).SetState("disabled") })
		}},
		{"a deleted account", func(fx *credFx, a, _, _ string) {
			fx.write(func(w *WriteTx) error { return w.DeleteAccount(a) })
		}},
		{"a claimed revision below the floor", func(fx *credFx, _, _, _ string) {
			fx.write(func(w *WriteTx) error { return w.setCredentialFloor(fx.metaW(w) + 1) })
		}},
		{"a credential issued after the transition and unknown (a revision the database never reached)", func(fx *credFx, a, i, secret string) {
			c, _ := auth.ParseClaims(secret)
			c.AuthRevision++
			c.Random = auth.NewRandom()
			forged, _, _ := auth.IssueClaims(c, fx.s.credentialMACKey(c.KeyID))
			*fx.forged = forged
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := newCredFx(t)
			forged := ""
			fx.forged = &forged
			a := fx.ids[0]
			install, secret := fx.device(a)
			fx.dropRow(secret)
			if tc.refuse != nil {
				tc.refuse(fx, a, install, secret)
			}
			if forged != "" {
				secret = forged
			}
			if got := fx.works(secret); got != (tc.refuse == nil) {
				t.Fatalf("works: %v", got)
			}
		})
	}
	t.Run("an expired web session", func(t *testing.T) {
		fx := newCredFx(t)
		web, _ := fx.installation(fx.ids[0], "web")
		session := fx.issue(fx.ids[0], "web", web)
		fx.dropRow(session)
		fx.now = fx.now.Add(WebSessionLifetime)
		if fx.works(session) {
			t.Fatal("an expired session was re-established")
		}
	})
}

func (fx *credFx) metaW(w *WriteTx) int64 {
	r, err := w.authRevision()
	if err != nil {
		fx.t.Fatal(err)
	}
	return r
}

// A copy taken before a sign-in, started as intact, re-establishes that
// sign-in's credential at its first use, with no transition; a credential
// ended before the copy was taken stays refused.
func TestReestablishWithoutTransition(t *testing.T) {
	fx := newCredFx(t)
	a := fx.ids[0]
	_, ended := fx.device(a)
	fx.write(func(w *WriteTx) error { return w.Account(a).DeleteCredential(auth.HashCredential(ended)) })
	fx.commit(a)
	data := fx.copyDB()
	install, signedIn := fx.device(a)
	before := epochsOf(t, fx.s)
	fx.rollBack(data)
	if detected(t, before, fx.s) {
		t.Fatal("the copy was taken for a restore")
	}
	if fx.held(signedIn) {
		t.Fatal("the copy holds the sign-in")
	}
	if !fx.works(signedIn) || !fx.held(signedIn) {
		t.Fatal("the sign-in's credential was not re-established")
	}
	var nonce string
	fx.s.reader.QueryRow(`SELECT instance_nonce FROM installations WHERE install_id = ?`, install).Scan(&nonce)
	if !strings.HasPrefix(nonce, hashedNoncePrefix) {
		t.Fatalf("the installation's identity is %q", nonce)
	}
	if fx.works(ended) {
		t.Fatal("a credential ended before the copy came back")
	}
}

// After a detected restore with r_B = R, a web session whose claims have
// expired answers 401, whether it expired before the backup, after it (its
// row deleted then without an auth change) or was never in the backup; a
// kept row that has expired is deleted by the transition; an unexpired one
// issued after the backup is re-established, its row expiring at its
// claims' expires_at.
func TestWebExpiredSessionNotReestablished(t *testing.T) {
	fx := newCredFx(t)
	a := fx.ids[0]
	web := func() string {
		i, _ := fx.installation(a, "web")
		return fx.issue(a, "web", i)
	}
	expiredBefore := web()
	fx.now = fx.now.Add(10 * 24 * time.Hour)
	expiredAfter := web()
	fx.now = fx.now.Add(21 * 24 * time.Hour) // expiredBefore has expired
	fx.commit(a)
	data := fx.copyDB()
	fx.now = fx.now.Add(time.Hour)
	neverInBackup := web()
	fx.now = fx.now.Add(time.Hour)
	later := web()
	fx.now = fx.now.Add(10 * 24 * time.Hour) // expiredAfter has expired
	fx.write(func(w *WriteTx) error {
		_, err := w.DeleteIfExpired(auth.HashCredential(expiredAfter), w.nowMillis())
		return err
	})
	fx.commit(a)
	fx.now = fx.now.Add(20*24*time.Hour - 30*time.Minute) // neverInBackup has expired, later has not
	before := epochsOf(t, fx.s)
	revision := fx.meta(metaAuthRevision)
	fx.rollBack(data)
	if !detected(t, before, fx.s) || fx.meta(metaAuthRevision) != revision {
		t.Fatal("not a detected restore with r_B = R")
	}
	for name, s := range map[string]string{"expired before the backup": expiredBefore, "expired after it": expiredAfter} {
		if fx.held(s) {
			t.Errorf("the transition kept the expired row of the session %s", name)
		}
	}
	for name, s := range map[string]string{"expired before the backup": expiredBefore, "expired after it": expiredAfter, "never in the backup": neverInBackup} {
		if fx.works(s) {
			t.Errorf("a session %s works", name)
		}
	}
	if fx.held(neverInBackup) {
		t.Error("an expired session's row was put back")
	}
	if !fx.works(later) {
		t.Fatal("an unexpired session issued after the backup was not re-established")
	}
	c, _ := auth.ParseClaims(later)
	var expires int64
	fx.s.reader.QueryRow(`SELECT expires_at FROM auth_tokens WHERE token_hash = ?`, auth.HashCredential(later)).Scan(&expires)
	if expires != *c.ExpiresAt {
		t.Fatalf("the re-established row expires at %d, its claims at %d", expires, *c.ExpiresAt)
	}
}

// ---- the transition cases

// A detected restore with r_B = R keeps every credential: held ones stay
// and later ones are re-established. (Over HTTP, with the devices'
// recovery: internal/api.)
func TestDetectedRestoreWithoutRemovalKeepsEveryCredential(t *testing.T) {
	fx := newCredFx(t)
	_, before := fx.device(fx.ids[0])
	data := fx.copyDB()
	_, after := fx.device(fx.ids[1])
	fx.commit(fx.ids[0])
	key := fx.credentialKey()
	epochs := epochsOf(t, fx.s)
	fx.rollBack(data)
	if !detected(t, epochs, fx.s) {
		t.Fatal("not detected")
	}
	if !fx.works(before) || !fx.works(after) || !bytes.Equal(key, fx.credentialKey()) {
		t.Fatal("a restore with no access removal since signed a device out")
	}
}

// A revocation, a sign-out and a password change after the backup (r_B <
// R, the journal covering the backup): what they removed answers 401,
// whether its row is in the backup or not, and the revoked device stays
// out; everything else, before or after the removals, is kept or
// re-established. A disable and a deletion after the backup refuse every
// credential of the account issued before them.
func TestRestoreAfterRemovalKeepsOnlySafe(t *testing.T) {
	t.Run("a revocation, a sign-out and a password change", func(t *testing.T) {
		fx := newCredFx(t)
		a, b := fx.ids[0], fx.ids[1]
		_, kept := fx.device(a)
		revokedInstall, revoked := fx.device(a)
		web, _ := fx.installation(a, "web")
		signedOut := fx.issue(a, "web", web)
		_, otherAccount := fx.device(b)
		data := fx.copyDB()
		_, laterKept := fx.device(a)
		laterInstall, laterRevoked := fx.device(a)
		fx.write(func(w *WriteTx) error { return w.Account(a).RevokeInstallation(revokedInstall) })
		fx.write(func(w *WriteTx) error { return w.Account(a).RevokeInstallation(laterInstall) })
		fx.write(func(w *WriteTx) error { return w.Account(a).DeleteCredential(auth.HashCredential(signedOut)) })
		fx.write(func(w *WriteTx) error { return w.Account(b).SetPassword("new") })
		_, afterLast := fx.device(a)
		key := fx.credentialKey()
		fx.rollBack(data)
		if !bytes.Equal(key, fx.credentialKey()) {
			t.Fatal("credential.key was replaced although the journal covers the backup")
		}
		want := map[string]bool{"kept": true, "revoked": false, "signed out": false, "the other account's (password changed)": false,
			"issued after the backup": true, "issued after the backup and revoked": false, "issued after the last removal": true}
		got := map[string]string{"kept": kept, "revoked": revoked, "signed out": signedOut, "the other account's (password changed)": otherAccount,
			"issued after the backup": laterKept, "issued after the backup and revoked": laterRevoked, "issued after the last removal": afterLast}
		for i := 0; i < 2; i++ {
			for name, secret := range got {
				if fx.works(secret) != want[name] {
					t.Errorf("start %d: %s works: %v", i+1, name, !want[name])
				}
			}
			var revokedAt *int64
			fx.s.reader.QueryRow(`SELECT revoked_at FROM installations WHERE install_id = ?`, revokedInstall).Scan(&revokedAt)
			if revokedAt == nil {
				t.Error("the revoked installation is not revoked after the restore")
			}
			fx.restart()
		}
	})
	for _, removal := range []string{"disable", "delete"} {
		t.Run("a "+removal, func(t *testing.T) {
			fx := newCredFx(t)
			a, b := fx.ids[0], fx.ids[1]
			_, before := fx.device(b)
			_, kept := fx.device(a)
			data := fx.copyDB()
			_, later := fx.device(b)
			fx.write(func(w *WriteTx) error {
				if removal == "disable" {
					return w.Account(b).SetState("disabled")
				}
				return w.DeleteAccount(b)
			})
			fx.rollBack(data)
			for name, secret := range map[string]string{"from before the backup": before, "issued after the backup": later} {
				if fx.works(secret) {
					t.Errorf("a credential %s of the account outlives its %s", name, removal)
				}
			}
			if !fx.works(kept) {
				t.Error("another account's device must sign in")
			}
		})
	}
}

// No transition case changes a credentials version; a credential issued
// after a password change the restore rolled back answers 401.
func TestTransitionNeverChangesCredentialsVersion(t *testing.T) {
	t.Run("detected, r_B = R", func(t *testing.T) {
		fx := newCredFx(t)
		data := fx.copyDB()
		fx.commit(fx.ids[0])
		fx.rollBack(data)
		if fx.version(fx.ids[0]) != 1 || fx.version(fx.ids[1]) != 1 {
			t.Fatal("a version changed")
		}
	})
	t.Run("detected, a password change rolled back", func(t *testing.T) {
		fx := newCredFx(t)
		a := fx.ids[0]
		data := fx.copyDB()
		fx.write(func(w *WriteTx) error { return w.Account(a).SetPassword("new") })
		_, afterChange := fx.device(a)
		if !fx.works(afterChange) || fx.version(a) != 2 {
			t.Fatal("setup")
		}
		fx.rollBack(data)
		if fx.version(a) != 1 || fx.version(fx.ids[1]) != 1 {
			t.Fatalf("versions %d, %d after the restore", fx.version(a), fx.version(fx.ids[1]))
		}
		if fx.works(afterChange) {
			t.Fatal("a credential issued after a password change the restore rolled back works")
		}
	})
	t.Run("the restore command", func(t *testing.T) {
		fx := newCredFx(t)
		a := fx.ids[0]
		backup, bundle := fx.backupAndBundle()
		fx.write(func(w *WriteTx) error { return w.Account(a).SetPassword("new") })
		fx.restoreCommand(fx.dir, backup, bundle)
		if fx.version(a) != 2 || fx.version(fx.ids[1]) != 1 {
			t.Fatalf("versions %d, %d after the restore command", fx.version(a), fx.version(fx.ids[1]))
		}
	})
	t.Run("onto an empty data directory", func(t *testing.T) {
		fx := newCredFx(t)
		backup, bundle := fx.backupAndBundle()
		fx.restoreCommand(filepath.Join(t.TempDir(), "new"), backup, bundle)
		if fx.version(fx.ids[0]) != 1 || fx.version(fx.ids[1]) != 1 {
			t.Fatal("a version changed")
		}
	})
}

// In each transition case a stop and start right after it detects nothing,
// and the credentials issued after it carry a revision at or above the
// credential floor: max(r_B, R) where credentials are kept or carried, one
// above where they are deleted, r_B where the journal is applied.
func TestTransitionAuthRevisionNoFalseRestore(t *testing.T) {
	type outcome struct{ floor, revision int64 }
	cases := []struct {
		name string
		run  func(fx *credFx) (rB, r int64, want func(rB, r int64) outcome)
	}{
		{"kept (detected, r_B = R)", func(fx *credFx) (int64, int64, func(int64, int64) outcome) {
			data := fx.copyDB()
			rB := fx.meta(metaAuthRevision)
			fx.commit(fx.ids[0])
			fx.rollBack(data)
			return rB, rB, func(rB, r int64) outcome { return outcome{max(rB, r), max(rB, r)} }
		}},
		{"carried (the restore command)", func(fx *credFx) (int64, int64, func(int64, int64) outcome) {
			backup, bundle := fx.backupAndBundle()
			rB := fx.meta(metaAuthRevision)
			_, d := fx.device(fx.ids[0])
			fx.write(func(w *WriteTx) error { return w.Account(fx.ids[0]).DeleteCredential(auth.HashCredential(d)) })
			r := fx.meta(metaAuthRevision)
			fx.restoreCommand(fx.dir, backup, bundle)
			return rB, r, func(rB, r int64) outcome { return outcome{max(rB, r), max(rB, r)} }
		}},
		{"journal applied (detected, r_B < R)", func(fx *credFx) (int64, int64, func(int64, int64) outcome) {
			data := fx.copyDB()
			rB := fx.meta(metaAuthRevision)
			_, d := fx.device(fx.ids[0])
			fx.write(func(w *WriteTx) error { return w.Account(fx.ids[0]).DeleteCredential(auth.HashCredential(d)) })
			r := fx.meta(metaAuthRevision)
			fx.rollBack(data)
			return rB, r, func(rB, r int64) outcome { return outcome{rB, max(rB, r) + 1} }
		}},
		{"deleted (no restore-state.json)", func(fx *credFx) (int64, int64, func(int64, int64) outcome) {
			rB := fx.meta(metaAuthRevision)
			fx.s.Close()
			os.Remove(filepath.Join(fx.dir, stateName))
			fx.open()
			return rB, 0, func(rB, r int64) outcome { return outcome{max(rB, r) + 1, max(rB, r) + 1} }
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := newCredFx(t)
			rB, r, want := tc.run(fx)
			w := want(rB, r)
			if got := (outcome{fx.meta(metaCredentialFloor), fx.meta(metaAuthRevision)}); got != w {
				t.Fatalf("floor and revision %+v, want %+v (r_B %d, R %d)", got, w, rB, r)
			}
			_, issued := fx.device(fx.ids[0])
			if c, _ := auth.ParseClaims(issued); c.AuthRevision < w.floor {
				t.Fatalf("a credential issued after the transition claims %d, below the floor %d", c.AuthRevision, w.floor)
			}
			before := epochsOf(t, fx.s)
			fx.restart()
			if detected(t, before, fx.s) {
				t.Fatalf("a start right after the transition detected a restore: %q", fx.s.restoredBecause)
			}
			if !fx.works(issued) {
				t.Fatal("a credential issued after the transition does not work")
			}
			fx.dropRow(issued)
			if !fx.works(issued) {
				t.Fatal("a credential issued after the transition is not re-established")
			}
		})
	}
}

// ---- the restore command

// With the pre-restore database readable, its tokens, sessions, ended
// credentials and revocations are carried: nobody signs in, also across a
// removal after the backup; an installation made after the backup is carried
// as an identity.
func TestRestoreCommandCarriesCredentials(t *testing.T) {
	fx := newCredFx(t)
	a, b := fx.ids[0], fx.ids[1]
	_, kept := fx.device(a)
	revokedInstall, revoked := fx.device(a)
	web, _ := fx.installation(a, "web")
	session := fx.issue(a, "web", web)
	backup, bundle := fx.backupAndBundle()
	laterInstall, later := fx.device(b)
	ntp1, hash := earlierCredential() // an earlier server's token, issued after the backup
	fx.write(func(w *WriteTx) error { return w.Account(b).InsertCredential(hash, "device", laterInstall, nil) })
	_, signedOut := fx.device(a)
	fx.write(func(w *WriteTx) error { return w.Account(a).DeleteCredential(auth.HashCredential(signedOut)) })
	fx.write(func(w *WriteTx) error { return w.Account(a).RevokeInstallation(revokedInstall) })
	rep := fx.restoreCommand(fx.dir, backup, bundle)
	if !rep.SignInsKept {
		t.Fatalf("report %+v", rep)
	}
	for i := 0; i < 2; i++ {
		for name, s := range map[string]string{"kept": kept, "session": session, "issued after the backup": later, "an earlier server's, issued after the backup": ntp1} {
			if !fx.held(s) || !fx.works(s) {
				t.Errorf("start %d: the %s credential must sign in again", i+1, name)
			}
		}
		for name, s := range map[string]string{"revoked": revoked, "signed out": signedOut} {
			if fx.works(s) {
				t.Errorf("start %d: the %s credential works", i+1, name)
			}
		}
		if fx.endedCause(signedOut) != "sign_out" || fx.endedCause(revoked) != "revoke" {
			t.Errorf("ended credentials not carried: %q, %q", fx.endedCause(signedOut), fx.endedCause(revoked))
		}
		var name, cause string
		fx.s.reader.QueryRow(`SELECT name FROM installations WHERE install_id = ?`, laterInstall).Scan(&name)
		fx.s.reader.QueryRow(`SELECT COALESCE(revoke_cause, '') FROM installations WHERE install_id = ?`, revokedInstall).Scan(&cause)
		if name != "n" || cause != "revoke" {
			t.Errorf("installations: %q, %q", name, cause)
		}
		fx.restart()
	}
}

// The restore command carrying credentials from a pre-restore database at
// R > r_B leaves the auth revision at R and every carried login's
// credentials version unchanged; the next start detects nothing; a
// credential issued between the restore and that start is accepted; carried
// and re-established credentials match their logins.
func TestRestoreCommandPreservesAuthAndCredentialsVersion(t *testing.T) {
	fx := newCredFx(t)
	a := fx.ids[0]
	backup, bundle := fx.backupAndBundle()
	rB := fx.meta(metaAuthRevision)
	_, removed := fx.device(a)
	fx.write(func(w *WriteTx) error { return w.Account(a).DeleteCredential(auth.HashCredential(removed)) })
	fx.write(func(w *WriteTx) error { return w.Account(a).SetPassword("changed") })
	_, carried := fx.device(a)
	r := fx.meta(metaAuthRevision)
	versions := map[string]int64{a: fx.version(a), fx.ids[1]: fx.version(fx.ids[1])}
	if r <= rB {
		t.Fatal("setup: R is not above r_B")
	}
	fx.restoreCommand(fx.dir, backup, bundle)
	if got := fx.meta(metaAuthRevision); got != r {
		t.Fatalf("auth revision %d after the restore command, want R = %d", got, r)
	}
	for id, v := range versions {
		if fx.version(id) != v {
			t.Fatalf("a carried login's credentials version changed: %d, want %d", fx.version(id), v)
		}
	}
	_, issued := fx.device(a)
	before := epochsOf(t, fx.s)
	fx.restart()
	if detected(t, before, fx.s) {
		t.Fatalf("the start after the restore command detected a restore: %q", fx.s.restoredBecause)
	}
	if !fx.works(issued) || !fx.works(carried) {
		t.Fatal("a credential issued between the restore and the start, or a carried one, does not work")
	}
	fx.dropRow(carried)
	if !fx.works(carried) {
		t.Fatal("a carried credential is not re-established")
	}
}

// A restore with the key bundle onto an empty data directory deletes every
// credential the backup held, has a new credential.key and a floor of
// r_B + 1: a token from before the backup and one issued after it and
// revoked later answer 401, at first use and after a restart; a credential
// issued after the restore works and survives a restart.
func TestRestoreOntoEmptyConfigSignsIn(t *testing.T) {
	fx := newCredFx(t)
	a := fx.ids[0]
	_, before := fx.device(a)
	backup, bundle := fx.backupAndBundle()
	rB := fx.meta(metaAuthRevision)
	oldKey := fx.credentialKey()
	_, first := fx.device(a)
	fx.write(func(w *WriteTx) error { return w.Account(a).DeleteCredential(auth.HashCredential(first)) })
	laterInstall, later := fx.device(a)
	if c, _ := auth.ParseClaims(later); c.AuthRevision <= rB {
		t.Fatal("setup: the later token does not claim a revision above the backup's")
	}
	fx.write(func(w *WriteTx) error { return w.Account(a).RevokeInstallation(laterInstall) })
	rep := fx.restoreCommand(filepath.Join(t.TempDir(), "new"), backup, bundle)
	if rep.SignInsKept {
		t.Fatal("the report says sign-ins were kept")
	}
	var n int
	fx.s.reader.QueryRow(`SELECT COUNT(*) FROM auth_tokens`).Scan(&n)
	if n != 0 {
		t.Fatalf("%d credentials of the backup kept", n)
	}
	if bytes.Equal(oldKey, fx.credentialKey()) {
		t.Fatal("the restored server has the old credential.key")
	}
	if got := fx.meta(metaCredentialFloor); got != rB+1 {
		t.Fatalf("credential floor %d, want r_B + 1 = %d", got, rB+1)
	}
	_, after := fx.device(a)
	for i := 0; i < 2; i++ {
		if fx.works(before) || fx.works(later) {
			t.Fatalf("start %d: a credential from before the restore works", i+1)
		}
		if !fx.works(after) {
			t.Fatalf("start %d: a credential issued after the restore does not work", i+1)
		}
		fx.restart()
	}
}

// ---- deletions and revocations across every restore path

// A token issued after backup B and then revoked, and one signed out,
// answer 401 after B is restored by each path, and after a restart.
func TestRevokedAfterBackupStaysRevokedOnEveryRestorePath(t *testing.T) {
	paths := []string{"the restore command", "the restore command undoing a Replace", "a detected restore with r_B < R",
		"onto an empty data directory", "restore-state.json lost, credential.key kept"}
	for _, path := range paths {
		t.Run(path, func(t *testing.T) {
			fx := newCredFx(t)
			a := fx.ids[0]
			data := fx.copyDB()
			backup, bundle := fx.backupAndBundle()
			if path == "the restore command undoing a Replace" {
				backup, _ = fx.replace(a, "") // its pre-replace backup
			}
			// A removal first, so the later credentials claim a revision
			// above the backup's.
			_, first := fx.device(a)
			fx.write(func(w *WriteTx) error { return w.Account(a).DeleteCredential(auth.HashCredential(first)) })
			revokedInstall, revoked := fx.device(a)
			_, signedOut := fx.device(a)
			if c, _ := auth.ParseClaims(revoked); c.AuthRevision <= fx.metaOf(data) {
				t.Fatal("setup: the later credentials do not claim a revision above the backup's")
			}
			fx.write(func(w *WriteTx) error { return w.Account(a).RevokeInstallation(revokedInstall) })
			fx.write(func(w *WriteTx) error { return w.Account(a).DeleteCredential(auth.HashCredential(signedOut)) })
			switch path {
			case "the restore command":
				fx.restoreCommand(fx.dir, backup, bundle)
			case "the restore command undoing a Replace":
				fx.restoreCommand(fx.dir, backup, bundle)
			case "a detected restore with r_B < R":
				fx.rollBack(data)
			case "onto an empty data directory":
				fx.restoreCommand(filepath.Join(t.TempDir(), "new"), backup, bundle)
			case "restore-state.json lost, credential.key kept":
				fx.s.Close()
				os.Remove(filepath.Join(fx.dir, stateName))
				writeInPlace(t, fx.dir, data)
				fx.open()
			}
			for i := 0; i < 2; i++ {
				if fx.works(revoked) || fx.works(signedOut) {
					t.Fatalf("start %d: a credential revoked or signed out after the backup works", i+1)
				}
				fx.restart()
			}
		})
	}
}

// metaOf reads the auth revision of a database copy.
func (fx *credFx) metaOf(data []byte) int64 {
	fx.t.Helper()
	path := filepath.Join(fx.t.TempDir(), "copy.db")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		fx.t.Fatal(err)
	}
	db, err := openReadOnly(path)
	if err != nil {
		fx.t.Fatal(err)
	}
	defer db.Close()
	f, err := readDBFacts(context.Background(), db)
	if err != nil {
		fx.t.Fatal(err)
	}
	return f.authRevision
}

// ---- credential.key

// No backup and no key bundle holds credential.key; a stopped data folder
// moved to another disk keeps every credential, a lost row included; a start
// that finds no credential.key writes one before issuing anything, the
// credentials the database holds keep working and an absent one answers 401.
func TestCredentialKeyStaysWithDataDirectory(t *testing.T) {
	fx := newCredFx(t)
	a := fx.ids[0]
	_, device := fx.device(a)
	_, lost := fx.device(a)
	key := fx.credentialKey()
	info, err := fx.s.Backup(context.Background(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Every file of the backup folder.
	var raw []byte
	entries, err := os.ReadDir(info.Path)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(info.Path, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		raw = append(raw, data...)
	}
	decoded := decodedBackup(t, info.Path)
	bundlePath := filepath.Join(t.TempDir(), "keys.json")
	if err := fx.s.ExportKeys(context.Background(), bundlePath, []byte(fixturePass)); err != nil {
		t.Fatal(err)
	}
	sealedBundle, _ := os.ReadFile(bundlePath)
	opened, err := keys.Open(sealedBundle, []byte(fixturePass))
	if err != nil {
		t.Fatal(err)
	}
	plain := append(append([]byte{}, opened.SecretsKey...), sealedBundle...)
	for _, k := range opened.ReceiptKeys {
		plain = append(plain, k.Key...)
	}
	for name, data := range map[string][]byte{"the backup folder's files": raw, "the backup's database": decoded, "the key bundle": plain} {
		if bytes.Contains(data, key) || bytes.Contains(data, []byte(base64.StdEncoding.EncodeToString(key))) ||
			bytes.Contains(data, []byte(hex.EncodeToString(key))) || bytes.Contains(data, []byte(credentialKeyName)) {
			t.Errorf("%s holds credential.key", name)
		}
	}
	// Moved while stopped, a lost row included.
	fx.dropRow(lost)
	fx.s.Close()
	moved := filepath.Join(t.TempDir(), "moved")
	copyTree(t, fx.dir, moved)
	os.RemoveAll(fx.dir)
	fx.dir = moved
	fx.open()
	if !fx.works(device) || !fx.works(lost) {
		t.Fatal("a moved data folder lost a credential")
	}
	// No credential.key at a start.
	_, absent := fx.device(a)
	fx.dropRow(absent)
	fx.s.Close()
	os.Remove(filepath.Join(fx.dir, credentialKeyName))
	fx.open()
	if k := fx.credentialKey(); len(k) != 32 || bytes.Equal(k, key) {
		t.Fatal("the start did not write a new credential.key")
	}
	if !fx.works(device) {
		t.Fatal("a credential the database holds stopped working")
	}
	if fx.works(absent) {
		t.Fatal("an absent credential was re-established under the new key")
	}
}

// decodedBackup is a compressed backup's database bytes (gunzip -c).
func decodedBackup(t *testing.T, path string) []byte {
	t.Helper()
	f, err := os.Open(BackupMainFile(path))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// ---- the auth-journal input: one test per case

// The journal covers r_B and holds no All entry: credential.key stays, the
// journal's later entries are applied, and their removals are persisted
// (ended credentials, the installation's revocation, the account's floor),
// so re-establishment honours them.
func TestJournalCoveringTheBackupKeepsTheKey(t *testing.T) {
	fx := newCredFx(t)
	a, b := fx.ids[0], fx.ids[1]
	data := fx.copyDB()
	install, revoked := fx.device(a)
	_, signedOut := fx.device(a)
	_, other := fx.device(b)
	_, kept := fx.device(a)
	fx.write(func(w *WriteTx) error { return w.Account(a).RevokeInstallation(install) })
	fx.write(func(w *WriteTx) error { return w.Account(a).DeleteCredential(auth.HashCredential(signedOut)) })
	fx.write(func(w *WriteTx) error { return w.Account(b).SetState("disabled") })
	removal := fx.meta(metaAuthRevision)
	key := fx.credentialKey()
	fx.rollBack(data)
	if !bytes.Equal(key, fx.credentialKey()) {
		t.Fatal("credential.key replaced")
	}
	// Persisted: the entries' credentials ended (those the copy never held
	// included), the account's floor.
	if fx.endedCause(revoked) != "revoke" || fx.endedCause(signedOut) != "sign_out" {
		t.Fatalf("ended: %q, %q", fx.endedCause(revoked), fx.endedCause(signedOut))
	}
	var floor int64
	fx.s.reader.QueryRow(`SELECT floor FROM credential_floors WHERE account_id = ?`, b).Scan(&floor)
	if floor != removal {
		t.Fatalf("account floor %d, want the disable's revision %d", floor, removal)
	}
	if fx.works(revoked) || fx.works(signedOut) || fx.works(other) {
		t.Fatal("a removed credential was re-established")
	}
	if !fx.works(kept) {
		t.Fatal("an unaffected device must sign in")
	}
}

// The journal does not reach back to r_B: credential.key is replaced and
// every credential deleted.
func TestJournalNotCoveringRotatesTheKey(t *testing.T) {
	fx := newCredFx(t)
	a := fx.ids[0]
	_, before := fx.device(a)
	data := fx.copyDB()
	_, later := fx.device(a)
	_, removed := fx.device(a)
	fx.write(func(w *WriteTx) error { return w.Account(a).DeleteCredential(auth.HashCredential(removed)) })
	key := fx.credentialKey()
	fx.s.Close()
	editState(t, fx.dir, func(st *restoreState) { st.AuthJournal.From, st.AuthJournal.Entries = st.AuthRevision, nil })
	writeInPlace(t, fx.dir, data)
	fx.open()
	assertRotatedAndSignedOut(t, fx, key, before, later)
}

// There is no restore-state.json: credential.key is replaced and every
// credential deleted.
func TestNoRestoreStateRotatesTheKey(t *testing.T) {
	fx := newCredFx(t)
	_, before := fx.device(fx.ids[0])
	data := fx.copyDB()
	_, later := fx.device(fx.ids[0])
	key := fx.credentialKey()
	fx.s.Close()
	os.Remove(filepath.Join(fx.dir, stateName))
	writeInPlace(t, fx.dir, data)
	fx.open()
	assertRotatedAndSignedOut(t, fx, key, before, later)
}

// An entry the journal applies has All (an earlier transition signed
// everyone out): credential.key is replaced and every credential deleted.
func TestAllEntryRotatesTheKey(t *testing.T) {
	fx := newCredFx(t)
	_, before := fx.device(fx.ids[0])
	data := fx.copyDB()
	_, later := fx.device(fx.ids[0])
	_, removed := fx.device(fx.ids[0])
	fx.write(func(w *WriteTx) error { return w.Account(fx.ids[0]).DeleteCredential(auth.HashCredential(removed)) })
	key := fx.credentialKey()
	fx.s.Close()
	editState(t, fx.dir, func(st *restoreState) {
		st.AuthJournal.Entries = append(st.AuthJournal.Entries, authEntry{Revision: st.AuthRevision, All: true})
	})
	writeInPlace(t, fx.dir, data)
	fx.open()
	assertRotatedAndSignedOut(t, fx, key, before, later)
}

func assertRotatedAndSignedOut(t *testing.T, fx *credFx, key []byte, secrets ...string) {
	t.Helper()
	if bytes.Equal(key, fx.credentialKey()) {
		t.Fatal("credential.key was kept")
	}
	var n int
	fx.s.reader.QueryRow(`SELECT COUNT(*) FROM auth_tokens`).Scan(&n)
	if n != 0 {
		t.Fatalf("%d credentials kept", n)
	}
	for _, s := range secrets {
		if fx.works(s) {
			t.Fatal("a credential from before the transition works")
		}
	}
}

// An ended web session's record goes once its expiry has passed (its
// claims refuse it from then on), when the account's next credential ends;
// a device token's record stays.
func TestEndedWebSessionRecordsGoAfterTheirExpiry(t *testing.T) {
	fx := newCredFx(t)
	a := fx.ids[0]
	web, _ := fx.installation(a, "web")
	session := fx.issue(a, "web", web)
	_, device := fx.device(a)
	fx.write(func(w *WriteTx) error { return w.Account(a).DeleteCredential(auth.HashCredential(session)) })
	fx.write(func(w *WriteTx) error { return w.Account(a).DeleteCredential(auth.HashCredential(device)) })
	if fx.endedCause(session) != "sign_out" || fx.endedCause(device) != "sign_out" {
		t.Fatal("the sign-outs are not recorded")
	}
	fx.now = fx.now.Add(WebSessionLifetime + time.Hour)
	_, later := fx.device(a)
	fx.write(func(w *WriteTx) error { return w.Account(a).DeleteCredential(auth.HashCredential(later)) })
	if fx.endedCause(session) != "" {
		t.Error("an expired web session's record was kept")
	}
	if fx.endedCause(device) != "sign_out" {
		t.Error("a device token's record was dropped")
	}
}

// ---- the access-removal journal

// Metadata from before the journal (an auth revision, no journal), then the
// restore command, which keeps the credentials: the journal it leaves claims
// no revision it did not see, so a later rollback to a copy from before a
// revocation that metadata recorded without a journal does not bring the
// revoked device back.
func TestRestoreCommandClaimsNoJournalItDidNotSee(t *testing.T) {
	fx := newCredFx(t)
	a := fx.ids[0]
	install, revoked := fx.device(a)
	_, kept := fx.device(a)
	data := fx.copyDB()
	backup, bundle := fx.backupAndBundle()
	fx.write(func(w *WriteTx) error { return w.Account(a).RevokeInstallation(install) })
	fx.s.Close()
	editState(t, fx.dir, func(st *restoreState) { st.AuthJournal = nil })
	fx.restoreCommand(fx.dir, backup, bundle)
	if !fx.works(kept) || fx.works(revoked) {
		t.Fatal("setup: the restore command did not carry the credentials")
	}
	fx.rollBack(data)
	if fx.works(revoked) {
		t.Fatal("the device revoked before the restore command works again")
	}
}
