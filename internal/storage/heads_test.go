package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
)

// PROTOCOL §11.3: content-based restore detection by the recorded heads,
// and the access-removal journal that keeps devices signed in across a
// transition that lost no access removal.

func recordedHeadsOf(t *testing.T, s *Store) map[string]logHead {
	t.Helper()
	h, err := readHeads(context.Background(), s.reader)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// Every commit's heads are in the metadata when its Write returns, before
// anything is answered; a deleted account's head goes with it.
func TestEveryCommitRecordsItsHeadsBeforeWriteReturns(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, ids, _, _ := serverWithData(t, dir)
	check := func(what string) {
		t.Helper()
		if got, want := readState(t, dir).Heads, recordedHeadsOf(t, s); !maps.Equal(got, want) {
			t.Fatalf("%s: recorded %v, database %v", what, got, want)
		}
	}
	check("after the setup's commits")
	for i := 0; i < 3; i++ {
		if _, err := appendWithCallerRow(ctx, s, ids[i%len(ids)]); err != nil {
			t.Fatal(err)
		}
		check("after a commit")
	}
	createAccounts(t, s, 1)
	check("after an account was made")
	if err := s.Write(ctx, func(w *WriteTx) error { return w.DeleteAccount(ids[2]) }); err != nil {
		t.Fatal(err)
	}
	check("after an account was deleted")
	if err := s.Write(ctx, func(w *WriteTx) error { return w.RestoreTransition("test") }); err != nil {
		t.Fatal(err)
	}
	check("after a transition")
}

// A write that moves no head (an activity stamp, a sign-in) writes no
// metadata.
func TestAWriteThatMovesNoHeadWritesNoMetadata(t *testing.T) {
	ctx := context.Background()
	s, ids, install, _ := serverWithData(t, t.TempDir())
	writes := 0
	s.hooks.afterStateWrite = func(string) error { writes++; return nil }
	if err := s.Write(ctx, func(w *WriteTx) error { return w.Account(ids[0]).TouchInstallation(install, 42) }); err != nil {
		t.Fatal(err)
	}
	newToken(t, s, ids[1])
	if writes != 0 {
		t.Fatalf("%d metadata writes for writes that moved no head", writes)
	}
	if _, err := appendWithCallerRow(ctx, s, ids[0]); err != nil {
		t.Fatal(err)
	}
	if writes != 1 {
		t.Fatalf("%d metadata writes for one commit, want 1", writes)
	}
}

// Each way a database can lack a recorded head is detected; a database
// ahead of the record on the same chain is not.
func TestHeadsDetectWhatTheDatabaseLacks(t *testing.T) {
	other := hex.EncodeToString(bytes.Repeat([]byte{7}, 32))
	cases := []struct {
		name     string
		edit     func(heads map[string]logHead, account string)
		detected bool
	}{
		{"the record is behind the database", func(h map[string]logHead, a string) {
			r := h[a]
			r.Seq--
			r.Digest = "" // filled below from the log
			h[a] = r
		}, false},
		{"another commit at the recorded seq", func(h map[string]logHead, a string) { r := h[a]; r.Digest = other; h[a] = r }, true},
		{"a later seq than the database has", func(h map[string]logHead, a string) { r := h[a]; r.Seq++; h[a] = r }, true},
		{"a later epoch than the database has", func(h map[string]logHead, a string) { r := h[a]; r.Epoch++; h[a] = r }, true},
		{"another log", func(h map[string]logHead, a string) { r := h[a]; r.LogID = contract.NewUUID(); h[a] = r }, true},
		{"an account the database does not have", func(h map[string]logHead, a string) { h[contract.NewUUID()] = h[a] }, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			s, ids, _, token := serverWithData(t, dir)
			before := epochsOf(t, s)
			var earlier []byte
			if err := s.reader.QueryRow(`SELECT digest FROM log_commits WHERE account_id = ? AND seq = 1`, ids[0]).Scan(&earlier); err != nil {
				t.Fatal(err)
			}
			s.Close()
			editState(t, dir, func(st *restoreState) {
				tc.edit(st.Heads, ids[0])
				if r := st.Heads[ids[0]]; r.Digest == "" {
					r.Digest = hex.EncodeToString(earlier)
					st.Heads[ids[0]] = r
				}
			})
			s2 := openTest(t, config{dataDir: dir})
			if got := detected(t, before, s2); got != tc.detected {
				t.Fatalf("detected %v, want %v (%q)", got, tc.detected, s2.restoredBecause)
			}
			if tc.detected && s2.restoredBecause != "it lacks commits the server made" {
				t.Errorf("reason %q", s2.restoredBecause)
			}
			if !tokenWorks(t, s2, token) {
				t.Error("no access removal was lost, yet the device was signed out")
			}
			assertSettled(t, s2)
		})
	}
}

// A crash after a commit, before its heads reached the metadata: the
// database is ahead of the record, which is not a restore, and the next
// start records the heads.
func TestACrashBeforeTheHeadsAreRecordedIsNotARestore(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, ids, _, token := serverWithData(t, dir)
	before := epochsOf(t, s)
	s.hooks.beforeStateWrite = only("heads", errors.New("crash"))
	if _, err := appendWithCallerRow(ctx, s, ids[0]); err != nil {
		t.Fatal(err) // committed; its metadata write is lost
	}
	if maps.Equal(readState(t, dir).Heads, recordedHeadsOf(t, s)) {
		t.Fatal("the heads were recorded despite the crash")
	}
	s.Close()
	s2 := openTest(t, config{dataDir: dir})
	if detected(t, before, s2) || !tokenWorks(t, s2, token) {
		t.Fatalf("a crash before the heads were recorded was taken for a restore (%q)", s2.restoredBecause)
	}
	assertSettled(t, s2)
}

// A crash after an account's deletion committed, before the metadata was
// final: the deletion took the account's head out of the record before
// the commit, so its absence is not a lost account.
func TestADeletedAccountIsNotTakenForALostOne(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, ids, _, token := serverWithData(t, dir)
	s.hooks.beforeStateWrite = only("auth-final", errors.New("crash"))
	if err := s.Write(ctx, func(w *WriteTx) error { return w.DeleteAccount(ids[2]) }); err != nil {
		t.Fatal(err)
	}
	before := epochsOf(t, s)
	s.Close()
	s2 := openTest(t, config{dataDir: dir})
	if detected(t, before, s2) {
		t.Fatalf("a deleted account was taken for a lost one (%q)", s2.restoredBecause)
	}
	if !tokenWorks(t, s2, token) {
		t.Error("another account's device was signed out")
	}
	assertSettled(t, s2)
}

// Heads read by an earlier write transaction, finishing after a later one,
// never replace the later one's.
func TestAnEarlierTransactionNeverReplacesLaterHeads(t *testing.T) {
	m := &metaFile{dir: t.TempDir(), hooks: &hooks{}}
	if err := m.update("first", func(st *restoreState) { st.ServerID = contract.NewUUID() }); err != nil {
		t.Fatal(err)
	}
	later := map[string]logHead{"a": {LogID: "l", Epoch: 1, Seq: 5, Digest: "d5"}}
	earlier := map[string]logHead{"a": {LogID: "l", Epoch: 1, Seq: 4, Digest: "d4"}}
	if err := m.updateHeads("heads", 2, later, nil); err != nil {
		t.Fatal(err)
	}
	if err := m.updateHeads("heads", 1, earlier, nil); err != nil {
		t.Fatal(err)
	}
	if got := m.state().Heads; !maps.Equal(got, later) {
		t.Fatalf("heads %v, want the later transaction's %v", got, later)
	}
}

// A crash after a new account's first commit, before its head was
// recorded: the record holds the empty log (seq 0), which every database
// holds, so it is not a restore.
func TestACrashAfterAnAccountsFirstCommitIsNotARestore(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s := openTest(t, config{dataDir: dir})
	ids := createAccounts(t, s, 1)
	if got := readState(t, dir).Heads[ids[0]]; got.Seq != 0 {
		t.Fatalf("the new account's recorded head is at %d, want 0", got.Seq)
	}
	before := epochsOf(t, s)
	s.hooks.beforeStateWrite = only("heads", errors.New("crash"))
	if _, err := appendWithCallerRow(ctx, s, ids[0]); err != nil {
		t.Fatal(err) // committed; its metadata write is lost
	}
	s.Close()
	s2 := openTest(t, config{dataDir: dir})
	if detected(t, before, s2) {
		t.Fatalf("a crash after an account's first commit was taken for a restore (%q)", s2.restoredBecause)
	}
	assertSettled(t, s2)
}

// The heads an earlier write transaction read, written after a later
// transaction's access removal deleted an account's head, never put that
// head back.
func TestAnEarlierTransactionNeverPutsBackADeletedHead(t *testing.T) {
	m := &metaFile{dir: t.TempDir(), hooks: &hooks{}}
	both := map[string]logHead{"a": {LogID: "la", Epoch: 1, Seq: 3, Digest: "da"}, "b": {LogID: "lb", Epoch: 1, Seq: 2, Digest: "db"}}
	if err := m.update("first", func(st *restoreState) { st.ServerID = contract.NewUUID(); st.Heads = maps.Clone(both) }); err != nil {
		t.Fatal(err)
	}
	if err := m.updateFencing("auth-pending", 2, func(st *restoreState) { delete(st.Heads, "a") }); err != nil {
		t.Fatal(err)
	}
	if err := m.updateHeads("heads", 1, both, nil); err != nil { // the earlier transaction finishing late
		t.Fatal(err)
	}
	if _, ok := m.state().Heads["a"]; ok {
		t.Fatal("an earlier transaction put back the head the later one deleted")
	}
}

// ---- the journal

// accessFixture is a server whose first account has two devices, a
// browser handed off between two installations and a login; the second
// account has a device of its own.
type accessFixture struct {
	dir     string
	s       *Store
	ids     []string
	tokens  map[string][]byte // by name
	install map[string]string // by name
}

func newAccessFixture(t *testing.T) *accessFixture {
	t.Helper()
	ctx := context.Background()
	fx := &accessFixture{dir: t.TempDir(), tokens: map[string][]byte{}, install: map[string]string{}}
	fx.s, fx.ids, fx.install["phone"], fx.tokens["phone"] = serverWithData(t, fx.dir)
	fx.install["tablet"], fx.tokens["tablet"] = newToken(t, fx.s, fx.ids[0])
	fx.install["other"], fx.tokens["other"] = newToken(t, fx.s, fx.ids[1])
	from, to, nonce := contract.NewUUID(), contract.NewUUID(), contract.NewUUID()
	fx.install["browser"], fx.install["browser-next"] = from, to
	session := sha256.Sum256([]byte(contract.NewUUID()))
	fx.tokens["browser"] = session[:]
	if err := fx.s.Write(ctx, func(w *WriteTx) error {
		a := w.Account(fx.ids[0])
		if err := w.CreateLogin(fx.ids[0], "user", "user", "hash", true); err != nil {
			return err
		}
		for _, id := range []string{from, to} {
			if err := a.InsertInstallation(Installation{InstallID: id, InstanceNonce: nonce, Name: "browser", Platform: "web", AppVersion: "1",
				Capabilities: "[]"}); err != nil {
				return err
			}
		}
		if err := a.Supersede(from, to); err != nil {
			return err
		}
		return a.InsertCredential(session[:], "web", to, nil)
	}); err != nil {
		t.Fatal(err)
	}
	return fx
}

// The first account's credentials.
var firstAccountTokens = []string{"phone", "tablet", "browser"}

// After a database copy taken before an access removal is put back, exactly
// the credentials the removal took away (and every credential of an account
// whose access as a whole changed) fail; every other device and browser
// stays signed in.
func TestARestoreAcrossAnAccessRemovalSignsOutOnlyWhatItRemoved(t *testing.T) {
	cases := []struct {
		name    string
		removal func(fx *accessFixture) func(w *WriteTx) error
		dead    []string
	}{
		{"signing one browser out", func(fx *accessFixture) func(w *WriteTx) error {
			return func(w *WriteTx) error { return w.Account(fx.ids[0]).DeleteCredential(fx.tokens["browser"]) }
		}, []string{"browser"}},
		{"revoking an installation", func(fx *accessFixture) func(w *WriteTx) error {
			return func(w *WriteTx) error { return w.Account(fx.ids[0]).RevokeInstallation(fx.install["tablet"]) }
		}, []string{"tablet"}},
		{"revoking a superseded installation's credentials", func(fx *accessFixture) func(w *WriteTx) error {
			return func(w *WriteTx) error {
				a := w.Account(fx.ids[0])
				succ := contract.NewUUID()
				if err := a.InsertInstallation(Installation{InstallID: succ, InstanceNonce: contract.NewUUID(), Name: "phone", Platform: "ios",
					AppVersion: "1", Capabilities: "[]"}); err != nil {
					return err
				}
				if err := a.Supersede(fx.install["phone"], succ); err != nil {
					return err
				}
				return a.FinishSupersession(succ)
			}
		}, []string{"phone"}},
		{"ending a browser's handoffs at its sign-out", func(fx *accessFixture) func(w *WriteTx) error {
			return func(w *WriteTx) error {
				return w.Account(fx.ids[0]).DeleteWebSessionsOnSupersessionPath(fx.install["browser"])
			}
		}, []string{"browser"}},
		{"signing in again on an installation (its credential replaced)", func(fx *accessFixture) func(w *WriteTx) error {
			return func(w *WriteTx) error {
				a := w.Account(fx.ids[0])
				if err := a.DeleteInstallationCredentials(fx.install["tablet"]); err != nil {
					return err
				}
				return a.InsertCredential([]byte("a-new-credential-hash-0123456789"), "device", fx.install["tablet"], nil)
			}
		}, []string{"tablet"}},
		{"a password change", func(fx *accessFixture) func(w *WriteTx) error {
			return func(w *WriteTx) error { return w.Account(fx.ids[0]).SetPassword("new", fx.tokens["browser"]) }
		}, firstAccountTokens},
		{"a password reset", func(fx *accessFixture) func(w *WriteTx) error {
			return func(w *WriteTx) error { return w.Account(fx.ids[0]).SetPassword("new", nil) }
		}, firstAccountTokens},
		{"removing administrator", func(fx *accessFixture) func(w *WriteTx) error {
			return func(w *WriteTx) error { return w.Account(fx.ids[0]).SetAdmin(false) }
		}, firstAccountTokens},
		{"disabling", func(fx *accessFixture) func(w *WriteTx) error {
			return func(w *WriteTx) error { return w.Account(fx.ids[0]).SetState("disabled") }
		}, firstAccountTokens},
		{"deleting the account", func(fx *accessFixture) func(w *WriteTx) error {
			return func(w *WriteTx) error { return w.DeleteAccount(fx.ids[0]) }
		}, firstAccountTokens},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := newAccessFixture(t)
			for name, tok := range fx.tokens {
				if !tokenWorks(t, fx.s, tok) {
					t.Fatalf("%s's credential does not work before", name)
				}
			}
			before := epochsOf(t, fx.s)
			data := rawCopy(t, fx.s)
			if err := fx.s.Write(context.Background(), tc.removal(fx)); err != nil {
				t.Fatal(err)
			}
			fx.s.Close()
			writeInPlace(t, fx.dir, data) // the copy from before the removal
			s2 := openTest(t, config{dataDir: fx.dir})
			if !detected(t, before, s2) {
				t.Fatal("the rollback across the removal was not detected")
			}
			for name, tok := range fx.tokens {
				dead := false
				for _, d := range tc.dead {
					dead = dead || d == name
				}
				if works := tokenWorks(t, s2, tok); works == dead {
					t.Errorf("%s's credential works: %v, want %v", name, works, !dead)
				}
			}
			assertSettled(t, s2)
		})
	}
}

// A restore across an access removal the journal does not reach back to
// (metadata from before the journal, or one bounded since) signs every
// device and browser out.
func TestAJournalThatDoesNotReachBackSignsEveryoneOut(t *testing.T) {
	for _, name := range []string{"no journal", "a journal that starts later"} {
		t.Run(name, func(t *testing.T) {
			fx := newAccessFixture(t)
			data := rawCopy(t, fx.s)
			if err := fx.s.Write(context.Background(), func(w *WriteTx) error {
				return w.Account(fx.ids[0]).RevokeInstallation(fx.install["tablet"])
			}); err != nil {
				t.Fatal(err)
			}
			fx.s.Close()
			editState(t, fx.dir, func(st *restoreState) {
				if name == "no journal" {
					st.AuthJournal = nil
				} else {
					st.AuthJournal.From = st.AuthRevision
					st.AuthJournal.Entries = nil
				}
			})
			writeInPlace(t, fx.dir, data)
			s2 := openTest(t, config{dataDir: fx.dir})
			for name, tok := range fx.tokens {
				if tokenWorks(t, s2, tok) {
					t.Errorf("%s's credential survived a transition the journal cannot account for", name)
				}
			}
			assertSettled(t, s2)
			// The transition's sign-out is journaled: a later restore of the
			// same copy signs everyone out again.
			if j := readState(t, fx.dir).AuthJournal; j == nil || len(j.Entries) == 0 || !j.Entries[len(j.Entries)-1].All {
				t.Fatalf("journal %+v", j)
			}
		})
	}
}

// The journal keeps its newest revisions; the ones it drops are no longer
// covered, so a database older than them signs everyone out.
func TestTheJournalIsBounded(t *testing.T) {
	st := &restoreState{ServerID: "s"}
	for r := int64(1); r <= authJournalEntries+10; r++ {
		addToJournal(st, r, []authEntry{{Account: "a", Install: strings.Repeat("i", 3)}})
		st.AuthRevision = r
	}
	j := st.AuthJournal
	if len(j.Entries) != authJournalEntries || j.From != 10 || j.Entries[0].Revision != 11 {
		t.Fatalf("journal from %d with %d entries, first %d", j.From, len(j.Entries), j.Entries[0].Revision)
	}
	if loss := lostAccess(st, 9); !loss.All {
		t.Fatal("a revision the journal dropped is taken as covered")
	}
	if loss := lostAccess(st, 10); loss.All || len(loss.Entries) != authJournalEntries {
		t.Fatalf("revision 10: %+v", loss)
	}
	if loss := lostAccess(st, st.AuthRevision); loss.All || len(loss.Entries) != 0 {
		t.Fatalf("the current revision: %+v", loss)
	}
	if loss := lostAccess(nil, 0); !loss.All {
		t.Fatal("no metadata is taken as proof")
	}
}
