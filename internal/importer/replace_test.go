package importer

// PROTOCOL §17.16: Replace library through the runner: the fence, the
// pre-replace backup, publication of a new library, resumption after a crash
// at each step, and the anchor backup after publication.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/backupsched"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

const owner = "owner"

// withLogin gives the test account the login a replace is confirmed with.
func (e *env) withLogin() *env {
	e.t.Helper()
	if err := e.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		return tx.CreateLogin(e.account, owner, owner, "hash", false)
	}); err != nil {
		e.t.Fatal(err)
	}
	return e
}

// replaceRunner is a runner whose pre-replace backups go to their own
// folder, with free space reported by free (nil: plenty).
func (e *env) replaceRunner(t *testing.T, dir, backups string, free func(dir string) (int64, error)) *Runner {
	t.Helper()
	if free == nil {
		free = func(string) (int64, error) { return 1 << 40, nil }
	}
	return &Runner{Store: e.svc.Store, Service: e.svc, Dir: dir, BackupDir: backups, FreeBytes: free, OpenStaging: StagingOpener(e.svc.Store)}
}

// uploadReplace uploads a file as a replace of the account's library and
// finishes it confirmed.
func uploadReplace(t *testing.T, r *Runner, account string, data []byte, fingerprint string) storage.Import {
	t.Helper()
	ctx := context.Background()
	im, created, err := r.ReserveReplace(ctx, allow, account, "android_db", fingerprint, int64(len(data)), "AntennaPodBackup.db")
	if err != nil || !created || !im.Replaces || im.LogID == "" {
		t.Fatalf("reserve a replace: %+v %v %v", im, created, err)
	}
	if err := r.Chunk(ctx, allow, account, im.ImportID, 0, data); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Finish(ctx, allow, account, im.ImportID, Confirm{Username: owner, InstallID: ""}); err != nil {
		t.Fatal(err)
	}
	return im
}

func (e *env) head() storage.Head {
	e.t.Helper()
	var h storage.Head
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		var err error
		h, err = r.Account(e.account).Head()
		return err
	}); err != nil {
		e.t.Fatal(err)
	}
	return h
}

func (e *env) holds() bool {
	e.t.Helper()
	var held bool
	if err := e.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		var err error
		held, err = tx.Account(e.account).ImportHolds()
		return err
	}); err != nil {
		e.t.Fatal(err)
	}
	return held
}

func (e *env) decisionIDs() []string {
	e.t.Helper()
	var ids []string
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		for _, typ := range []string{"import.podcast", "import.episode", "import.manifest"} {
			rows, err := r.Account(e.account).DecisionsOf(typ)
			if err != nil {
				return err
			}
			for _, d := range rows {
				ids = append(ids, d.DecisionID)
			}
		}
		return nil
	}); err != nil {
		e.t.Fatal(err)
	}
	slices.Sort(ids)
	return ids
}

// preReplaceBackups lists the backup folders in dir with their manifests.
func (e *env) preReplaceBackups(dir string) []storage.Manifest {
	e.t.Helper()
	var out []storage.Manifest
	for _, m := range e.svc.Store.BackupManifests(context.Background(), dir) {
		if m.Kind == storage.BackupPreReplace {
			out = append(out, m)
		}
	}
	return out
}

func libraryOf(m storage.Manifest, account string) storage.BackupLibrary {
	for _, l := range m.Libraries {
		if l.AccountID == account {
			return l
		}
	}
	return storage.BackupLibrary{}
}

func atHead(l storage.BackupLibrary, h storage.Head) bool {
	return l.LogID == h.LogID && l.Epoch == h.Epoch && l.HeadSeq == h.Seq && l.HeadDigest == hex.EncodeToString(h.Digest)
}

// A replace with the same file as the library's own import is a new import
// with new decision IDs; it publishes the same library under a new log_id.
// A retry of the replace in progress returns it; it publishes only once
// confirmed with the account's username.
func TestReplaceReimportSameFileNewImport(t *testing.T) {
	e := newEnv(t).withLogin()
	ctx := context.Background()
	data, fp := fileOf(t, fixtureDB)
	r := e.replaceRunner(t, filepath.Join(t.TempDir(), "imports"), t.TempDir(), nil)
	if err := r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Stop)
	first := upload(t, r, e.account, data, fp, "android_db")
	if done := waitFor(t, r, e.account, first.ImportID); done.Status != "published" {
		t.Fatalf("the first import: %+v", done)
	}
	before, decisions, records := e.head(), e.decisionIDs(), e.records()
	im, created, err := r.ReserveReplace(ctx, allow, e.account, "android_db", fp, int64(len(data)), "AntennaPodBackup.db")
	if err != nil || !created || im.ImportID == first.ImportID {
		t.Fatalf("a replace with the library's own file: %+v %v %v", im, created, err)
	}
	if again, created, err := r.ReserveReplace(ctx, allow, e.account, "android_db", fp, int64(len(data)), "AntennaPodBackup.db"); err != nil || created ||
		again.ImportID != im.ImportID {
		t.Fatalf("the replace again: %+v %v %v", again, created, err)
	}
	if _, _, err := r.Reserve(ctx, allow, e.account, "android_db", fp, int64(len(data)), "AntennaPodBackup.db"); !errors.Is(err, storage.ErrImportExists) {
		t.Fatalf("a plain import beside the replace: %v", err)
	}
	if err := r.Chunk(ctx, allow, e.account, im.ImportID, 0, data); err != nil {
		t.Fatal(err)
	}
	for _, wrong := range []string{"", "Owner", "someone"} {
		if _, err := r.Finish(ctx, allow, e.account, im.ImportID, Confirm{Username: wrong}); !errors.Is(err, ErrNotConfirmed) {
			t.Fatalf("finished with %q: %v", wrong, err)
		}
	}
	if _, err := r.Finish(ctx, allow, e.account, im.ImportID, Confirm{Username: owner}); err != nil {
		t.Fatal(err)
	}
	done := waitFor(t, r, e.account, im.ImportID)
	if done.Status != "published" || !strings.Contains(done.Result, `"episodes":58`) {
		t.Fatalf("the replace: %+v", done)
	}
	after := e.head()
	if after.LogID == before.LogID || after.LogID != im.LogID {
		t.Fatalf("the replaced library is %s, the earlier %s, the import's %s", after.LogID, before.LogID, im.LogID)
	}
	now := e.decisionIDs()
	if len(now) != len(decisions) {
		t.Fatalf("%d import decisions after the replace, %d before", len(now), len(decisions))
	}
	for _, id := range now {
		if _, found := slices.BinarySearch(decisions, id); found {
			t.Fatalf("the replace reused the decision ID %s", id)
		}
	}
	// The same library, under its own IDs: the same records of each kind.
	if got, want := recordKinds(e.records()), recordKinds(records); !maps.Equal(got, want) {
		t.Fatalf("records by kind after the replace %v, before %v", got, want)
	}
}

// recordKinds counts records by entity and field group.
func recordKinds(records map[string]map[string]any) map[string]int {
	out := map[string]int{}
	for k := range records {
		parts := strings.Split(k, "/")
		out[parts[0]+"/"+parts[len(parts)-1]]++
	}
	return out
}

// A crash at each step of a replace's publication: fenced, backing up,
// backed up. Until the next start the fence holds the account at H_pre and
// its library is unchanged; the start resumes and publishes exactly once,
// and every pre-replace backup holds H_pre. A start that cannot resume (the
// import's file gone) fails the import, which clears the fence and changes
// nothing.
func TestReplacePublicationAtomicEachPhase(t *testing.T) {
	data, fp := fileOf(t, fixtureDB)
	opml := []byte(`<?xml version="1.0"?><opml version="2.0"><body><outline type="rss" text="A" xmlUrl="https://example.com/a.xml"/></body></opml>`)
	for _, crash := range []string{"fenced", "backing up", "backed up", "the file gone"} {
		t.Run(crash, func(t *testing.T) {
			e := newEnv(t).withLogin()
			ctx := context.Background()
			dir, backups := filepath.Join(t.TempDir(), "imports"), t.TempDir()
			// The library to replace: an OPML import.
			first := e.replaceRunner(t, dir, backups, nil)
			if err := first.Start(ctx); err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256(opml)
			if done := waitFor(t, first, e.account, upload(t, first, e.account, opml, hex.EncodeToString(sum[:]), "opml").ImportID); done.Status != "published" {
				t.Fatalf("the library to replace: %+v", done)
			}
			first.Stop()
			pre, records := e.head(), e.records()

			var once sync.Once
			var r *Runner
			stop := func() { once.Do(func() { r.cancel() }) }
			free := func(d string) (int64, error) {
				if crash == "backing up" && d == backups {
					stop()
				}
				return 1 << 40, nil
			}
			r = e.replaceRunner(t, dir, backups, free)
			r.onPhase = func(_ string, p *Phase) {
				if p != nil && ((crash == "fenced" || crash == "the file gone") && p.Name == "backing_up" || crash == "backed up" && p.Name == "publishing") {
					stop()
				}
			}
			if err := r.Start(ctx); err != nil {
				t.Fatal(err)
			}
			im := uploadReplace(t, r, e.account, data, fp)
			// The crash: the runner's work ends where it stopped.
			deadline := time.Now().Add(time.Minute)
			for {
				r.mu.Lock()
				w := r.running[im.ImportID]
				r.mu.Unlock()
				if w == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("the replace did not stop")
				}
				time.Sleep(5 * time.Millisecond)
			}
			r.Stop()
			cur, err := r.Get(ctx, e.account, im.ImportID)
			if err != nil || cur.Status != "processing" || cur.Phase == "" || cur.PreHead == nil || cur.PreHead.Seq != pre.Seq {
				t.Fatalf("after the crash: %+v %v", cur, err)
			}
			if !e.holds() {
				t.Fatal("the fence does not hold after the crash")
			}
			if h := e.head(); h.LogID != pre.LogID || h.Seq != pre.Seq || len(e.records()) != len(records) {
				t.Fatalf("the library changed before publication: %+v", h)
			}
			if crash == "the file gone" {
				if err := os.Remove(r.filePath(im.ImportID)); err != nil {
					t.Fatal(err)
				}
			}
			next := e.replaceRunner(t, dir, backups, nil)
			if err := next.Start(ctx); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(next.Stop)
			done := waitFor(t, next, e.account, im.ImportID)
			if crash == "the file gone" {
				if done.Status != "failed" || e.holds() || e.head().LogID != pre.LogID || len(e.records()) != len(records) {
					t.Fatalf("a replace that cannot resume: %+v, fence %v", done, e.holds())
				}
				return
			}
			if done.Status != "published" || e.head().LogID != im.LogID || e.holds() {
				t.Fatalf("resumed: %+v, head %+v", done, e.head())
			}
			if n := len(e.records()); n < 58*5 {
				t.Fatalf("only %d records after the resumed publication", n)
			}
			taken := e.preReplaceBackups(backups)
			if len(taken) == 0 {
				t.Fatal("no pre-replace backup")
			}
			for _, m := range taken {
				if l := libraryOf(m, e.account); !atHead(l, pre) {
					t.Errorf("a pre-replace backup holds %+v, want H_pre %+v", l, pre)
				}
			}
			if done.PreBackup == "" {
				t.Error("the published replace names no pre-replace backup")
			}
		})
	}
}

// The anchor backup after a replace's publication (PROTOCOL §17.15) holds
// the new library at or after its publication commit.
func TestReplaceAnchorBackupAfterPublication(t *testing.T) {
	e := newEnv(t).withLogin()
	ctx := context.Background()
	data, fp := fileOf(t, fixtureDB)
	backups := t.TempDir()
	sched := backupsched.New(e.svc.Store, backupsched.Config{BackupDir: backups, FreeBytes: func(string) (int64, error) { return 1 << 40, nil }})
	if err := sched.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sched.Stop)
	r := e.replaceRunner(t, filepath.Join(t.TempDir(), "imports"), backups, nil)
	r.Anchor = sched.RequestAnchor
	if err := r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Stop)
	im := uploadReplace(t, r, e.account, data, fp)
	if done := waitFor(t, r, e.account, im.ImportID); done.Status != "published" {
		t.Fatalf("the replace: %+v", done)
	}
	published := e.head()
	deadline := time.Now().Add(time.Minute)
	for sched.Status().LastAnchor == "" {
		if time.Now().After(deadline) {
			t.Fatalf("no anchor backup: %+v", sched.Status())
		}
		time.Sleep(10 * time.Millisecond)
	}
	var m storage.Manifest
	for _, x := range e.svc.Store.BackupManifests(ctx, backups) {
		if x.Kind == storage.BackupAnchor {
			m = x
		}
	}
	l := libraryOf(m, e.account)
	if m.Kind != storage.BackupAnchor || l.LogID != published.LogID || l.HeadSeq < published.Seq {
		t.Fatalf("the anchor holds %+v (kind %q), want the new library at or after %+v", l, m.Kind, published)
	}
}

// A backup taken while a replace's fence holds (during its publication)
// holds H_pre: no write lands meanwhile, a server commit included, so the
// backup does not contain the replace (plan: AnchorBackupDuringImportPublication).
func TestAnchorBackupDuringImportPublication(t *testing.T) {
	e := newEnv(t).withLogin()
	ctx := context.Background()
	data, fp := fileOf(t, fixtureDB)
	backups := t.TempDir()
	pre := e.head()
	r := e.replaceRunner(t, filepath.Join(t.TempDir(), "imports"), backups, nil)
	var during storage.BackupLibrary
	var refused error
	r.onPhase = func(_ string, p *Phase) {
		if p == nil || p.Name != "backing_up" {
			return
		}
		refused = e.svc.ServerCommit(ctx, e.account, func(c *protocol.ApplyContext) error {
			c.Record(protocol.Record{Entity: "probe", ID: e.account, FieldGroup: "n", Value: 1})
			return nil
		})
		info, err := backupsched.Manual(ctx, e.svc.Store, t.TempDir(), backupsched.Guard{Free: r.FreeBytes, Kind: storage.BackupAnchor})
		if err != nil {
			t.Error(err)
			return
		}
		for _, m := range e.svc.Store.BackupManifests(ctx, filepath.Dir(info.Path)) {
			during = libraryOf(m, e.account)
		}
	}
	if err := r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Stop)
	im := uploadReplace(t, r, e.account, data, fp)
	if done := waitFor(t, r, e.account, im.ImportID); done.Status != "published" {
		t.Fatalf("the replace: %+v", done)
	}
	if !errors.Is(refused, storage.ErrImportHolds) {
		t.Errorf("a server commit during the fence: %v", refused)
	}
	if !atHead(during, pre) {
		t.Errorf("a backup during the publication holds %+v, want H_pre %+v", during, pre)
	}
}
