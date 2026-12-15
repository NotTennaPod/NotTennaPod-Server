package export

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// newJobs is a job registry over the env's store, its free space given by
// free (called once per check).
func newJobs(t *testing.T, e *env, free func() int64) *Jobs {
	t.Helper()
	j := &Jobs{Store: e.svc.Store, Dir: filepath.Join(e.svc.Store.Dir(), "exports"),
		Open: func(account, id string, sealed []byte) (map[string]any, error) {
			return e.svc.OpenSecret(account, id, sealed)
		},
		FreeBytes: func(string) (int64, error) { return free(), nil }, Headroom: func() int64 { return 1 << 30 },
		DatabaseSize: func() int64 { return 1 << 20 }}
	if err := j.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(j.Stop)
	return j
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

func waitJob(t *testing.T, j *Jobs, account, id string) Status {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		st, err := j.Get(account, id)
		if err != nil {
			t.Fatal(err)
		}
		if st.Status != StatusBuilding {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("export %s still building", id)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The free space is checked again as the database is written: too little
// stops the build, which publishes nothing and leaves no file.
func TestJobsCheckSpaceWhileWriting(t *testing.T) {
	defer func(step int64) { spaceStep = step }(spaceStep)
	spaceStep = 1 // every page
	e := newEnv(t)
	e.importFile("../importer/androiddb/testdata/android-3.12.1/emulator-parity-library.db")
	var checks, roomy atomic.Int64
	roomy.Store(1) // the check before the build
	j := newJobs(t, e, func() int64 {
		checks.Add(1)
		if roomy.Add(-1) >= 0 {
			return 4 << 30
		}
		return 1 << 29 // below the headroom
	})
	st, err := j.StartExport(e.account, KindDatabase, 0, e.head())
	if err != nil {
		t.Fatal(err)
	}
	if done := waitJob(t, j, e.account, st.ExportID); done.Status != StatusFailed || done.Reason != ReasonSpace || done.Message == "" {
		t.Fatalf("%+v", done)
	}
	if checks.Load() < 2 {
		t.Fatalf("free space checked %d times", checks.Load())
	}
	entries, _ := os.ReadDir(j.Dir)
	if len(entries) != 0 {
		t.Fatalf("left %d files", len(entries))
	}
	// With room throughout it is built.
	roomy.Store(1 << 40)
	st, err = j.StartExport(e.account, KindDatabase, 0, e.head())
	if err != nil {
		t.Fatal(err)
	}
	if done := waitJob(t, j, e.account, st.ExportID); done.Status != StatusReady {
		t.Fatalf("%+v", done)
	}
}

// A building job is shared only by a request at exactly its snapshot head:
// the same log, epoch and seq.
func TestJobsShareOnlyTheSnapshotHead(t *testing.T) {
	e := newEnv(t)
	e.importFile("../importer/androiddb/testdata/android-3.12.1/emulator-parity-library.db")
	j := newJobs(t, e, func() int64 { return 1 << 40 })
	reached, release := make(chan string, 1), make(chan struct{})
	j.HookForTesting(JobHooks{AfterSnapshot: func(id string) { reached <- id; <-release }})
	head := e.head()
	st, err := j.StartExport(e.account, KindOPML, 0, head)
	if err != nil {
		t.Fatal(err)
	}
	<-reached
	for name, h := range map[string]storage.Head{
		"a later epoch": {LogID: head.LogID, Epoch: head.Epoch + 1, Seq: head.Seq},
		"a later seq":   {LogID: head.LogID, Epoch: head.Epoch, Seq: head.Seq + 1},
		"another log":   {LogID: "another", Epoch: head.Epoch, Seq: head.Seq},
	} {
		var busy *BusyError
		if _, err := j.StartExport(e.account, KindOPML, 0, h); !errors.As(err, &busy) || busy.Export.ExportID != st.ExportID {
			t.Errorf("%s: %v", name, err)
		}
	}
	again, err := j.StartExport(e.account, KindOPML, 0, head)
	if err != nil || again.ExportID != st.ExportID {
		t.Fatalf("the same head: %v %v", again, err)
	}
	close(release)
	if done := waitJob(t, j, e.account, st.ExportID); done.Status != StatusReady {
		t.Fatalf("%+v", done)
	}
}

// files lists the exports folder.
func files(t *testing.T, j *Jobs) []string {
	t.Helper()
	entries, err := os.ReadDir(j.Dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

// An account's deletion fences its exports at once, whatever else holds the
// store's readers: with every reader connection held (two builds, two other
// reads), the deletion returns promptly, and the account's ready file, jobs
// and build are gone; the other account's build goes on.
func TestJobsDeletionWithEveryReaderBusy(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.importFile("../importer/androiddb/testdata/android-3.12.1/emulator-parity-library.db")
	j := newJobs(t, e, func() int64 { return 1 << 40 })
	var gone string
	if err := e.svc.Store.Write(ctx, func(w *storage.WriteTx) error {
		a, err := w.CreateAccount()
		gone = a.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	headOf := func(account string) storage.Head {
		var h storage.Head
		if err := e.svc.Store.Read(ctx, func(r *storage.ReadTx) error {
			var err error
			h, err = r.Account(account).Head()
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return h
	}
	ready, err := j.StartExport(gone, KindOPML, 0, headOf(gone))
	if err != nil {
		t.Fatal(err)
	}
	if st := waitJob(t, j, gone, ready.ExportID); st.Status != StatusReady {
		t.Fatalf("%+v", st)
	}
	// Two builds held inside their read transactions.
	reached, release := make(chan string, 2), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	j.HookForTesting(JobHooks{AfterSnapshot: func(id string) { reached <- id; <-release }})
	held, err := j.StartExport(gone, KindDatabase, 0, headOf(gone))
	if err != nil {
		t.Fatal(err)
	}
	other, err := j.StartExport(e.account, KindOPML, 0, e.head())
	if err != nil {
		t.Fatal(err)
	}
	<-reached
	<-reached
	// Two more reads hold the rest of the pool.
	var readers sync.WaitGroup
	readersIn := make(chan struct{}, 2)
	for range 2 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			e.svc.Store.Read(ctx, func(*storage.ReadTx) error {
				readersIn <- struct{}{}
				<-release
				return nil
			})
		}()
	}
	<-readersIn
	<-readersIn
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if err := e.svc.Store.Read(short, func(*storage.ReadTx) error { return nil }); err == nil {
		t.Fatal("a reader connection is still free: the pool is not saturated")
	}
	deleted := make(chan error, 1)
	go func() {
		deleted <- e.svc.Store.Write(ctx, func(w *storage.WriteTx) error { return w.DeleteAccount(gone) })
	}()
	select {
	case err := <-deleted:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		close(release)
		t.Fatal("the deletion waited for a reader")
	}
	if got := files(t, j); slices.Contains(got, ready.ExportID+".opml") {
		t.Fatalf("the deleted account's file is still there: %v", got)
	}
	for _, id := range []string{ready.ExportID, held.ExportID} {
		if _, err := j.Get(gone, id); !errors.Is(err, ErrNotFound) {
			t.Fatalf("%s: %v", id, err)
		}
	}
	close(release)
	readers.Wait()
	if st := waitJob(t, j, e.account, other.ExportID); st.Status != StatusReady {
		t.Fatalf("the other account's build: %+v", st)
	}
	// The fenced build ends and leaves nothing.
	deadline := time.Now().Add(time.Minute)
	for want := []string{other.ExportID + ".opml"}; !slices.Equal(files(t, j), want); {
		if time.Now().After(deadline) {
			t.Fatalf("exports folder %v, want %v", files(t, j), want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Stop fences publication: a build that finishes while the server stops
// publishes nothing and leaves no file; its job failed as stopped.
func TestJobsStopPublishesNothing(t *testing.T) {
	e := newEnv(t)
	e.importFile("../importer/androiddb/testdata/android-3.12.1/emulator-parity-library.db")
	j := newJobs(t, e, func() int64 { return 1 << 40 })
	reached, release := make(chan string, 1), make(chan struct{})
	j.HookForTesting(JobHooks{BeforePublish: func(id string) { reached <- id; <-release }})
	st, err := j.StartExport(e.account, KindOPML, 0, e.head())
	if err != nil {
		t.Fatal(err)
	}
	<-reached
	stopped := make(chan struct{})
	go func() { defer close(stopped); j.Stop() }()
	// Stopping: no new export starts.
	deadline := time.Now().Add(time.Minute)
	for {
		if _, err := j.StartExport(e.account, KindDatabase, 0, e.head()); errors.Is(err, ErrStopped) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the registry never stopped")
		}
		time.Sleep(time.Millisecond)
	}
	close(release)
	<-stopped
	if got := files(t, j); len(got) != 0 {
		t.Fatalf("a build finishing at the stop left %v", got)
	}
	j.mu.Lock()
	jb := j.jobs[st.ExportID]
	j.mu.Unlock()
	if jb == nil || jb.status != StatusFailed || jb.reason != ReasonStopped {
		t.Fatalf("the job: %+v", jb)
	}
}

// A build out of time fails with the timeout reason and leaves no file.
func TestJobsBuildTimeout(t *testing.T) {
	defer func(d time.Duration) { buildTimeout = d }(buildTimeout)
	e := newEnv(t)
	e.importFile("../importer/androiddb/testdata/android-3.12.1/emulator-parity-library.db")
	j := newJobs(t, e, func() int64 { return 1 << 40 })
	buildTimeout = time.Nanosecond // out of time as it begins
	st, err := j.StartExport(e.account, KindDatabase, 0, e.head())
	if err != nil {
		t.Fatal(err)
	}
	if done := waitJob(t, j, e.account, st.ExportID); done.Status != StatusFailed || done.Reason != ReasonTimeout || done.Message == "" {
		t.Fatalf("%+v", done)
	}
	if got := files(t, j); len(got) != 0 {
		t.Fatalf("left %v", got)
	}
}
