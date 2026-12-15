package ops

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/viewstest"
)

// watcher samples, while a step runs, the Go heap in use, the main file's
// write-ahead log and the data directory's temporary files (the replay
// base and the staging copies), and the longest push a phone made
// meanwhile, one every 200 ms (at the library's clock, which only the
// test's own goroutine moves).
type watcher struct {
	heap, wal, temp atomic.Int64
	push            atomic.Int64 // ns
	pushes          atomic.Int64
	stop            chan struct{}
	done            sync.WaitGroup
}

func watch(t *testing.T, l *library, push bool) *watcher {
	w := &watcher{stop: make(chan struct{})}
	dir := l.e.svc.Store.Dir()
	size := func(paths ...string) int64 {
		var n int64
		for _, p := range paths {
			_ = filepath.Walk(p, func(_ string, fi os.FileInfo, err error) error {
				if err == nil && fi.Mode().IsRegular() {
					n += fi.Size()
				}
				return nil
			})
		}
		return n
	}
	w.done.Add(1)
	go func() {
		defer w.done.Done()
		var m runtime.MemStats
		for {
			select {
			case <-w.stop:
				return
			case <-time.After(100 * time.Millisecond):
			}
			runtime.ReadMemStats(&m)
			w.heap.Store(max(w.heap.Load(), int64(m.HeapInuse)))
			w.wal.Store(max(w.wal.Load(), size(filepath.Join(dir, "nottennapod.db-wal"))))
			w.temp.Store(max(w.temp.Load(), size(filepath.Join(dir, "bases"), filepath.Join(dir, "rebuild-staging"))))
		}
	}()
	if push {
		w.done.Add(1)
		go func() {
			defer w.done.Done()
			e := l.e
			d := e.devices["B"]
			for {
				select {
				case <-w.stop:
					return
				case <-time.After(200 * time.Millisecond):
				}
				f := e.lfact(d, "favorite.set", copyRef(l.refs[1][int(w.pushes.Load())%len(l.refs[1])]), map[string]any{"on": true})
				t0 := time.Now()
				e.push(d, f)
				w.push.Store(max(w.push.Load(), int64(time.Since(t0))))
				w.pushes.Add(1)
			}
		}()
	}
	return w
}

func (w *watcher) end() { close(w.stop); w.done.Wait() }

func mbOf(n int64) float64 { return float64(n) / 1e6 }

func maxRSS() int64 {
	var ru syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &ru) != nil {
		return 0
	}
	if runtime.GOOS == "darwin" {
		return ru.Maxrss // bytes
	}
	return ru.Maxrss * 1024 // KiB
}

// FirstCompactionScale (the small shape by default; NTP_COMPACTION_SCALE
// 26k or 100k for the household and the top end): a migrated
// library's daily job builds its first replay base, checks it against the
// live records, takes the first-compaction backup, seals the commits after
// F and compacts through F, every transaction within the budget, while a
// phone pushes every 200 ms; then the witness's two invariants hold over
// the whole account (every scope refolded from its kept rows equals its
// records; the base advanced to the head equals them), compact-file
// shrinks the file, and the next day's job costs a day. Then the household
// uses it for the shape's later days (a year at 26k and 100k), new episodes
// arriving and the daily job compacting each day, and the account stays
// equal to its records. It reports each step's time, the peak heap,
// write-ahead log and temporary disk, the longest push, the sizes before
// and after, a backup's size after compact-file and at the end, and what
// the later days added.
func TestFirstCompactionScale(t *testing.T) {
	s := compactionShape()
	if s.name != "small" && (testing.Short() || raceEnabled) {
		t.Skip("scale run")
	}
	ctx := context.Background()
	began := time.Now()
	l := buildLibrary(t, s)
	e := l.e
	t.Logf("%s library: %d podcasts × %d episodes, %d days, built in %v; host: %d CPUs, %s/%s", s.name, s.podcasts, s.perPodcast, s.days,
		time.Since(began).Round(time.Second), runtime.NumCPU(), runtime.GOOS, runtime.GOARCH)
	migrated(t, e)
	tables, live, file := space(t, e)
	t.Logf("before: live %.1f MB, file %.1f MB; %s", mbOf(live), mbOf(file), spaceLine(tables))

	// The backup a server takes before its migrations runs the steps of a
	// backup of a library without a base: its time and size.
	t0 := time.Now()
	pre, err := e.svc.Store.Backup(ctx, filepath.Join(t.TempDir(), "pre"))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("a backup of the library without a base (the pre-migration backup's work): %v, %.1f MB", time.Since(t0).Round(time.Millisecond), mbOf(pre.Size))

	var backups atomic.Int64
	job := dailyJob(t, e, &backups)
	steps := map[string]time.Duration{}
	start := time.Now()
	job.fault = func(step string) error {
		if _, ok := steps[step]; !ok {
			steps[step] = time.Since(start)
		}
		return nil
	}
	w := watch(t, l, true)
	rep := job.runOne(t)
	took := time.Since(start)
	w.end()
	if rep.Err != nil || rep.Held != "" || !compacted(t, e) {
		t.Fatalf("the first compaction: %+v", rep)
	}
	checkBudget(t, rep.Compact)
	t.Logf("the first daily job: %v in all; the first base %v (%d entries, F %d:%d), checked at %v, backed up at %v, %d commits sealed at %v; "+
		"the run: %d nodes, %d kept, %.1f MB of bodies freed, %d log commits, %d transactions (max %d rows, %.2f MiB)",
		took.Round(time.Millisecond), rep.Base.Duration.Round(time.Millisecond), rep.Base.Entries, rep.Base.To.Epoch, rep.Base.To.Seq,
		steps["checked"].Round(time.Millisecond), steps["backed up"].Round(time.Millisecond), rep.Sealed, steps["sealed"].Round(time.Millisecond),
		rep.Compact.Folded, rep.Compact.Kept, mbOf(rep.Compact.Freed), rep.Compact.LogDeleted, rep.Compact.Transactions, rep.Compact.MaxRows,
		float64(rep.Compact.MaxBytes)/(1<<20))
	t.Logf("during it: peak Go heap %.1f MB, process peak RSS %.1f MB, peak write-ahead log %.1f MB, peak temporary disk (base and staging) %.1f MB; "+
		"%d pushes, the longest %v", mbOf(w.heap.Load()), mbOf(maxRSS()), mbOf(w.wal.Load()), mbOf(w.temp.Load()), w.pushes.Load(),
		time.Duration(w.push.Load()).Round(time.Millisecond))
	st, _ := e.baseState(t)
	t.Logf("the replay base file: %.1f MB", mbOf(fileBytes(e.svc.Store.BasePath(e.account, st.LogID))))
	tables, live, file = space(t, e)
	t.Logf("after: live %.1f MB, file %.1f MB; %s", mbOf(live), mbOf(file), spaceLine(tables))

	// The witness's two invariants over the whole account.
	t0 = time.Now()
	checkRebuild(t, e.svc, e.account)
	t.Logf("the witness's invariants (every scope refolded, the base advanced to the head): %v", time.Since(t0).Round(time.Millisecond))

	// compact-file, with the server stopped.
	dir := e.svc.Store.Dir()
	if err := e.svc.Store.Close(); err != nil {
		t.Fatal(err)
	}
	t0 = time.Now()
	shrink, err := storage.CompactFile(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("compact-file: %v, the file %.1f MB → %.1f MB (%.1f MB live)", time.Since(t0).Round(time.Millisecond), mbOf(shrink.Before), mbOf(shrink.After),
		mbOf(shrink.Live))
	e.reopen(t)
	backupSize := func() float64 {
		info, err := e.svc.Store.Backup(ctx, filepath.Join(t.TempDir(), "backup"))
		if err != nil {
			t.Fatal(err)
		}
		return mbOf(info.Size)
	}
	t.Logf("a backup after compact-file: %.1f MB", backupSize())
	if s.name != "small" {
		viewstest.Skip(e.svc.Store)
	}
	job.Svc = e.svc

	// The next day: a day's base advance and compaction.
	*l.clock += 86_400_000
	l.day(s.perDay)
	start = time.Now()
	rep = job.runOne(t)
	if rep.Err != nil || rep.Held != "" || rep.First {
		t.Fatalf("the next day's job: %+v", rep)
	}
	checkBudget(t, rep.Compact)
	t.Logf("the next daily job: %v (the base advance %v over %d entries; the run %d nodes, %d rows in %d transactions)",
		time.Since(start).Round(time.Millisecond), rep.Base.Duration.Round(time.Millisecond), rep.Base.Entries, rep.Compact.Folded,
		rep.Compact.TotalRows, rep.Compact.Transactions)

	// The later days: new episodes (each podcast about one a week) and the
	// day's listening, the daily job each day.
	_, live, file = space(t, e)
	episodes := s.podcasts * s.perPodcast
	start = time.Now()
	var jobs, longest time.Duration
	for range s.later {
		*l.clock += 86_400_000
		l.newEpisodes(max(1, s.podcasts/7))
		l.day(s.perDay)
		t0 := time.Now()
		if rep := job.runOne(t); rep.Err != nil || rep.Held != "" {
			t.Fatalf("a daily job: %+v", rep)
		}
		jobs += time.Since(t0)
		longest = max(longest, time.Since(t0))
	}
	added := -episodes
	for _, refs := range l.refs {
		added += len(refs)
	}
	_, live2, file2 := space(t, e)
	tables, vacuumed, _, err := e.svc.Store.VacuumedSpaceForTesting(ctx, filepath.Join(t.TempDir(), "vacuumed.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d days more (%d new episodes, %d listening actions a day): %v, the daily jobs %v in all (the longest %v); live %.1f → %.1f MB (%+.1f MB), "+
		"file %.1f → %.1f MB (%+.1f MB), vacuumed (compact-file) %.1f MB (%s); a backup %.1f MB", s.later, added, s.perDay,
		time.Since(start).Round(time.Second), jobs.Round(time.Millisecond), longest.Round(time.Millisecond), mbOf(live), mbOf(live2), mbOf(live2-live),
		mbOf(file), mbOf(file2), mbOf(file2-file), mbOf(vacuumed), spaceLine(tables), backupSize())
	checkRebuild(t, e.svc, e.account)
}

func fileBytes(path string) int64 {
	if fi, err := os.Stat(path); err == nil {
		return fi.Size()
	}
	return 0
}
