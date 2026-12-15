package ops

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// RestoreDerivationBudget100k (PROTOCOL §17.14's budgets at 100,000
// episodes; NTP_DERIVATION_BUDGET_PODS sets the library's podcasts of 2,000
// episodes, default 2; 50 is the budgets' size): the restore checkpoint's
// clone, a derivation from the checkpoint of a day's lost changes (about
// 400 entries) and one from the replay base at F of 30 days of entries
// (about 12,000), with clones and with copies, and the writer a final
// attempt holds. It logs the derivation times for suffixes of about 400,
// 12k, 17k, 23k, 36k and 48k entries from each start, the end pass's share,
// the dirty set's size, the rows compared (every row of the account) and
// the clone or copy time.
func TestRestoreDerivationBudget100k(t *testing.T) {
	if testing.Short() || raceEnabled {
		t.Skip("load test (make check runs it without the race detector)")
	}
	pods := 2
	if s := os.Getenv("NTP_DERIVATION_BUDGET_PODS"); s != "" {
		pods, _ = strconv.Atoi(s)
	}
	ctx := context.Background()
	built := time.Now()
	l := newLibrary(t, pods)
	t.Logf("%d episodes built in %v", pods*2000, time.Since(built))
	f := l.headRevision()
	l.advanceBase(t, f)
	// The restore checkpoint: the main file at F, as a backup leaves it.
	dir := t.TempDir()
	cp, err := l.svc.Store.StageCopy(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := cp.Close(); err != nil {
		t.Fatal(err)
	}
	checkpoint := filepath.Join(dir, "nottennapod.db")
	if fi, err := os.Stat(checkpoint); err == nil {
		t.Logf("main file %.1f MB; base file %.1f MB", float64(fi.Size())/1e6, fileMB(l.svc.Store.BasePath(l.account, l.head().LogID)))
	}
	// The suffix: changes to the library after F, in pushes of 500.
	pushed, next := 0, 0
	suffix := func(n int) {
		for pushed < n {
			l.clock += minute
			var batch []map[string]any
			for range min(500, n-pushed) {
				ref := l.all[next%len(l.all)]
				typ := "episode.mark_unplayed"
				if (next/len(l.all))%2 == 1 {
					typ = "episode.mark_played"
				}
				payload := map[string]any{}
				if typ == "episode.mark_played" {
					payload["reset_position"] = false
				}
				batch = append(batch, l.lfact(l.a, typ, ref, payload))
				next++
			}
			l.push(l.a, batch...)
			pushed += len(batch)
		}
	}
	derive := func(name string, copies bool) protocol.DerivationReport {
		storage.ForceCopiesForTest(copies)
		defer storage.ForceCopiesForTest(false)
		var rep protocol.DerivationReport
		var err error
		if name == "checkpoint" {
			rep, err = l.svc.DeriveFromCheckpointForTest(ctx, l.account, checkpoint, f)
		} else {
			_, err = l.svc.RebuildFromBase(ctx, l.account)
			rep = protocol.LastDerivationForTest()
		}
		if err != nil {
			t.Fatalf("deriving from the %s: %v", name, err)
		}
		how := "clone"
		if !rep.Stage.Cloned {
			how = "copy"
		}
		t.Logf("%6d entries from the %-10s (%s %v): %v, end pass %v (%.0f %%), dirty %d scopes, %d rows compared, %d written",
			rep.Entries, name, how, rep.Stage.Took, rep.Duration, rep.EndPass, 100*rep.EndPass.Seconds()/rep.Duration.Seconds(),
			rep.Dirty, rep.Touched, rep.Rows)
		return rep
	}
	limits := map[int]time.Duration{400: 30 * time.Second, 12000: 10 * time.Minute}
	for _, n := range []int{400, 12000, 17000, 23000, 36000, 48000} {
		if pods < 50 && n > 12000 {
			break // the long suffixes are measured at the budgets' size
		}
		suffix(n)
		for _, copies := range []bool{false, true} {
			if copies && n > 400 {
				continue
			}
			for _, from := range []string{"checkpoint", "base"} {
				rep := derive(from, copies)
				if rep.Rows > 0 {
					t.Errorf("a derivation of an account whose state is its replay wrote %d rows", rep.Rows)
				}
				if limit, ok := limits[n]; ok && rep.Duration > limit && (n == 400) == (from == "checkpoint") {
					t.Errorf("%d entries from the %s took %v; the limit is %v", n, from, rep.Duration, limit)
				}
				if !copies && rep.Stage.Took > 2*time.Second {
					t.Errorf("the %s's clone took %v; the limit is 2 s", from, rep.Stage.Took)
				}
			}
		}
	}
	// The final attempt: the head moves after each of the first four end
	// passes; the fifth holds the writer for its catch-up and publication.
	// Its limit is 7.5 s at every size up to the supported 100,000 episodes
	// (about 1.5 times the 5.1 s measured at 100,000, 2026-12-10).
	attempts := 0
	protocol.SetDerivationHooksForTest(&protocol.DerivationHooks{BeforePublish: func(int) error {
		attempts++
		l.clock += minute
		l.push(l.a, l.lfact(l.a, "episode.mark_played", l.all[next%len(l.all)], map[string]any{"reset_position": false}))
		next++
		return nil
	}})
	_, err = l.svc.RebuildFromBase(ctx, l.account)
	protocol.SetDerivationHooksForTest(nil)
	if err != nil {
		t.Fatal(err)
	}
	rep := protocol.LastDerivationForTest()
	t.Logf("final attempt after %d moved heads: the writer held %v (%d entries replayed in all, %d rows compared)", attempts, rep.Locked, rep.Entries,
		rep.Touched)
	if !rep.Final {
		t.Fatalf("no final attempt ran (%d attempts)", rep.Attempts)
	}
	if rep.Locked > 7500*time.Millisecond {
		t.Errorf("the final attempt held the writer %v; the limit is 7.5 s", rep.Locked)
	}
}

func fileMB(path string) float64 {
	fi, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return float64(fi.Size()) / 1e6
}
