package ops

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// TestBaseAdvanceCost: moving the replay base forward costs the day's
// entries, never the library's size (PROTOCOL §17.13): the same day's
// advance (481 entries: a 450-episode action and a listening session) takes
// the same time, within 1.5×, after a library of 2,000 episodes and after
// one of 20,000. It also reports the base file's size, the first build's
// time and a derivation from the base (which, loading the base and
// refolding every scope, costs the library's size; PROTOCOL §17.14's dirty
// end pass is what bounds that). NTP_BASE_BUDGET_PODS sets the larger
// library's podcasts of 2,000 episodes (10).
func TestBaseAdvanceCost(t *testing.T) {
	if testing.Short() || raceEnabled {
		t.Skip("load test (make check runs it without the race detector)")
	}
	pods := 10
	if s := os.Getenv("NTP_BASE_BUDGET_PODS"); s != "" {
		pods, _ = strconv.Atoi(s)
	}
	type cost struct {
		build, advance, derive time.Duration
		size                   int64
		entries                int
	}
	measure := func(pods int) cost {
		l := newRecoveryLibrary(t, pods, false)
		var c cost
		at := storage.Revision{Epoch: l.headRevision().Epoch, Seq: l.lost[0].seq - 1}
		begin := time.Now()
		l.advanceBase(t, at)
		c.build = time.Since(begin)
		head := l.headRevision()
		begin = time.Now()
		rep := l.advanceBase(t, head)
		c.advance, c.entries = time.Since(begin), rep.Entries
		if fi, err := os.Stat(l.svc.Store.BasePath(l.account, l.head().LogID)); err == nil {
			c.size = fi.Size()
		}
		begin = time.Now()
		if _, err := l.svc.RebuildFromBase(context.Background(), l.account); err != nil {
			t.Fatal(err)
		}
		c.derive = time.Since(begin)
		t.Logf("%d episodes: first build %v, base file %.1f MB; a day's advance (%d entries) %v; a derivation from the base %v",
			pods*2000, c.build, float64(c.size)/1e6, c.entries, c.advance, c.derive)
		return c
	}
	small, large := measure(1), measure(pods)
	if large.entries != small.entries {
		t.Fatalf("the day's entries differ: %d and %d", small.entries, large.entries)
	}
	if limit := small.advance*3/2 + 50*time.Millisecond; large.advance > limit {
		// Measured twice before failing: a shared machine's noise.
		if again := measure(pods); again.advance > limit {
			t.Errorf("a day's advance takes %v at %d episodes and %v at 2,000: it grows with the library", again.advance, pods*2000, small.advance)
		}
	}
}
