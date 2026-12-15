package ops

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/viewstest"
)

// recoveryLibrary is an account of pods podcasts of 2,000 episodes each,
// subscribed and observed by phone A and 80 % of them marked played, backed
// up (with its replay base at the head when based); then a day of A's use
// the backup lacks: one 450-episode mark-unplayed action in the first
// podcast and a listening session of 30 checkpoints.
type recoveryLibrary struct {
	*env
	a      *device
	backup string
	lost   []replicaCommit
	refs   []map[string]any // the first podcast's episodes
	all    []map[string]any // every podcast's episodes
}

func newRecoveryLibrary(t *testing.T, pods int, based bool) *recoveryLibrary {
	t.Helper()
	l := newLibrary(t, pods)
	e, a := l.env, l.a
	const per = 2000
	if based {
		l.advanceBase(t, l.headRevision())
	}
	l.backup = l.env.backup(t)
	atBackup := l.headSeq(t)
	// A day the backup lacks.
	e.clock += day
	var marks []map[string]any
	for _, ref := range l.refs[per*8/10-450 : per*8/10] {
		marks = append(marks, e.lfact(a, "episode.mark_unplayed", ref, map[string]any{}))
	}
	e.push(a, marks...)
	ref, session := l.refs[per-1], newID()
	e.clock += minute
	e.pushOK(t, a, e.lfact(a, "session.start", ref, start(session, 0, true)), "applied")
	for ordinal := int64(1); ordinal <= 30; ordinal++ {
		e.clock += minute
		e.pushOK(t, a, e.lfact(a, "session.checkpoint", ref, checkpoint(session, ordinal, ordinal*minute, minute)), "applied")
	}
	l.lost = l.logCommits(t, atBackup)
	return l
}

// newLibrary is the recoveryLibrary's library alone (pods podcasts of 2,000
// episodes, 80 % played), with no backup and no lost day.
func newLibrary(t *testing.T, pods int) *recoveryLibrary {
	t.Helper()
	return newLibraryOf(t, pods, 2000)
}

// newLibraryOf is newLibrary with per episodes in each podcast.
func newLibraryOf(t *testing.T, pods, per int) *recoveryLibrary {
	t.Helper()
	e := newEnv(t)
	e.noRebuild = "a measurement of a large library (the recovery tests check the state a rebuild gives)"
	viewstest.Skip(e.svc.Store) // the read model's own check would count
	l := &recoveryLibrary{env: e, a: e.device("A")}
	a := l.a
	for k := range pods {
		e.clock += 120 * minute
		sub := e.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": fmt.Sprintf("https://example.com/feed%d", k)})
		if r := e.push(a, sub); outcome(r[0]) != "applied" {
			t.Fatalf("subscribe: %v", r)
		}
		p := contract.PodcastID(e.namespace, sub["op_id"].(string))
		g := contract.GenerationID(e.namespace, p, sub["op_id"].(string))
		var refs []map[string]any
		var facts []map[string]any
		for b := 0; b < per; b += 150 {
			var items []any
			targets := []any{}
			for i := b; i < min(b+150, per); i++ {
				guid := fmt.Sprintf("p%d-%d", k, i)
				ref := e.episodeRef(p, g, guid)
				refs = append(refs, ref)
				fields := map[string]any{"title": "Episode " + guid, "pub_date": e.clock - int64(per-i)*day, "description": strings.Repeat("Show notes. ", 20),
					"media": map[string]any{"url": "https://cdn.example.com/" + guid + ".mp3", "size": "1000", "mime_type": "audio/mpeg", "duration": int64(0)}}
				items = append(items, map[string]any{"episode": ref, "fields": fullItem(fields)})
				targets = append(targets, map[string]any{"entity": "episode", "id": ref["episode_id"]})
			}
			sort.Slice(targets, func(i, j int) bool {
				return targets[i].(map[string]any)["id"].(string) < targets[j].(map[string]any)["id"].(string)
			})
			targets = append(targets, map[string]any{"entity": "podcast", "id": p})
			payload := map[string]any{"podcast_id": p, "batch_id": newID(), "parser_version": "test/1", "fetch_time": e.clock, "items": items}
			raw, _ := contract.Canonical(payload)
			v, _ := contract.DecodeJSON(raw)
			facts = append(facts, e.fact(a, "catalog.observe", []string{a.last}, targets, v.(map[string]any)))
		}
		for len(facts) > 0 {
			n := min(10, len(facts))
			e.clock += 120 * minute
			e.push(a, facts[:n]...)
			facts = facts[n:]
		}
		for b := 0; b < per*8/10; b += 500 {
			e.clock += 120 * minute
			var marks []map[string]any
			for _, ref := range refs[b:min(b+500, per*8/10)] {
				marks = append(marks, e.lfact(a, "episode.mark_played", ref, map[string]any{"reset_position": false}))
			}
			e.push(a, marks...)
		}
		if k == 0 {
			l.refs = refs
		}
		l.all = append(l.all, refs...)
	}
	return l
}

// recover restores the backup, lets the account gain one commit (another
// device's change), and runs A's recovery upload of what it holds of the
// lost day (every lost commit, whole) until the account's derivation has
// published. It returns how long that took and the longest the server's one
// writer kept a write waiting meanwhile: a probe writes nothing every 20 ms
// throughout, as another device's push would.
func (l *recoveryLibrary) recover(t *testing.T) (took, hold time.Duration) {
	t.Helper()
	ctx := context.Background()
	l.restore(t, l.backup)
	viewstest.Skip(l.svc.Store) // the restarted store's read-model check would count too
	w := l.device("W")
	l.clock += minute
	l.pushOK(t, w, l.lfact(w, "favorite.set", l.refs[0], map[string]any{"on": true}), "applied")
	a := l.successor(t, l.a)
	r, _ := l.startRecovery(t, a, nil)
	list := entries(l.lost)
	if len(list) > protocol.MaxRecoveryEntries {
		t.Fatalf("%d entries: more than one upload request", len(list))
	}
	var longest atomic.Int64
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
			t0 := time.Now()
			if err := l.svc.Store.Write(ctx, func(*storage.WriteTx) error { return nil }); err != nil {
				t.Error(err)
				return
			}
			longest.Store(max(longest.Load(), int64(time.Since(t0))))
		}
	}()
	begin := time.Now()
	resp := r.upload(t, list)
	waitFor(t, func() bool {
		pending, err := l.svc.DerivationPending(ctx, l.account)
		return err == nil && !pending
	})
	took = time.Since(begin)
	close(stop)
	<-done
	if st := statuses(resp); st["joined"] != len(list) || len(st) != 1 {
		t.Fatalf("the upload: %v", st)
	}
	return took, time.Duration(longest.Load())
}

// A recovery never keeps the server's one writer from other devices past
// the budget a derivation's final attempt has (7.5 s; derivation_budget_test),
// whatever the library's size and whether it has its replay base yet (the
// daily job builds it; before then a restored library has none), and it
// finishes in bounded time: the same lost day recovered in libraries of
// 2,000 and 20,000 episodes, each with its base backed up and without one.
// NTP_RECOVERY_BUDGET_PODS sets the larger library's podcasts (10).
func TestRecoveryHoldsTheWriterWithinItsBudget(t *testing.T) {
	if testing.Short() || raceEnabled {
		t.Skip("load test (make check runs it without the race detector)")
	}
	pods := 10
	if s := os.Getenv("NTP_RECOVERY_BUDGET_PODS"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 2 {
			t.Fatalf("NTP_RECOVERY_BUDGET_PODS=%q", s)
		}
		pods = n
	}
	const writerBudget = 7500 * time.Millisecond
	// About 1.5× the time measured at 20,000 episodes: from the restore
	// checkpoint with a base (2.3 s; 3.9 s at 2,000), staged from an empty
	// base without one (43 s, off the writer).
	finishLimit := map[bool]time.Duration{true: 6 * time.Second, false: 65 * time.Second}
	for _, based := range []bool{true, false} {
		for _, n := range []int{1, pods} {
			l := newRecoveryLibrary(t, n, based)
			took, hold := l.recover(t)
			t.Logf("%d episodes, base %v: the recovery took %v; the writer kept a write waiting at most %v", n*2000, based, took, hold)
			if hold > writerBudget {
				t.Errorf("%d episodes, base %v: the recovery kept the writer from others for %v; the budget is %v", n*2000, based, hold, writerBudget)
			}
			if took > finishLimit[based] {
				t.Errorf("%d episodes, base %v: the recovery took %v; the limit is %v", n*2000, based, took, finishLimit[based])
			}
		}
	}
}
