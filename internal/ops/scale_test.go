package ops

// What the server's work follows: a push, a pull and the daily move of the
// replay base cost what they carry, never the library's size, and a recovery
// leaves the server's one writer to other devices.

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/viewstest"
)

const hour = 60 * minute

// playedLibrary is an account's library, phone A and its episodes.
type playedLibrary struct {
	*env
	a   *device
	all []map[string]any // every podcast's episodes
}

// newLibrary is an account of pods podcasts of per episodes each, subscribed
// and observed by phone A and 80 % of them marked played.
func newLibrary(t *testing.T, pods, per int) *playedLibrary {
	t.Helper()
	e := newEnv(t)
	e.noRebuild = "a measurement of a large library (the recovery tests check the state a rebuild gives)"
	viewstest.Skip(e.svc.Store) // the read model's own check would count
	l := &playedLibrary{env: e, a: e.device("A")}
	a := l.a
	for k := range pods {
		_, _, refs := observedPodcast(t, e, a, k, per)
		markPlayed(e, a, refs[:per*8/10])
		l.all = append(l.all, refs...)
	}
	return l
}

// markPlayed has device a mark the episodes played, up to 500 a push.
func markPlayed(e *env, a *device, refs []map[string]any) {
	for batch := range slices.Chunk(refs, 500) {
		e.clock += 2 * hour
		var marks []map[string]any
		for _, ref := range batch {
			marks = append(marks, e.lfact(a, "episode.mark_played", ref, map[string]any{"reset_position": false}))
		}
		e.push(a, marks...)
	}
}

// observedPodcast subscribes device a to a podcast of per episodes (its k-th
// feed), observed in facts of 150 items pushed 10 at a time, a push every two
// hours, and returns the subscription's op ID, the clock right after it and
// the episodes' references.
func observedPodcast(t *testing.T, e *env, a *device, k, per int) (sub string, subscribed int64, refs []map[string]any) {
	t.Helper()
	e.clock += 2 * hour
	f := e.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": fmt.Sprintf("https://example.com/feed%d", k)})
	if r := e.push(a, f); outcome(r[0]) != "applied" {
		t.Fatalf("subscribe: %v", r)
	}
	sub, subscribed = f["op_id"].(string), e.clock+1
	p := contract.PodcastID(e.namespace, sub)
	g := contract.GenerationID(e.namespace, p, sub)
	var facts []map[string]any
	for b := 0; b < per; b += 150 {
		f, of := observationFact(e, a, p, g, fmt.Sprintf("p%d-%d", k, b), min(150, per-b), e.clock-int64(per-b)*day)
		facts, refs = append(facts, f), append(refs, of...)
	}
	for len(facts) > 0 {
		n := min(10, len(facts))
		e.clock += 2 * hour
		e.push(a, facts[:n]...)
		facts = facts[n:]
	}
	return sub, subscribed, refs
}

// observationFact is device a's catalog.observe of n episodes of a podcast,
// published a day apart, and their references.
func observationFact(e *env, a *device, p, g, prefix string, n int, published int64) (map[string]any, []map[string]any) {
	var items []any
	var targets []any
	var refs []map[string]any
	for i := range n {
		guid := fmt.Sprintf("%s-%d", prefix, i)
		ref := e.episodeRef(p, g, guid)
		refs = append(refs, ref)
		fields := map[string]any{"title": "Episode " + guid, "pub_date": published + int64(i)*day, "description": strings.Repeat("Show notes. ", 20),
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
	return e.fact(a, "catalog.observe", []string{a.last}, targets, v.(map[string]any)), refs
}

// costLibrary is an account of podcasts of the same size, 80 % of them
// played, and phone B, which
// was offline since the first subscription: the server places each of its
// facts before the history the account gained since, one after another
// (PROTOCOL §7.2).
type costLibrary struct {
	*catalogEnv
	t                  *testing.T
	pods               int
	a, b               *device
	seen               string // the last fact B pulled: the first subscription
	old                int64  // B's clock
	refs               []map[string]any
	listened           map[string]any // the episode B listens to
	session            string
	ordinal            int64
	mirror, generation string // a podcast merged into another
}

const costPer = 600 // episodes a podcast

func newCostLibrary(t *testing.T, pods int) *costLibrary {
	c := &costLibrary{catalogEnv: newCatalogEnv(t), t: t, pods: pods, session: newID()}
	c.noRebuild = "a measurement of a large library (the placement and merge tests check what a rebuild gives)"
	c.replayCheck = false       // its full replays would count
	viewstest.Skip(c.svc.Store) // the read model's own check would count
	c.a = c.device("A")
	for k := range pods {
		sub, subscribed, refs := observedPodcast(t, c.env, c.a, k, costPer)
		markPlayed(c.env, c.a, refs[:costPer*8/10])
		if k == 0 {
			c.seen, c.old, c.refs, c.listened = sub, subscribed, refs, refs[costPer-1]
		}
	}
	c.clock += minute
	c.b = c.device("B")
	c.offline(func() {
		c.pushOK(t, c.b, c.lfact(c.b, "session.start", c.listened, start(c.session, 0, true), c.seen), "applied")
	})
	// A mirror of the queue environment's feed redirects to it: the mirror
	// is merged, and a phone that still names it observes new episodes
	// there, each redirected to the survivor (PROTOCOL §9.7).
	c.clock += hour
	feed := []idItem{{"ep0", "Episode 0", "https://cdn.example.com/ep0.mp3", c.clock - day}}
	c.serverFetch(t, idFeed(t, c.clock, feed...), "")
	c.clock += minute
	sub := c.fact(c.a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://mirror.example.com/feed"})
	c.pushOK(t, c.a, sub, "applied")
	c.mirror = contract.PodcastID(c.namespace, sub["op_id"].(string))
	c.generation = contract.GenerationID(c.namespace, c.mirror, sub["op_id"].(string))
	c.fetchFor(t, c.mirror, c.generation, idFeed(t, c.clock, feed...))
	c.clock += minute
	c.fetchFor(t, c.mirror, c.generation, idFeed(t, c.clock, feed...), "https://example.com/feed")
	if got := c.records()["podcast/"+c.mirror+"/subscription"]; !strings.Contains(got, `"state":"merged"`) {
		t.Fatalf("the mirror is not merged: %s", got)
	}
	c.advanceBase(t, c.headRevision())
	return c
}

// offline runs do at B's clock.
func (c *costLibrary) offline(do func()) {
	now := c.clock
	c.clock = c.old
	do()
	c.old, c.clock = c.clock, now
}

func (c *costLibrary) push(d *device, facts []map[string]any) {
	c.t.Helper()
	for _, r := range c.env.push(d, facts...) {
		if r.Status != "accepted" || outcome(r) != "applied" {
			c.t.Fatalf("a push: %s %s", r.Status, outcome(r))
		}
	}
}

// costs are the requests measured: each prepares its round and returns what
// is timed.
var costs = []struct {
	name string
	of   func(c *costLibrary, round int) func()
}{
	{"an offline phone's 100 marks", func(c *costLibrary, round int) func() {
		var facts []map[string]any
		c.offline(func() {
			for _, r := range c.refs[round*100 : (round+1)*100] {
				facts = append(facts, c.lfact(c.b, "episode.mark_played", r, map[string]any{"reset_position": true}, c.seen))
			}
		})
		return func() { c.push(c.b, facts) }
	}},
	{"an offline phone's 10 checkpoints", func(c *costLibrary, _ int) func() {
		var facts []map[string]any
		c.offline(func() {
			for range 10 {
				c.ordinal++
				c.clock += minute
				facts = append(facts, c.lfact(c.b, "session.checkpoint", c.listened, checkpoint(c.session, c.ordinal, c.ordinal*minute, c.ordinal*minute), c.seen))
			}
		})
		return func() { c.push(c.b, facts) }
	}},
	{"an observation of a merged-away podcast", func(c *costLibrary, round int) func() {
		c.clock += hour
		f, _ := observationFact(c.env, c.a, c.mirror, c.generation, fmt.Sprintf("new%d", round), 100, c.clock-100*day)
		return func() { c.push(c.a, []map[string]any{f}) }
	}},
	// PROTOCOL §17.13.
	{"the replay base's move over 40 commits", func(c *costLibrary, _ int) func() {
		c.favorites(40)
		return func() { c.advanceBase(c.t, c.headRevision()) }
	}},
	// PROTOCOL §17.10, §17.12, with years of compacted listening in the
	// larger account's archive.
	{"a pull of 40 commits", func(c *costLibrary, round int) func() {
		if round == 0 {
			addCompactedHistory(c.t, c.env, 2_000*c.pods*c.pods)
		}
		from := c.env.head()
		c.favorites(40)
		return func() {
			page, err := c.svc.Pull(context.Background(), protocol.PullRequest{AccountID: c.account, Cursor: from,
				InstallID: c.b.inst.InstallID, Protocol: protocol.Version2, Limit: 40})
			if err != nil {
				c.t.Fatal(err)
			}
			pulled := 0
			for _, item := range page.Items {
				if m, ok := item.(map[string]any); ok && m["commit"] != nil {
					pulled++
				}
			}
			if pulled != 40 {
				c.t.Fatalf("the pull carried %d commits", pulled)
			}
		}
	}},
}

// favorites are n commits of phone A.
func (c *costLibrary) favorites(n int) {
	c.t.Helper()
	for i := range n {
		c.clock += minute
		c.pushOK(c.t, c.a, c.lfact(c.a, "favorite.set", c.refs[i], map[string]any{"on": c.clock/minute%2 == 0}), "applied")
	}
}

// A push, a pull and the daily move of the replay base cost what they carry,
// never the library's size: each is taken in a library of one podcast and in
// one of eight of the same size, turn by turn, as the least processor time of
// a few rounds, so other work on the machine does not count. Work that read
// the whole library would take eight times as long in the larger; twice
// is the limit.
func TestCostsFollowWhatTheyCarry(t *testing.T) {
	small, large := newCostLibrary(t, 1), newCostLibrary(t, 8)
	for _, cost := range costs {
		least := map[*costLibrary]time.Duration{small: time.Hour, large: time.Hour}
		for round := range 5 {
			for _, c := range []*costLibrary{small, large} {
				do := cost.of(c, round)
				runtime.GC() // what came before is not this round's
				begin := processorTime(t)
				do()
				least[c] = min(least[c], processorTime(t)-begin)
			}
		}
		t.Logf("%s: %v in %d episodes, %v in %d", cost.name, least[small], costPer, least[large], 8*costPer)
		if least[large] > 2*least[small]+3*time.Millisecond {
			t.Errorf("%s takes %v in %d episodes and %v in %d: it grows with the library", cost.name, least[small], costPer, least[large], 8*costPer)
		}
	}
}

// processorTime is the processor time this process has used.
func processorTime(t *testing.T) time.Duration {
	t.Helper()
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		t.Fatal(err)
	}
	return time.Duration(u.Utime.Nano() + u.Stime.Nano())
}

// A recovery of an account without a replay base derives it from its whole
// archive (the daily job has not built the base yet). Its derivation runs
// beside the server's one writer: a probe writes every 20 ms throughout, as
// another device's push would, and never waits for more than a part of it.
func TestRecoveryLeavesTheWriterToOthers(t *testing.T) {
	l := newLibrary(t, 1, 700)
	backup := l.env.backup(t)
	atBackup := l.headSeq(t)
	l.clock += day
	var marks []map[string]any
	for _, ref := range l.all[:300] {
		marks = append(marks, l.lfact(l.a, "episode.mark_unplayed", ref, map[string]any{}))
	}
	l.push(l.a, marks...)
	lost := entries(l.logCommits(t, atBackup))
	l.restore(t, backup)
	l.dropRestoreCheckpoint(t)
	viewstest.Skip(l.svc.Store) // the restarted store's read-model check would count too
	l.svc.StagingThreshold = 1  // as an archive over the default threshold does
	r, _ := l.startRecovery(t, l.successor(t, l.a), nil)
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
			if err := l.svc.Store.Write(t.Context(), func(*storage.WriteTx) error { return nil }); err != nil {
				t.Error(err)
				return
			}
			longest.Store(max(longest.Load(), int64(time.Since(t0))))
		}
	}()
	begin := time.Now()
	resp := r.upload(t, lost)
	waitFor(t, func() bool {
		pending, err := l.svc.DerivationPending(t.Context(), l.account)
		return err == nil && !pending
	})
	took := time.Since(begin)
	close(stop)
	<-done
	if st := statuses(resp); st["joined"] != len(lost) || len(st) != 1 {
		t.Fatalf("the upload: %v", st)
	}
	hold := time.Duration(longest.Load())
	t.Logf("the recovery took %v; the writer kept a write waiting at most %v", took, hold)
	if hold > took/2 {
		t.Errorf("the recovery took %v and kept the writer from others for %v of it", took, hold)
	}
}

// addCompactedHistory archives n facts before the account's history, their
// bodies compacted, as years of listening leave them.
func addCompactedHistory(t *testing.T, e *env, n int) {
	t.Helper()
	if err := e.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		ctx, sqlTx := storage.RawWriteForTesting(tx)
		stmt, err := sqlTx.PrepareContext(ctx, `INSERT INTO facts (account_id, op_id, content_hash, fact, receipt, type, type_version, outcome,
			frontier, epoch, seq, receipt_index, pub_epoch, pub_seq) VALUES (?, ?, ?, NULL, NULL, 'favorite.set', 1, 'applied', '[]', 0, ?, 0, 0, ?)`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for i := range n {
			if _, err := stmt.ExecContext(ctx, e.account, fmt.Sprintf("00000000-0000-4000-9000-%012x", i), fmt.Sprintf("%064x", i), i+1,
				i+1); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
