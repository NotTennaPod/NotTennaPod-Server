package ops

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/viewstest"
)

const hour = 60 * minute

// pushBudgetLibrary is an account of pods podcasts of 2,000 episodes each,
// subscribed and observed by phone A, 80 % of them marked played, a push
// every two hours, and phone B, which last synchronized right after the first
// subscription and has been offline since: its facts are older than
// everything the account gained since, so the server places each of them
// before that history, one after another (PROTOCOL §7.2).
type pushBudgetLibrary struct {
	*env
	b    *device
	refs []map[string]any // the first podcast's episodes
	seen string           // the last fact B pulled: the first subscription
	old  int64            // B's clock: just after it
}

func newPushBudgetLibrary(t *testing.T, pods int) *pushBudgetLibrary {
	t.Helper()
	const per = 2000
	e := newEnv(t)
	e.noRebuild = "a measurement of a large library (the placement tests check the order a rebuild gives)"
	viewstest.Skip(e.svc.Store) // the read model's own check would count
	l := &pushBudgetLibrary{env: e}
	a := e.device("A")
	for k := range pods {
		sub, subscribed, refs := observedPodcast(t, e, a, k, per)
		if k == 0 {
			l.seen, l.old = sub, subscribed
		}
		for b := 0; b < per*8/10; b += 500 {
			e.clock += 2 * hour
			var marks []map[string]any
			for _, ref := range refs[b:min(b+500, per*8/10)] {
				marks = append(marks, e.lfact(a, "episode.mark_played", ref, map[string]any{"reset_position": false}))
			}
			e.push(a, marks...)
		}
		if k == 0 {
			l.refs = refs
		}
	}
	e.clock += minute
	l.b = e.device("B")
	return l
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
		facts = append(facts, observationFact(e, a, p, items, targets))
	}
	for len(facts) > 0 {
		n := min(10, len(facts))
		e.clock += 2 * hour
		e.push(a, facts[:n]...)
		facts = facts[n:]
	}
	return sub, subscribed, refs
}

// observationFact is device a's catalog.observe of podcast p's items, with
// their episode targets (sorted by the server's rule) and the podcast's.
func observationFact(e *env, a *device, p string, items, targets []any) map[string]any {
	sort.Slice(targets, func(i, j int) bool {
		return targets[i].(map[string]any)["id"].(string) < targets[j].(map[string]any)["id"].(string)
	})
	targets = append(targets, map[string]any{"entity": "podcast", "id": p})
	payload := map[string]any{"podcast_id": p, "batch_id": newID(), "parser_version": "test/1", "fetch_time": e.clock, "items": items}
	raw, _ := contract.Canonical(payload)
	v, _ := contract.DecodeJSON(raw)
	return e.fact(a, "catalog.observe", []string{a.last}, targets, v.(map[string]any))
}

// offline builds facts as B made them while offline (f is called with B's
// clock), then sets the clock back to now.
func (l *pushBudgetLibrary) offline(f func()) {
	now := l.clock
	l.clock = l.old
	f()
	l.old = l.clock
	l.clock = now
}

// timedPush pushes facts from B and returns the time the server took; every
// fact must be accepted.
func (l *pushBudgetLibrary) timedPush(t *testing.T, facts []map[string]any) time.Duration {
	t.Helper()
	begin := time.Now()
	res := l.push(l.b, facts...)
	elapsed := time.Since(begin)
	for _, r := range res {
		if r.Status != "accepted" || outcome(r) != "applied" {
			t.Fatalf("B's push: %s %s", r.Status, outcome(r))
		}
	}
	return elapsed
}

// What a push costs the server follows what it carries and the entities it
// touches, never the library's size: an offline phone's push of one
// 500-episode mark-played action, and its pushes of 10 listening
// checkpoints, take the same time within 1.5× in a library of 2,000 episodes
// and in one of 20,000 (the touched podcast is the same size in both). Such a
// phone's facts are placed one after another before the history the
// account gained while it was offline (PROTOCOL §7.2), so the room between
// two causal ranks there is used up again and again.
func TestPushCostFollowsWhatItCarries(t *testing.T) {
	if testing.Short() || raceEnabled {
		t.Skip("load test (make check runs it without the race detector)")
	}
	type cost struct{ mark, checkpoints time.Duration }
	measure := func(pods int) cost {
		l := newPushBudgetLibrary(t, pods)
		// Three 500-episode actions (the median): each is one push.
		var marks []time.Duration
		for round := range 3 {
			var facts []map[string]any
			l.offline(func() {
				for _, ref := range l.refs[round*500 : (round+1)*500] {
					facts = append(facts, l.lfact(l.b, "episode.mark_played", ref, map[string]any{"reset_position": true}, l.seen))
				}
			})
			marks = append(marks, l.timedPush(t, facts))
		}
		slices.Sort(marks)
		// A listening session: its start and 14 checkpoints, then six pushes
		// of 10 checkpoints (their mean): a minute of listening each.
		ref, session := l.refs[len(l.refs)-1], newID()
		var facts []map[string]any
		ordinal := int64(0)
		next := func() {
			ordinal++
			l.clock += minute
			facts = append(facts, l.lfact(l.b, "session.checkpoint", ref, checkpoint(session, ordinal, ordinal*minute, ordinal*minute), l.seen))
		}
		l.offline(func() {
			facts = append(facts, l.lfact(l.b, "session.start", ref, start(session, 0, true), l.seen))
			for range 14 {
				next()
			}
		})
		l.timedPush(t, facts)
		var total time.Duration
		for range 6 {
			facts = facts[:0]
			l.offline(func() {
				for range 10 {
					next()
				}
			})
			total += l.timedPush(t, facts)
		}
		c := cost{mark: marks[1], checkpoints: total / 6}
		t.Logf("%d episodes: a 500-episode action %v (pushes %v), a push of 10 checkpoints %v", pods*2000, c.mark, marks, c.checkpoints)
		return c
	}
	small, large := measure(1), measure(10)
	if large.mark > small.mark*3/2 {
		t.Errorf("a 500-episode action took %v in 20,000 episodes, %v in 2,000: more than 1.5×", large.mark, small.mark)
	}
	if large.checkpoints > small.checkpoints*3/2 {
		t.Errorf("a push of 10 checkpoints took %v in 20,000 episodes, %v in 2,000: more than 1.5×", large.checkpoints, small.checkpoints)
	}
}

// What an observation of a merged-away podcast costs the server follows what
// it carries, never the library's size or the survivor's: a phone that still
// names the mirror a feed moved away from (PROTOCOL §9.7) observes 150 new
// episodes, each redirected through the merge to the survivor, three times.
// The push takes the same time within 1.5× in a library of 2,000 episodes
// and in one of 20,000 (the merged podcasts are the same size in both), and
// the third within 1.5× of the first, although the survivor gained 300
// episodes between them.
func TestObservingAMergedAwayPodcastCostsWhatItCarries(t *testing.T) {
	if testing.Short() || raceEnabled {
		t.Skip("load test (make check runs it without the race detector)")
	}
	measure := func(pods int) time.Duration {
		c := newCatalogEnv(t)
		c.noRebuild = "a measurement of a large library (the merge tests check what a rebuild gives)"
		c.replayCheck = false       // its full replays would count
		viewstest.Skip(c.svc.Store) // the read model's own check would count
		a := c.device("A")
		for k := range pods {
			observedPodcast(t, c.env, a, k, 2000)
		}
		// The same feed subscribed at a mirror URL, which then redirects
		// permanently to the survivor's: the mirror is merged into it.
		c.clock += hour
		feed := []idItem{}
		for i := range 20 {
			feed = append(feed, idItem{fmt.Sprintf("ep%d", i), fmt.Sprintf("Episode %d", i), fmt.Sprintf("https://cdn.example.com/ep%d.mp3", i), c.clock - int64(20-i)*day})
		}
		c.serverFetch(t, idFeed(t, c.clock, feed...), "")
		c.clock += minute
		sub := c.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://mirror.example.com/feed"})
		c.pushOK(t, a, sub, "applied")
		p2 := contract.PodcastID(c.namespace, sub["op_id"].(string))
		g2 := contract.GenerationID(c.namespace, p2, sub["op_id"].(string))
		c.fetchFor(t, p2, g2, idFeed(t, c.clock, feed...))
		c.clock += minute
		c.fetchFor(t, p2, g2, idFeed(t, c.clock, feed...), "https://example.com/feed")
		if got := c.records()["podcast/"+p2+"/subscription"]; !strings.Contains(got, `"state":"merged"`) {
			t.Fatalf("the mirror is not merged: %s", got)
		}
		// Three observations naming the mirror, of 150 new episodes each (the median).
		var pushes []time.Duration
		for round := range 3 {
			c.clock += hour
			var items []any
			targets := []any{}
			for i := range 150 {
				guid := fmt.Sprintf("new%d-%d", round, i)
				ref := c.episodeRef(p2, g2, guid)
				fields := map[string]any{"title": "Episode " + guid, "pub_date": c.clock - int64(150-i)*minute,
					"media": map[string]any{"url": "https://cdn.example.com/" + guid + ".mp3", "size": "1000", "mime_type": "audio/mpeg", "duration": int64(0)}}
				items = append(items, map[string]any{"episode": ref, "fields": fullItem(fields)})
				targets = append(targets, map[string]any{"entity": "episode", "id": ref["episode_id"]})
			}
			f := observationFact(c.env, a, p2, items, targets)
			begin := time.Now()
			res := c.push(a, f)
			pushes = append(pushes, time.Since(begin))
			if res[0].Status != "accepted" || outcome(res[0]) != "applied" {
				t.Fatalf("the observation: %s %s", res[0].Status, outcome(res[0]))
			}
		}
		t.Logf("%d episodes: observations of 150 new episodes of a merged-away podcast %v", pods*2000, pushes)
		if pushes[2] > pushes[0]*3/2 {
			t.Errorf("%d episodes: the third observation took %v, the first %v: more than 1.5×", pods*2000, pushes[2], pushes[0])
		}
		slices.Sort(pushes)
		return pushes[1]
	}
	small, large := measure(1), measure(10)
	if large > small*3/2 {
		t.Errorf("an observation of a merged-away podcast took %v in 20,000 episodes, %v in 2,000: more than 1.5×", large, small)
	}
}
