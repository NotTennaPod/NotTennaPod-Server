package ops

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/viewstest"
)

// recoveryLibrary is an account of pods podcasts of 2,000 episodes each,
// subscribed and observed by phone A and 80 % of them marked played, backed
// up; then a day of A's use the backup lacks: one 450-episode mark-unplayed
// action in the first podcast and a listening session of 30 checkpoints.
type recoveryLibrary struct {
	*env
	a      *device
	backup string
	lost   []replicaCommit
	refs   []map[string]any // the first podcast's episodes
}

func newRecoveryLibrary(t *testing.T, pods int) *recoveryLibrary {
	t.Helper()
	const per = 2000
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

// recover restores the backup, lets the account gain one commit (another
// device's change), and times A's recovery upload of what it holds of the
// lost day: every lost commit, whole.
func (l *recoveryLibrary) recover(t *testing.T) time.Duration {
	t.Helper()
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
	begin := time.Now()
	resp := r.upload(t, list)
	elapsed := time.Since(begin)
	if st := statuses(resp); st["joined"] != len(list) || len(st) != 1 {
		t.Fatalf("the upload: %v", st)
	}
	return elapsed
}

// A recovery's derivation costs what the restored server lacks, never the
// library's size: the same day's recovery upload takes the same server time,
// within 1.5×, in a library of 2,000 episodes and in one of 20,000.
// NTP_RECOVERY_BUDGET_PODS sets the larger library's podcasts (10).
func TestRecoveryCostFollowsWhatWasLost(t *testing.T) {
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
	measure := func(pods int) time.Duration {
		begin := time.Now()
		l := newRecoveryLibrary(t, pods)
		built := time.Since(begin)
		d := l.recover(t)
		t.Logf("%d episodes: the recovery upload took %v (the library %v to build)", pods*2000, d, built)
		return d
	}
	small, large := measure(1), measure(pods)
	if large > small*3/2 {
		t.Errorf("the recovery upload took %v in %d episodes, %v in 2,000: more than 1.5×", large, pods*2000, small)
	}
}
