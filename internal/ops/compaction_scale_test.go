package ops

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

const perDay = 2 // a day's listening actions

type library struct {
	e     *env
	rng   *rand.Rand
	pods  [][2]string // podcast, generation
	refs  [][]map[string]any
	clock *int64
}

// buildLibrary is a household's library: 4 podcasts of 20 episodes observed
// together, then 70 days of listening from two phones.
func buildLibrary(t *testing.T) *library {
	clock := int64(1_400_000_000_000)
	e := newEnvIDs(t, contract.NewUUID(), contract.NewUUID(), 1, &clock)
	// The store records commit times by the library's clock, as the
	// server's store does by its own (the recovery floor reads them).
	e.storeOpts = []storage.OpenOption{storage.WithClock(func() time.Time { return time.UnixMilli(clock) })}
	if err := e.svc.Store.Close(); err != nil {
		t.Fatal(err)
	}
	e.reopen(t)
	l := &library{e: e, rng: rand.New(rand.NewPCG(5, 6)), clock: &clock}
	a := e.device("A")
	e.device("B")
	for p := 0; p < 4; p++ {
		sub := e.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": fmt.Sprintf("https://example.com/%d.xml", p)})
		e.push(a, sub)
		pid := contract.PodcastID(e.namespace, sub["op_id"].(string))
		gid := contract.GenerationID(e.namespace, pid, sub["op_id"].(string))
		l.pods = append(l.pods, [2]string{pid, gid})
		var refs []map[string]any
		for i := 0; i < 20; i++ {
			r := e.episodeRef(pid, gid, fmt.Sprintf("p%d-e%d", p, i))
			r["occurrence"].(map[string]any)["title"] = fmt.Sprintf("Episode %d", i)
			refs = append(refs, r)
		}
		l.refs = append(l.refs, refs)
		e.push(a, l.observe(a, p, refs))
	}
	for range 70 {
		clock += 86_400_000
		l.day(perDay)
	}
	return l
}

func (l *library) observe(d *device, p int, refs []map[string]any) map[string]any {
	var items []any
	targets := []any{}
	for i, r := range refs {
		fields := map[string]any{"title": r["occurrence"].(map[string]any)["title"], "pub_date": *l.clock - int64(len(refs)-i)*86_400_000,
			"media": map[string]any{"url": "https://cdn.example.com/" + r["episode_id"].(string) + ".mp3", "size": "1000", "mime_type": "audio/mpeg",
				"duration": int64(3_600_000)}}
		if i%7 == 0 {
			fields["media"] = nil
		}
		items = append(items, map[string]any{"episode": copyRef(r), "fields": fullItem(fields)})
		targets = append(targets, map[string]any{"entity": "episode", "id": r["episode_id"]})
	}
	sort.Slice(targets, func(i, j int) bool {
		return targets[i].(map[string]any)["id"].(string) < targets[j].(map[string]any)["id"].(string)
	})
	targets = append(targets, map[string]any{"entity": "podcast", "id": l.pods[p][0]})
	payload := map[string]any{"podcast_id": l.pods[p][0], "batch_id": newID(), "parser_version": "test/1", "fetch_time": *l.clock, "items": items}
	b, _ := contract.Canonical(payload)
	v, _ := contract.DecodeJSON(b)
	deps := []string{}
	if d.last != "" {
		deps = append(deps, d.last)
	}
	return l.e.fact(d, "catalog.observe", deps, targets, v.(map[string]any))
}

// newEpisodes observes n new episodes, each in a random podcast, as its
// feed publishes them.
func (l *library) newEpisodes(n int) {
	a := l.e.devices["A"]
	for range n {
		p := l.rng.IntN(len(l.pods))
		r := l.e.episodeRef(l.pods[p][0], l.pods[p][1], fmt.Sprintf("p%d-e%d", p, len(l.refs[p])))
		r["occurrence"].(map[string]any)["title"] = fmt.Sprintf("Episode %d", len(l.refs[p]))
		l.refs[p] = append(l.refs[p], r)
		l.e.push(a, l.observe(a, p, []map[string]any{r}))
	}
}

// day is a day's listening: an hour or two in a few sessions with
// checkpoints, marks and queue changes, from two phones.
func (l *library) day(n int) {
	e, r := l.e, l.rng
	for i := 0; i < n; i++ {
		*l.clock += int64(r.IntN(60)+1) * minute
		d := e.devices[[]string{"A", "B"}[r.IntN(2)]]
		p := r.IntN(len(l.pods))
		ref := copyRef(l.refs[p][r.IntN(len(l.refs[p]))])
		switch k := r.IntN(6); {
		case k < 3:
			s := contract.NewUUID()
			e.push(d, e.lfact(d, "session.start", ref, start(s, 0, true)))
			e.push(d, e.lfact(d, "session.checkpoint", copyRef(ref), checkpoint(s, 1, 20*minute, 20*minute)))
			e.push(d, e.lfact(d, "session.end", copyRef(ref), end(s, 2, 40*minute, 40*minute, "ended", r.IntN(2) == 0, true, true)))
		case k == 3:
			e.push(d, e.lfact(d, "episode.mark_played", ref, map[string]any{"reset_position": true}))
		case k == 4:
			key, id := keyBetween(e.t, "", "")
			e.push(d, e.fact(d, "queue.add", depsOf(d), epTarget(ref), map[string]any{"members": []any{map[string]any{"episode": ref, "key": key,
				"position_id": id}}, "place": atEnd()}))
		default:
			e.push(d, e.fact(d, "queue.remove", depsOf(d), epTarget(ref), map[string]any{"episodes": []any{ref}, "reason": "user"}))
		}
	}
}

func depsOf(d *device) []string {
	if d.last == "" {
		return nil
	}
	return []string{d.last}
}

// A household's months of use, compacted by the daily job (PROTOCOL §17.4,
// §17.17): the first job of a migrated library, then compact-file with the
// server stopped, then a job a day while new episodes arrive. Every
// transaction stays within the budget, a day's run writes in proportion to
// what crosses the floor that day, never to the library, and at the end the
// account still equals its records and rebuilds.
func TestCompactionOverMonthsOfUse(t *testing.T) {
	l := buildLibrary(t)
	e := l.e
	migrated(t, e)
	var backups atomic.Int64
	job := dailyJob(t, e, &backups)
	rep := job.runOne(t)
	if rep.Err != nil || rep.Held != "" || !compacted(t, e) {
		t.Fatalf("the first compaction: %+v", rep)
	}
	checkBudget(t, rep.Compact)
	checkRebuild(t, e.svc, e.account)

	before := records(t, e)
	dir := e.svc.Store.Dir()
	if err := e.svc.Store.Close(); err != nil {
		t.Fatal(err)
	}
	shrink, err := storage.CompactFile(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	if shrink.After >= shrink.Before {
		t.Errorf("compact-file left the file at %d bytes, it was %d", shrink.After, shrink.Before)
	}
	e.reopen(t)
	if records(t, e) != before {
		t.Fatal("compact-file changed records")
	}
	job.Svc = e.svc

	for d := range 4 {
		*l.clock += 86_400_000
		l.newEpisodes(1)
		l.day(perDay)
		rep := job.runOne(t)
		if rep.Err != nil || rep.Held != "" || rep.First {
			t.Fatalf("day %d's job: %+v", d, rep)
		}
		checkBudget(t, rep.Compact)
		// Each node's contributions, its forms and its body, and the commits
		// crossing the log floor.
		if limit := 64*int(rep.Compact.Folded) + 4*rep.Compact.LogDeleted + 64; rep.Compact.TotalRows > limit {
			t.Errorf("day %d's compaction wrote %d rows for %d nodes and %d log commits (limit %d)", d, rep.Compact.TotalRows, rep.Compact.Folded,
				rep.Compact.LogDeleted, limit)
		}
	}
	checkRebuild(t, e.svc, e.account)
}

func checkBudget(t *testing.T, r CompactReport) {
	t.Helper()
	if r.MaxRows > CompactionMaxRows || r.MaxBytes > CompactionMaxBytes {
		t.Fatalf("a transaction over the budget: %d rows, %d bytes", r.MaxRows, r.MaxBytes)
	}
}

// The largest body a push may carry, an observation of a feed's whole
// episode list, is compacted in steps, within the budget, and changes no
// record.
func TestLargestSingleBody(t *testing.T) {
	const n = 1200
	clock := int64(1_600_000_000_000)
	e := newEnvIDs(t, contract.NewUUID(), contract.NewUUID(), 1, &clock)
	l := &library{e: e, rng: rand.New(rand.NewPCG(8, 9)), clock: &clock}
	a := e.device("A")
	sub := e.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://example.com/big.xml"})
	e.push(a, sub)
	pid := contract.PodcastID(e.namespace, sub["op_id"].(string))
	l.pods = [][2]string{{pid, contract.GenerationID(e.namespace, pid, sub["op_id"].(string))}}
	var refs []map[string]any
	for i := 0; i < n; i++ {
		r := e.episodeRef(pid, l.pods[0][1], fmt.Sprintf("big-%d", i))
		r["occurrence"].(map[string]any)["title"] = fmt.Sprintf("Episode %d", i)
		refs = append(refs, r)
	}
	e.push(a, l.observe(a, 0, refs))
	clock += minute
	e.push(a, e.lfact(a, "favorite.set", copyRef(refs[0]), map[string]any{"on": true}))
	before := records(t, e)
	f := headPosition(t, e)
	rep, err := Compact(context.Background(), e.svc, e.account, CompactOptions{F: f, LogFloor: f[1], Horizon: 1})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Large == 0 {
		t.Fatalf("an observation of %d items was not compacted in steps: %+v", n, rep)
	}
	checkBudget(t, rep)
	if after := records(t, e); after != before {
		t.Fatal("compaction changed records")
	}
}

func records(t *testing.T, e *env) string {
	var out strings.Builder
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		rows, err := r.Account(e.account).Records(nil)
		for _, x := range rows {
			out.WriteString(x.Entity + x.EntityID + x.FieldGroup + x.Value + x.Provenance)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return out.String()
}
