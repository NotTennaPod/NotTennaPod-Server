package ops

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/viewstest"
)

// A household's library at scale (NTP_COMPACTION_SCALE): podcasts whose
// episodes were observed in feed-sized batches, and years of daily
// listening from two phones.
type scaleShape struct {
	name                 string
	podcasts, perPodcast int
	days, perDay         int
	later                int // the days of use after the first compaction (TestFirstCompactionScale)
}

func compactionShape() scaleShape {
	switch os.Getenv("NTP_COMPACTION_SCALE") {
	case "26k": // the owner's household: about 70 podcasts and 26,000 episodes
		return scaleShape{"26k", 70, 375, 730, 12, 365}
	case "100k": // the supported top end, ten years of history
		return scaleShape{"100k", 100, 1000, 3650, 6, 365}
	}
	return smallHousehold()
}

// The race run needs the same 70-day timeline, two phones and concurrent
// pushes during compaction. The ordinary run measures the larger history.
func smallHousehold() scaleShape {
	if raceEnabled && testing.Short() {
		return scaleShape{"small", 4, 20, 70, 1, 3}
	}
	return scaleShape{"small", 8, 60, 70, 8, 35}
}

type library struct {
	e     *env
	rng   *rand.Rand
	pods  [][2]string // podcast, generation
	refs  [][]map[string]any
	days  []([2]int64) // the head at the end of each day
	clock *int64
}

func buildLibrary(t *testing.T, s scaleShape) *library {
	clock := int64(1_400_000_000_000)
	e := newEnvIDs(t, contract.NewUUID(), contract.NewUUID(), 1, &clock)
	// The store records commit times by the library's clock, as the
	// server's store does by its own (the recovery floor reads them).
	e.storeOpts = []storage.OpenOption{storage.WithClock(func() time.Time { return time.UnixMilli(clock) })}
	if err := e.svc.Store.Close(); err != nil {
		t.Fatal(err)
	}
	e.reopen(t)
	if s.name != "small" {
		// At scale every commit's full read-model build would dominate: the
		// read model's own scale tests check it.
		viewstest.Skip(e.svc.Store)
	}
	l := &library{e: e, rng: rand.New(rand.NewPCG(5, 6)), clock: &clock}
	a := e.device("A")
	e.device("B")
	for p := 0; p < s.podcasts; p++ {
		sub := e.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": fmt.Sprintf("https://example.com/%d.xml", p)})
		e.push(a, sub)
		pid := contract.PodcastID(e.namespace, sub["op_id"].(string))
		gid := contract.GenerationID(e.namespace, pid, sub["op_id"].(string))
		l.pods = append(l.pods, [2]string{pid, gid})
		var refs []map[string]any
		for i := 0; i < s.perPodcast; i++ {
			r := e.episodeRef(pid, gid, fmt.Sprintf("p%d-e%d", p, i))
			r["occurrence"].(map[string]any)["title"] = fmt.Sprintf("Episode %d", i)
			refs = append(refs, r)
		}
		l.refs = append(l.refs, refs)
		for start := 0; start < len(refs); start += 250 {
			e.push(a, l.observe(a, p, refs[start:min(start+250, len(refs))]))
		}
	}
	for d := 0; d < s.days; d++ {
		clock += 86_400_000
		l.day(s.perDay)
		l.days = append(l.days, headPosition(t, e))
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

func space(t *testing.T, e *env) (map[string]int64, int64, int64) {
	var tables map[string]int64
	var live, file int64
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		var err error
		tables, live, file, err = r.SpaceForTesting()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return tables, live, file
}

func spaceLine(tables map[string]int64) string {
	var names []string
	for n := range tables {
		names = append(names, n)
	}
	sort.Slice(names, func(i, j int) bool { return tables[names[i]] > tables[names[j]] })
	var parts []string
	for _, n := range names[:min(len(names), 18)] {
		parts = append(parts, fmt.Sprintf("%s %.1f MB", n, float64(tables[n])/1e6))
	}
	return strings.Join(parts, ", ")
}

// CompactionDayBudget100k (the small shape by default; NTP_COMPACTION_SCALE
// 26k or 100k for the household and the top end): the first compaction of a
// library and then one day's, each within the transaction budget, the day's
// work in proportion to the nodes crossing F that day; with the sizes before
// and after, and the push and queue replay times before and after.
func TestCompactionDayBudget(t *testing.T) {
	s := compactionShape()
	if s.name != "small" && (testing.Short() || raceEnabled) {
		t.Skip("scale run")
	}
	began := time.Now()
	l := buildLibrary(t, s)
	e := l.e
	t.Logf("%s library: %d podcasts × %d episodes, %d days, built in %v", s.name, s.podcasts, s.perPodcast, s.days, time.Since(began).Round(time.Second))
	tables, live, file := space(t, e)
	t.Logf("before: live %.1f MB, file %.1f MB; %s", float64(live)/1e6, float64(file)/1e6, spaceLine(tables))
	vacuumed := func(when string) {
		tables, live, _, err := e.svc.Store.VacuumedSpaceForTesting(context.Background(), filepath.Join(t.TempDir(), "vacuumed.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%s, vacuumed (a backup, compact-file): %.1f MB; %s", when, float64(live)/1e6, spaceLine(tables))
	}
	vacuumed("before")
	pushTime := func() time.Duration {
		d := e.devices["A"]
		best := time.Hour
		for i := 0; i < 5; i++ {
			*l.clock += minute
			s := contract.NewUUID()
			f := e.lfact(d, "session.start", copyRef(l.refs[0][0]), start(s, 0, true))
			t0 := time.Now()
			e.push(d, f)
			best = min(best, time.Since(t0))
		}
		return best
	}
	replayTime := func() time.Duration {
		t0 := time.Now()
		if _, err := fullQueue(e); err != nil {
			t.Fatal(err)
		}
		return time.Since(t0)
	}
	pushBefore, replayBefore := pushTime(), replayTime()

	// The first compaction: everything up to 30 days ago.
	f := l.days[len(l.days)-31]
	opt := CompactOptions{F: f, LogFloor: f[1], Horizon: *l.clock - 30*86_400_000}
	t0 := time.Now()
	first, err := Compact(context.Background(), e.svc, e.account, opt)
	if err != nil {
		t.Fatal(err)
	}
	firstTime := time.Since(t0)
	t.Logf("first compaction: %v, %d nodes, %d kept, %.1f MB of bodies freed, %d log commits, %d transactions (max %d rows, %.2f MiB), %d large",
		firstTime.Round(time.Millisecond), first.Folded, first.Kept, float64(first.Freed)/1e6, first.LogDeleted, first.Transactions, first.MaxRows,
		float64(first.MaxBytes)/(1<<20), first.Large)
	tables, live, file = space(t, e)
	t.Logf("after: live %.1f MB, file %.1f MB; %s", float64(live)/1e6, float64(file)/1e6, spaceLine(tables))
	vacuumed("after")
	checkBudget(t, first)

	// One more day, then that day's compaction.
	*l.clock += 86_400_000
	l.day(s.perDay)
	l.days = append(l.days, headPosition(t, e))
	f = l.days[len(l.days)-31]
	opt = CompactOptions{F: f, LogFloor: f[1], Horizon: *l.clock - 30*86_400_000}
	t0 = time.Now()
	day, err := Compact(context.Background(), e.svc, e.account, opt)
	if err != nil {
		t.Fatal(err)
	}
	dayTime := time.Since(t0)
	t.Logf("one day's compaction: %v, %d nodes, %d rows in %d transactions (max %d rows, %.2f MiB)", dayTime.Round(time.Millisecond), day.Folded,
		day.TotalRows, day.Transactions, day.MaxRows, float64(day.MaxBytes)/(1<<20))
	checkBudget(t, day)
	// In proportion to the nodes crossing F (each node's contributions, its
	// forms and its body), and to the commits crossing the log floor, never
	// to the library.
	if limit := 64*int(day.Folded) + 4*day.LogDeleted + 64; day.TotalRows > limit {
		t.Fatalf("a day's compaction wrote %d rows for %d nodes and %d log commits (limit %d)", day.TotalRows, day.Folded, day.LogDeleted, limit)
	}
	if path := os.Getenv("NTP_COMPACTION_PROFILE"); path != "" {
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		pprof.StartCPUProfile(f)
		for i := 0; i < 6; i++ {
			pushTime()
		}
		pprof.StopCPUProfile()
		f.Close()
	}
	pushAfter, replayAfter := pushTime(), replayTime()
	t.Logf("a session start's push: %v before, %v after; a full queue replay: %v before, %v after", pushBefore, pushAfter, replayBefore, replayAfter)
	if pushAfter > pushBefore*2+20*time.Millisecond {
		// Measured again before failing: a shared machine's pause is not the
		// compacted account's cost.
		pushBefore, pushAfter = min(pushBefore, pushTime()), min(pushAfter, pushTime())
		t.Logf("measured again: %v, %v", pushBefore, pushAfter)
	}
	if pushAfter > pushBefore*2+20*time.Millisecond {
		t.Fatalf("pushes are slower after compaction: %v, before %v", pushAfter, pushBefore)
	}
}

func checkBudget(t *testing.T, r CompactReport) {
	t.Helper()
	if r.MaxRows > CompactionMaxRows || r.MaxBytes > CompactionMaxBytes {
		t.Fatalf("a transaction over the budget: %d rows, %d bytes", r.MaxRows, r.MaxBytes)
	}
}

// LargestSingleBody: the largest body a push may carry (an observation of a
// feed's whole episode list, NTP_COMPACTION_LARGE items, 2,000 by default)
// is compacted by the large-node steps; the time and peak heap of its
// verification.
func TestLargestSingleBody(t *testing.T) {
	n := 2000
	if s := os.Getenv("NTP_COMPACTION_LARGE"); s != "" {
		fmt.Sscan(s, &n)
	}
	clock := int64(1_600_000_000_000)
	e := newEnvIDs(t, contract.NewUUID(), contract.NewUUID(), 1, &clock)
	if n > 2000 {
		viewstest.Skip(e.svc.Store)
	}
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
	t0 := time.Now()
	e.push(a, l.observe(a, 0, refs))
	t.Logf("an observation of %d items pushed in %v", n, time.Since(t0).Round(time.Millisecond))
	clock += minute
	e.push(a, e.lfact(a, "favorite.set", copyRef(refs[0]), map[string]any{"on": true}))
	before := records(t, e)
	measured := make(chan uint64, 1)
	stop := make(chan struct{})
	go func() {
		var peak uint64
		var m runtime.MemStats
		for {
			select {
			case <-stop:
				measured <- peak
				return
			case <-time.After(5 * time.Millisecond):
				runtime.ReadMemStats(&m)
				peak = max(peak, m.HeapInuse)
			}
		}
	}()
	f := headPosition(t, e)
	t0 = time.Now()
	rep, err := Compact(context.Background(), e.svc, e.account, CompactOptions{F: f, LogFloor: f[1], Horizon: 1})
	took := time.Since(t0)
	close(stop)
	peak := <-measured
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("compacted in %v (%d large), peak heap %.1f MB, %d transactions, max %d rows, %.2f MiB", took.Round(time.Millisecond), rep.Large,
		float64(peak)/1e6, rep.Transactions, rep.MaxRows, float64(rep.MaxBytes)/(1<<20))
	if n > CompactionMaxRows && rep.Large == 0 {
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

var _ = protocol.MaxOperations
