package ops

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/feed"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/sealed"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/viewstest"
)

// A compacted account and its uncompacted twin (PROTOCOL §17.4): two stores
// with the same account, namespace, devices and server choices, given the
// same pushes; only the second is compacted. Every compaction test compares
// the two after each step.

// twinRandom is a server's choices from a seed: two twins make the same
// decisions with the same IDs.
type twinRandom struct{ r *rand.Rand }

func newTwinRandom(seed uint64) *twinRandom {
	return &twinRandom{rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))}
}

func (s *twinRandom) DecisionID(string) string {
	var u [16]byte
	binary.BigEndian.PutUint64(u[:8], s.r.Uint64())
	binary.BigEndian.PutUint64(u[8:], s.r.Uint64())
	u[6] = u[6]&0x0f | 0x40
	u[8] = u[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:])
}

func (s *twinRandom) PositionID() [16]byte {
	var u [16]byte
	binary.BigEndian.PutUint64(u[:8], s.r.Uint64())
	binary.BigEndian.PutUint64(u[8:], s.r.Uint64())
	return u
}

func (s *twinRandom) Index(n int) int { return s.r.IntN(n) }

// newEnvIDs is newEnv for a given account and namespace, with the server's
// choices from seed. The rebuild invariant does not end it: a twin's test
// checks its own.
func newEnvIDs(t *testing.T, account, namespace string, seed uint64, clock *int64) *env {
	t.Helper()
	ctx := context.Background()
	store, err := storage.Open(ctx, viewstest.NewDataDir(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	box, err := sealed.LoadOrCreate(store.Dir())
	if err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, devices: map[string]*device{}, account: account, namespace: namespace, clockRef: clock}
	if err := store.Write(ctx, func(tx *storage.WriteTx) error { _, err := tx.CreateAccountWithIDs(account, namespace); return err }); err != nil {
		t.Fatal(err)
	}
	reg := protocol.NewRegistry()
	Register(reg)
	views, err := protocol.NewViewRegistry(filepath.Join(store.Dir(), "views"), nil)
	if err != nil {
		t.Fatal(err)
	}
	e.svc = &protocol.Service{Store: store, Registry: reg, Views: views, Box: box, Now: func() time.Time { return time.UnixMilli(*clock) },
		Random: newTwinRandom(seed)}
	return e
}

type twin struct {
	t     *testing.T
	clock int64
	base  *env // never compacted
	comp  *env // compacted
	devs  map[string][2]*device
	p, g  string // the twins' first podcast
	refs  map[string]map[string]any
	rng   *rand.Rand
	// pushes and answers, for the comparison of every push's answers
	steps int
	f     [2]int64 // the last F the compacted twin was compacted through
}

func newTwin(t *testing.T, seed uint64) *twin {
	account, namespace := contract.NewUUID(), contract.NewUUID()
	tw := &twin{t: t, clock: 1_700_000_000_000, devs: map[string][2]*device{}, refs: map[string]map[string]any{},
		rng: rand.New(rand.NewPCG(seed, 7))}
	tw.base = newEnvIDs(t, account, namespace, seed, &tw.clock)
	tw.comp = newEnvIDs(t, account, namespace, seed, &tw.clock)
	return tw
}

// device returns a device registered in both twins.
func (tw *twin) device(name string) *device {
	if d, ok := tw.devs[name]; ok {
		return d[0]
	}
	d := tw.base.device(name)
	c := &device{inst: d.inst}
	if err := tw.comp.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		return tx.Account(tw.comp.account).InsertInstallation(c.inst)
	}); err != nil {
		tw.t.Fatal(err)
	}
	tw.comp.devices[name] = c
	tw.devs[name] = [2]*device{d, c}
	return d
}

// push sends facts built on the base twin's device to both twins, and fails
// when their answers differ.
func (tw *twin) push(name string, facts ...map[string]any) []protocol.PushResult {
	tw.t.Helper()
	return tw.pushWith(name, nil, facts...)
}

func (tw *twin) pushWith(name string, stale *protocol.StaleConsent, facts ...map[string]any) []protocol.PushResult {
	tw.t.Helper()
	d := tw.devs[name]
	c := d[1]
	c.author, c.last = d[0].author, d[0].last
	rb := tw.pushTo(tw.base, d[0], nil, facts...)
	rc := tw.pushTo(tw.comp, c, stale, facts...)
	tw.steps++
	if a, b := answers(rb), answers(rc); a != b {
		tw.t.Fatalf("step %d: the twins answer differently:\n uncompacted %s\n compacted   %s", tw.steps, a, b)
	}
	return rb
}

func (tw *twin) pushTo(e *env, d *device, stale *protocol.StaleConsent, facts ...map[string]any) []protocol.PushResult {
	tw.t.Helper()
	var ops []protocol.PushOp
	acked := d.seq
	for _, f := range facts {
		a, err := protocol.ParseFact(f)
		if err != nil {
			tw.t.Fatal(err)
		}
		d.seq++
		ops = append(ops, protocol.PushOp{InstallSeq: d.seq, Fact: a})
	}
	if stale != nil {
		stale = &protocol.StaleConsent{Decision: stale.Decision, Through: d.seq}
	}
	inst := d.inst
	resp, err := e.svc.Push(context.Background(), protocol.PushRequest{AccountID: e.account, Cursor: e.head(), InstallID: inst.InstallID,
		AckedInstallSeq: acked, Operations: ops, Stale: stale}, func(tx *storage.WriteTx) (*storage.Installation, error) {
		i, err := tx.Account(e.account).Installation(inst.InstallID)
		return &i, err
	})
	if err != nil {
		tw.t.Fatal(err)
	}
	// A push that stopped consumed fewer slots than it sent.
	d.seq = resp.InstallWatermark
	return resp.Results
}

// answers is what a person's device learns from a push: each operation's
// status, outcome and reason (receipts' MACs and keys differ between twins).
func answers(rs []protocol.PushResult) string {
	var parts []string
	for _, r := range rs {
		parts = append(parts, fmt.Sprintf("%d:%s:%s:%v", r.InstallSeq, r.Status, outcome(r), r.Missing))
	}
	return strings.Join(parts, " ")
}

// compare fails when the twins' logical states differ: records byte for
// byte, and every archive and derived row as its readers see it.
func (tw *twin) compare(when string) {
	tw.t.Helper()
	ctx := context.Background()
	a, err := tw.base.svc.Store.LogicalStateForTesting(ctx, tw.base.account)
	if err != nil {
		tw.t.Fatal(err)
	}
	b, err := tw.comp.svc.Store.LogicalStateForTesting(ctx, tw.comp.account)
	if err != nil {
		tw.t.Fatal(err)
	}
	if d := diffStates(a, b); d != "" {
		tw.t.Fatalf("%s: the compacted twin differs from the uncompacted one:\n%s", when, d)
	}
	if d := tw.differs(); d != "" {
		tw.t.Fatalf("%s: %s", when, d)
	}
	if tw.f != ([2]int64{}) {
		if s := bodiesAfter(tw.t, tw.comp, tw.f); s != "" {
			tw.t.Fatalf("%s: %s", when, s)
		}
	}
	checkReplay(tw.t, tw.comp.svc, tw.comp.account)
}

func diffStates(a, b map[string][]string) string {
	var out []string
	tables := map[string]bool{}
	for k := range a {
		tables[k] = true
	}
	for k := range b {
		tables[k] = true
	}
	var names []string
	for k := range tables {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, table := range names {
		x, y := a[table], b[table]
		in := map[string]int{}
		for _, r := range x {
			in[r]++
		}
		for _, r := range y {
			in[r]--
		}
		n := 0
		for r, c := range in {
			if c != 0 && n < 6 {
				side := "only uncompacted"
				if c < 0 {
					side = "only compacted"
				}
				out = append(out, fmt.Sprintf("  %s (%s): %s", table, side, r))
				n++
			}
		}
	}
	sort.Strings(out)
	return strings.Join(out, "\n")
}

// compact runs a compaction of the compacted twin through F with the given
// options (F defaults to the head).
func (tw *twin) compact(opt CompactOptions) CompactReport {
	tw.t.Helper()
	if opt.F == ([2]int64{}) {
		opt.F = headPosition(tw.t, tw.comp)
	}
	if opt.LogFloor == 0 {
		opt.LogFloor = opt.F[1]
	}
	if opt.Horizon == 0 {
		opt.Horizon = 1
	}
	rep, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, opt)
	if err != nil {
		tw.t.Fatal(err)
	}
	if positionLess(tw.f, opt.F) {
		tw.f = opt.F
	}
	return rep
}

func headPosition(t testing.TB, e *env) [2]int64 {
	h := e.head()
	return [2]int64{h.Epoch, h.Seq}
}

// ---- a household's history

func (tw *twin) subscribe(name, url string) (string, string) {
	d := tw.device(name)
	sub := tw.base.fact(d, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": url})
	tw.push(name, sub)
	p := contract.PodcastID(tw.base.namespace, sub["op_id"].(string))
	return p, contract.GenerationID(tw.base.namespace, p, sub["op_id"].(string))
}

// episode returns a title's reference in the twins' first podcast.
func (tw *twin) episode(title string) map[string]any {
	if r, ok := tw.refs[title]; ok {
		return r
	}
	r := tw.base.episodeRef(tw.p, tw.g, "guid-"+title)
	r["occurrence"].(map[string]any)["title"] = title
	tw.refs[title] = r
	return r
}

func (tw *twin) lfact(name, typ, title string, payload map[string]any) map[string]any {
	var ref map[string]any
	if title != "" {
		ref = copyRef(tw.episode(title))
	}
	return tw.base.lfact(tw.device(name), typ, ref, payload)
}

func copyRef(r map[string]any) map[string]any {
	b, _ := contract.Canonical(r)
	v, _ := contract.DecodeJSON(b)
	return v.(map[string]any)
}

// observe builds a catalog.observe of titles; those in playable have media.
func (tw *twin) observe(name string, titles []string, playable map[string]bool) map[string]any {
	d := tw.device(name)
	sort.Strings(titles)
	var items []any
	targets := []any{}
	for _, title := range titles {
		fields := map[string]any{"title": title, "pub_date": tw.clock - int64(tw.rng.IntN(5))*86_400_000, "media": nil}
		if playable[title] {
			fields["media"] = map[string]any{"url": "https://cdn.example.com/" + title + ".mp3", "size": "1000", "mime_type": "audio/mpeg",
				"duration": int64(0)}
		}
		items = append(items, map[string]any{"episode": copyRef(tw.episode(title)), "fields": fullItem(fields)})
		targets = append(targets, map[string]any{"entity": "episode", "id": tw.episode(title)["episode_id"]})
	}
	sort.Slice(targets, func(i, j int) bool {
		return targets[i].(map[string]any)["id"].(string) < targets[j].(map[string]any)["id"].(string)
	})
	targets = append(targets, map[string]any{"entity": "podcast", "id": tw.p})
	payload := map[string]any{"podcast_id": tw.p, "batch_id": newID(), "parser_version": "test/1", "fetch_time": tw.clock, "items": items}
	b, _ := contract.Canonical(payload)
	v, _ := contract.DecodeJSON(b)
	deps := []string{}
	if d.last != "" {
		deps = append(deps, d.last)
	}
	return tw.base.fact(d, "catalog.observe", deps, targets, v.(map[string]any))
}

// day pushes one day of a household's use: new episodes observed (some
// without media, some gaining it), proposals, plays with checkpoints,
// played and favourite marks, queue changes, history removals and now and
// then a clear or a statistics reset, from two phones.
func (tw *twin) day(n int) {
	tw.t.Helper()
	r := tw.rng
	names := []string{"A", "B"}
	for i := 0; i < n; i++ {
		tw.clock += int64(r.IntN(40)+1) * minute
		name := names[r.IntN(2)]
		title := fmt.Sprintf("E%d", r.IntN(12))
		switch k := r.IntN(14); {
		case k < 2:
			titles := []string{title, fmt.Sprintf("E%d", r.IntN(12))}
			if titles[0] == titles[1] {
				titles = titles[:1]
			}
			playable := map[string]bool{}
			for _, x := range titles {
				playable[x] = r.IntN(3) > 0
			}
			tw.push(name, tw.observe(name, titles, playable))
		case k == 2:
			tw.push(name, tw.lfact(name, "discovery.propose", title, map[string]any{"podcast_id": tw.p, "generation_id": tw.g, "batch_id": newID(),
				"pub_date": tw.clock - 86_400_000, "newest_before_batch": tw.clock - 2*86_400_000, "action": []string{"inbox", "queue"}[r.IntN(2)],
				"policy_node": nil}))
		case k < 6:
			s := contract.NewUUID()
			pos := int64(r.IntN(50)) * minute
			tw.push(name, tw.lfact(name, "session.start", title, start(s, pos, true)))
			for o := int64(1); o <= int64(r.IntN(3)+1); o++ {
				tw.clock += minute
				tw.push(name, tw.lfact(name, "session.checkpoint", title, checkpoint(s, o, pos+o*minute, o*minute)))
			}
			if r.IntN(2) == 0 {
				tw.push(name, tw.lfact(name, "session.end", title, end(s, 9, pos+10*minute, 10*minute, "ended", r.IntN(3) == 0, true, true)))
			}
		case k == 6:
			tw.push(name, tw.lfact(name, "episode.mark_played", title, map[string]any{"reset_position": r.IntN(2) == 0}))
		case k == 7:
			tw.push(name, tw.lfact(name, "favorite.set", title, map[string]any{"on": r.IntN(3) > 0}))
		case k < 10:
			key, id := keyBetween(tw.t, "", "")
			tw.push(name, tw.qfact(name, "queue.add", map[string]any{"members": []any{map[string]any{"episode": copyRef(tw.episode(title)),
				"key": key, "position_id": id}}, "place": atEnd()}, title))
		case k == 10:
			key, id := keyBetween(tw.t, "", "")
			tw.push(name, tw.qfact(name, "queue.move", map[string]any{"episode": copyRef(tw.episode(title)), "key": key, "position_id": id,
				"place": atStart()}, title))
		case k == 11:
			tw.push(name, tw.qfact(name, "queue.remove", map[string]any{"episodes": []any{copyRef(tw.episode(title))}, "reason": "user"}, title))
		case k == 12:
			tw.push(name, tw.lfact(name, "history.remove", title, map[string]any{}))
		default:
			if r.IntN(2) == 0 {
				tw.push(name, tw.lfact(name, "history.clear", "", map[string]any{}))
			} else {
				tw.push(name, tw.lfact(name, "statistics.reset", "", map[string]any{}))
			}
		}
	}
}

func (tw *twin) qfact(name, typ string, payload map[string]any, title string) map[string]any {
	d := tw.device(name)
	deps := []string{}
	if d.last != "" {
		deps = append(deps, d.last)
	}
	r := tw.episode(title)
	targets := []any{map[string]any{"entity": "episode", "id": r["episode_id"], "generation": r["generation_id"]}}
	b, _ := contract.Canonical(payload)
	v, _ := contract.DecodeJSON(b)
	return tw.base.fact(d, typ, deps, targets, v.(map[string]any))
}

// newHousehold is a twin with one podcast subscribed on both phones.
func newHousehold(t *testing.T, seed uint64) *twin {
	tw := newTwin(t, seed)
	tw.p, tw.g = tw.subscribe("A", "https://example.com/feed.xml")
	tw.device("B")
	return tw
}

// pushBoth sends facts to both twins with the same consent (a discard is
// the person's choice on both).
func (tw *twin) pushBoth(name string, stale *protocol.StaleConsent, facts ...map[string]any) []protocol.PushResult {
	tw.t.Helper()
	d := tw.devs[name]
	c := d[1]
	c.author, c.last = d[0].author, d[0].last
	rb := tw.pushTo(tw.base, d[0], stale, facts...)
	rc := tw.pushTo(tw.comp, c, stale, facts...)
	tw.steps++
	if a, b := answers(rb), answers(rc); a != b {
		tw.t.Fatalf("step %d: the twins answer differently:\n uncompacted %s\n compacted   %s", tw.steps, a, b)
	}
	return rb
}

// discard pushes a phone's changes with discard consent (Use the server's
// library, PROTOCOL §17.7), then one change after them that depends on
// them, which is processed normally.
func (tw *twin) discard(name string, titles ...string) {
	tw.t.Helper()
	var facts []map[string]any
	for _, title := range titles {
		facts = append(facts, tw.lfact(name, "favorite.set", title, map[string]any{"on": tw.rng.IntN(2) == 0}))
	}
	r := tw.pushBoth(name, &protocol.StaleConsent{Decision: "discard"}, facts...)
	for _, x := range r {
		if x.Status != "accepted" || outcome(x) != "rejected/discarded" {
			tw.t.Fatalf("a discarded change: %+v", x)
		}
	}
	after := tw.lfact(name, "episode.mark_played", titles[0], map[string]any{"reset_position": false})
	if r := tw.push(name, after); r[0].Status != "accepted" || outcome(r[0]) != "applied" {
		tw.t.Fatalf("a change after a discard: %+v", r[0])
	}
}

// importBoth applies an import's podcast and its manifest to both twins
// (the server's choices are the twins' own, in step).
func (tw *twin) importBoth(x ImportPodcast) ImportedPodcast {
	tw.t.Helper()
	p := tw.base.applyImport(tw.t, x)
	if q := tw.comp.applyImport(tw.t, x); q.PodcastID != p.PodcastID {
		tw.t.Fatalf("the twins imported differently: %s, %s", p.PodcastID, q.PodcastID)
	}
	return p
}

// fetchBoth applies one server fetch of a podcast to both twins.
func (tw *twin) fetchBoth(podcast, generation string, f *feed.Feed, aliases ...string) {
	tw.t.Helper()
	id := newID()
	for _, e := range []*env{tw.base, tw.comp} {
		x := ServerFetch{PodcastID: podcast, GenerationID: generation, RefreshID: id, FetchTime: tw.clock, Feed: f, Aliases: aliases,
			Namespace: e.namespace, Bases: map[string]string{}}
		if err := e.svc.ServerCommit(context.Background(), e.account, func(ctx *protocol.ApplyContext) error {
			rc, err := CaptureRefresh(ctx, podcast)
			x.RefreshBy, x.Bases = rc.RefreshBy, rc.Bases
			return err
		}); err != nil {
			tw.t.Fatal(err)
		}
		if err := e.svc.ServerCommit(context.Background(), e.account, func(ctx *protocol.ApplyContext) error { return ApplyServerFetch(ctx, x) }); err != nil {
			tw.t.Fatal(err)
		}
	}
}

// householdImport is an Android backup's podcast: played and listened
// episodes, two rows of one episode (its statistics units) and a queue of
// three, in the backup's order.
func householdImport(t *testing.T, now int64) ImportPodcast {
	h := now - 3*day
	x := importPodcast(now,
		importItem{"guid-i1", "https://cdn.example.com/i1.mp3", now - 20*day, ImportRow{PlayState: "played", PlayedTime: 600_000, LastPlayed: h, History: &h}},
		importItem{"guid-i2", "https://cdn.example.com/i2a.mp3", now - 15*day, ImportRow{PlayedTime: 100_000, LastPlayed: h - day}},
		importItem{"guid-i2", "https://cdn.example.com/i2b.mp3", now - 14*day, ImportRow{PlayedTime: 200_000, LastPlayed: h, Position: 30_000}},
		importItem{"guid-i3", "https://cdn.example.com/i3.mp3", now - 10*day, ImportRow{Favorite: true}},
		importItem{"guid-i4", "https://cdn.example.com/i4.mp3", now - 5*day, ImportRow{}},
		importItem{"guid-i5", "https://cdn.example.com/i5.mp3", now - 2*day, ImportRow{}})
	x.URL = "https://imported.example.com/feed"
	order := []int{4, 0, 3} // the backup's queue: i5, i1, i4
	var prev *contract.QueueKey
	for i, row := range order {
		u := [16]byte{byte(i + 1), 0xa5}
		k, err := contract.QueueKeyBetween(prev, nil, u)
		if err != nil {
			t.Fatal(err)
		}
		x.Rows[row].QueueIndex, x.Rows[row].QueueKey, x.Rows[row].PositionID = i, k.String(), formatUUID(u)
		prev = &k
	}
	return x
}

// newImportedHousehold is newHousehold on an account that began with an
// Android backup's import.
func newImportedHousehold(t *testing.T, seed uint64) (*twin, ImportedPodcast, ImportPodcast) {
	tw := newTwin(t, seed)
	x := householdImport(t, tw.clock)
	imp := tw.importBoth(x)
	tw.p, tw.g = tw.subscribe("A", "https://example.com/feed.xml")
	tw.device("B")
	return tw, imp, x
}

// importedRef is an imported episode's reference.
func importedRef(p ImportedPodcast, x ImportPodcast, item int64) map[string]any {
	return copyRef(epRef(p, x, item))
}

// mergePodcasts subscribes to a mirror of the twins' first podcast, has the
// server fetch both, favourites an episode under the mirror, then the
// mirror's permanent redirect to the first podcast's URL merges it into
// the first (PROTOCOL §9.7); a change naming the mirror's episode after it
// is routed to the survivor's.
func (tw *twin) mergePodcasts(name string) {
	tw.t.Helper()
	items := []idItem{{"guid-E1", "E1", "https://cdn.example.com/E1.mp3", tw.clock - 2*day}, {"guid-M1", "M1", "https://cdn.example.com/M1.mp3",
		tw.clock - day}}
	tw.fetchBoth(tw.p, tw.g, idFeed(tw.t, tw.clock, items...))
	p2, g2 := tw.subscribe(name, "https://mirror.example.com/feed.xml")
	tw.clock += minute
	tw.fetchBoth(p2, g2, idFeed(tw.t, tw.clock, items...))
	ref := tw.base.episodeRef(p2, g2, "guid-M1")
	ref["occurrence"].(map[string]any)["title"] = "M1"
	tw.push(name, tw.base.lfact(tw.device(name), "favorite.set", copyRef(ref), map[string]any{"on": true}))
	tw.clock += minute
	tw.fetchBoth(p2, g2, idFeed(tw.t, tw.clock, items...), "https://example.com/feed.xml")
	if got := tw.base.records()["podcast/"+p2+"/subscription"]; !strings.Contains(got, `"state":"merged"`) {
		tw.t.Fatalf("the mirror is not merged: %s", got)
	}
	tw.clock += minute
	tw.push(name, tw.base.lfact(tw.device(name), "episode.mark_played", copyRef(ref), map[string]any{"reset_position": false}))
}
