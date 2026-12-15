package ops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/export"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/stats"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views"
)

// Compaction (PROTOCOL §17.3–§17.7): every test compares a compacted account
// with what it would be uncompacted.

// CompactionEquivalenceRandom: random histories of a household that began
// with an Android backup's import (queued episodes, statistics units), with
// two phones (observations with and without media, proposals, plays, marks,
// queue changes, history removals, clears and resets, changes to the
// imported episodes), a podcast merged into another and changes routed
// through it, and discarded changes, compacted at random floors after
// random days; after every compaction and every day the compacted twin's
// records and every row its readers read equal the uncompacted twin's, and
// the queue loads the same from its self-contained steps.
func TestCompactionEquivalenceRandom(t *testing.T) {
	seeds := 6
	if testing.Short() {
		seeds = 2
	}
	for seed := uint64(1); seed <= uint64(seeds); seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			tw, imp, x := newImportedHousehold(t, seed)
			var floors [][2]int64
			for day := 0; day < 12; day++ {
				tw.day(30)
				tw.importedDay(imp, x)
				switch {
				case day == 2:
					tw.mergePodcasts("B")
				case tw.rng.IntN(3) == 0:
					tw.discard("B", fmt.Sprintf("E%d", tw.rng.IntN(12)), fmt.Sprintf("E%d", tw.rng.IntN(12)))
				}
				floors = append(floors, headPosition(t, tw.base))
				tw.compare(fmt.Sprintf("day %d", day))
				if tw.rng.IntN(3) == 0 {
					continue
				}
				// A random floor among the days so far (F never moves back).
				f := floors[tw.rng.IntN(len(floors))]
				tw.compact(CompactOptions{F: f, LogFloor: f[1]})
				tw.compare(fmt.Sprintf("day %d, compacted through %v", day, f))
			}
			tw.compact(CompactOptions{})
			tw.compare("compacted through the head")
			tw.day(30)
			tw.compare("a day after compacting through the head")
			checkRebuild(t, tw.base.svc, tw.base.account)
		})
	}
}

// importedDay is a day's changes to the imported episodes: plays, marks,
// favourites and queue changes.
func (tw *twin) importedDay(imp ImportedPodcast, x ImportPodcast) {
	tw.t.Helper()
	r := tw.rng
	for i := 0; i < 3; i++ {
		tw.clock += int64(r.IntN(30)+1) * minute
		name := []string{"A", "B"}[r.IntN(2)]
		ref := importedRef(imp, x, int64(r.IntN(len(x.Rows))+1))
		d := tw.device(name)
		switch r.IntN(5) {
		case 0:
			s := contract.NewUUID()
			tw.push(name, tw.base.lfact(d, "session.start", copyRef(ref), start(s, 0, true)))
			tw.clock += minute
			tw.push(name, tw.base.lfact(d, "session.end", copyRef(ref), end(s, 1, 5*minute, 5*minute, "ended", r.IntN(2) == 0, true, true)))
		case 1:
			tw.push(name, tw.base.lfact(d, "episode.mark_played", copyRef(ref), map[string]any{"reset_position": r.IntN(2) == 0}))
		case 2:
			tw.push(name, tw.base.lfact(d, "favorite.set", copyRef(ref), map[string]any{"on": r.IntN(2) == 0}))
		case 3:
			key, id := keyBetween(tw.t, "", "")
			payload := map[string]any{"members": []any{map[string]any{"episode": copyRef(ref), "key": key, "position_id": id}}, "place": atEnd()}
			tw.push(name, tw.queueFact(d, "queue.add", payload, ref))
		default:
			tw.push(name, tw.queueFact(d, "queue.remove", map[string]any{"episodes": []any{copyRef(ref)}, "reason": "user"}, ref))
		}
	}
}

// queueFact is a queue fact naming ref.
func (tw *twin) queueFact(d *device, typ string, payload, ref map[string]any) map[string]any {
	deps := []string{}
	if d.last != "" {
		deps = append(deps, d.last)
	}
	targets := []any{map[string]any{"entity": "episode", "id": ref["episode_id"], "generation": ref["generation_id"]}}
	b, _ := contract.Canonical(payload)
	v, _ := contract.DecodeJSON(b)
	return tw.base.fact(d, typ, deps, targets, v.(map[string]any))
}

// The rule vectors (contract/vectors/rules_*.json), each compacted after every
// arrival: through the head (mode 0), at random floors (mode 1), or through
// the head with the horizon at the case's clock, so later facts below it
// merge under consent (mode 2). The records after every arrival equal the
// uncompacted run's, the case's expected results hold, and the end state
// equals the uncompacted run's as its readers see it. Cases with recovery
// uploads or restores are left to the replay base's vectors (PROTOCOL §17.13):
// they compact nothing here.
func TestCompactionRuleVectorsEquivalent(t *testing.T) {
	files, _ := filepath.Glob("../../contract/vectors/rules_*.json")
	more, _ := filepath.Glob("testdata/*/rules_*.json")
	files = append(files, more...)
	ran, skipped := 0, 0
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		v, err := contract.DecodeJSON(data)
		if err != nil {
			t.Fatal(err)
		}
		stem := strings.TrimSuffix(filepath.Base(file), ".json")
		if frozenRuleFile(stem) || strings.HasPrefix(stem, "rules_compaction_") || strings.HasPrefix(stem, "rules_recovery_floor_") {
			continue // the compaction and recovery_rules vectors compact by themselves
		}
		cases, _ := v.(map[string]any)["cases"].([]any)
		for i, raw := range cases {
			c := raw.(map[string]any)
			if hasRecovery(c) {
				skipped++
				continue
			}
			ran++
			name := fmt.Sprintf("%s_%d", stem, i)
			mode := i % 3
			if testing.Short() && i%4 != 0 {
				continue
			}
			t.Run(name, func(t *testing.T) { runCompactedRuleCase(t, c, name, mode) })
		}
	}
	t.Logf("%d cases compacted, %d with recovery left to the replay base", ran, skipped)
}

func hasRecovery(c map[string]any) bool {
	for _, raw := range c["arrivals"].([]any) {
		arr := raw.(map[string]any)
		if arr["recovery"] == true || arr["recovery_end"] == true || arr["decision"] != nil || arr["receipt"] != nil {
			return true
		}
	}
	return false
}

func runCompactedRuleCase(t *testing.T, c map[string]any, name string, mode int) {
	ctx := context.Background()
	records := func(svc *protocol.Service, account string) string {
		var out []string
		if err := svc.Store.Read(ctx, func(r *storage.ReadTx) error {
			rows, err := r.Account(account).Records(nil)
			for _, x := range rows {
				out = append(out, x.Entity+"/"+x.EntityID+"/"+x.FieldGroup+"="+x.Value+" "+x.Provenance)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return strings.Join(out, "\n")
	}
	last := len(c["arrivals"].([]any)) - 1
	seeded := func() {
		r := rand.New(rand.NewPCG(11, 13))
		ruleEntropy = func(b []byte) {
			for i := range b {
				b[i] = byte(r.Uint32())
			}
		}
	}
	defer func() { ruleEntropy = nil }()
	seeded()
	twin := map[int]string{}
	var twinState map[string][]string
	runRuleCaseWith(t, c, &ruleHooks{afterArrival: func(i int, svc *protocol.Service, account string, _ int64) {
		twin[i] = records(svc, account)
		if i == last {
			var err error
			if twinState, err = svc.Store.LogicalStateForTesting(ctx, account); err != nil {
				t.Fatal(err)
			}
		}
	}})
	if t.Failed() {
		return
	}
	h := fnv.New64a()
	h.Write([]byte(name))
	rng := rand.New(rand.NewPCG(h.Sum64(), 3))
	seeded()
	hooks := &ruleHooks{compacted: true, decisions: map[string][]byte{}, stale: "merge"}
	var f [2]int64
	hooks.afterArrival = func(i int, svc *protocol.Service, account string, now int64) {
		saveDecisions(t, svc, account, hooks.decisions)
		var head storage.Head
		if err := svc.Store.Read(ctx, func(r *storage.ReadTx) error {
			var err error
			head, err = r.Account(account).Head()
			return err
		}); err != nil {
			t.Fatal(err)
		}
		opt := CompactOptions{F: [2]int64{head.Epoch, head.Seq}, LogFloor: head.Seq, Horizon: 1}
		switch mode {
		case 1:
			if head.Seq > f[1] {
				s := f[1] + rng.Int64N(head.Seq-f[1]+1)
				opt.F, opt.LogFloor = [2]int64{head.Epoch, s}, s+rng.Int64N(head.Seq-s+1)
			} else {
				opt.F = f
			}
		case 2:
			opt.Horizon = now
		}
		if _, err := Compact(ctx, svc, account, opt); err != nil {
			t.Fatalf("after arrival %d: %v", i, err)
		}
		f = opt.F
		if got := records(svc, account); got != twin[i] {
			t.Fatalf("after arrival %d (mode %d): records differ from the uncompacted run:\n%s\n--- uncompacted\n%s", i, mode, got, twin[i])
		}
		if i == last {
			got, err := svc.Store.LogicalStateForTesting(ctx, account)
			if err != nil {
				t.Fatal(err)
			}
			if d := diffStates(twinState, got); d != "" {
				t.Fatalf("the compacted end state differs from the uncompacted run's:\n%s", d)
			}
		}
	}
	runRuleCaseWith(t, c, hooks)
}

// saveDecisions keeps the bodies of an account's decisions before they are
// compacted.
func saveDecisions(t testing.TB, svc *protocol.Service, account string, into map[string][]byte) {
	if err := svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		acct := r.Account(account)
		nodes, err := acct.Nodes()
		if err != nil {
			return err
		}
		for _, n := range nodes {
			if n.Kind != "decision" {
				continue
			}
			if _, ok := into[n.ID]; ok {
				continue
			}
			b, err := acct.DecisionBytes(n.ID)
			if err != nil {
				return err
			}
			if b != nil {
				into[n.ID] = b
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// LateAndStaleConsent (PROTOCOL §17.7): below the horizon a fact without
// consent is answered late, consumes nothing and stops the push; with merge
// consent it folds exactly as the twin that never had a horizon; every row
// of the discard precedence table.
func TestLateAndStaleConsent(t *testing.T) {
	tw := newHousehold(t, 11)
	tw.day(20)
	tw.compact(CompactOptions{Horizon: tw.clock})
	tw.compare("compacted")
	// A phone offline for weeks: its change made long ago, a week before the
	// horizon, and nothing recent it depends on.
	a := tw.device("C")
	old := tw.lfact("C", "favorite.set", "E1", map[string]any{"on": true})
	old["client_time"] = tw.clock - 7*86_400_000
	next := tw.lfact("C", "favorite.set", "E2", map[string]any{"on": true})
	next["client_time"] = tw.clock - 7*86_400_000 + minute
	c := tw.devs["C"][1]
	c.author, c.last = a.author, a.last
	seqBefore := c.seq
	res := tw.pushTo(tw.comp, c, nil, old, next)
	if len(res) != 1 || res[0].Status != "late" {
		t.Fatalf("a fact below the horizon without consent: %+v", res)
	}
	if c.seq != seqBefore {
		t.Fatalf("a late fact consumed its slot (watermark %d, was %d)", c.seq, seqBefore)
	}
	tw.compare("after a late answer") // nothing changed
	// The client pushes it again with merge consent: it folds as the twin's
	// fact without a horizon.
	base := tw.pushTo(tw.base, a, nil, old, next)
	merged := tw.pushTo(tw.comp, c, &protocol.StaleConsent{Decision: "merge"}, old, next)
	if answers(base) != answers(merged) {
		t.Fatalf("merge consent: %s, the twin: %s", answers(merged), answers(base))
	}
	tw.compare("after the merge")

	// Discard precedence, under discard consent through the outbox tip.
	a = tw.device("A")
	c = tw.devs["A"][1]
	known := tw.lfact("A", "favorite.set", "E3", map[string]any{"on": true})
	tw.push("A", known)
	// 1. A consumed slot answers its original result; 2. a known op_id
	// through another transport, the same content: duplicate; 3. a known
	// op_id with other content: op_id_conflict; 4. a new one: accepted,
	// rejected discarded; 5. beyond through_install_seq: normal processing.
	c.author, c.last = a.author, a.last
	slot := tw.pushAt(tw.comp, c, c.seq, &protocol.StaleConsent{Decision: "discard", Through: c.seq + 10}, known)
	if slot[0].Status != "duplicate" || slot[0].Receipt == nil && !slot[0].ReceiptExpired {
		t.Fatalf("a consumed slot under discard: %+v", slot[0])
	}
	b := tw.device("B")
	cb := tw.devs["B"][1]
	cb.author, cb.last = b.author, b.last
	dup := tw.pushAt(tw.comp, cb, cb.seq+1, &protocol.StaleConsent{Decision: "discard", Through: cb.seq + 10}, known)
	if dup[0].Status != "duplicate" {
		t.Fatalf("a known op_id under discard: %+v", dup[0])
	}
	other := cloneFact(known)
	other["client_time"] = tw.clock + 1
	conflict := tw.pushAt(tw.comp, cb, cb.seq+1, &protocol.StaleConsent{Decision: "discard", Through: cb.seq + 10}, other)
	if conflict[0].Status != "op_id_conflict" {
		t.Fatalf("a known op_id with other content under discard: %+v", conflict[0])
	}
	discarded := tw.lfact("A", "favorite.set", "E4", map[string]any{"on": true})
	dependent := tw.lfact("A", "favorite.set", "E5", map[string]any{"on": true})
	c.author, c.last = a.author, a.last
	r := tw.pushAt(tw.comp, c, c.seq+1, &protocol.StaleConsent{Decision: "discard", Through: c.seq + 1}, discarded, dependent)
	if r[0].Status != "accepted" || outcome(r[0]) != "rejected/discarded" {
		t.Fatalf("a new fact under discard: %+v", r[0])
	}
	if r[1].Status != "accepted" || outcome(r[1]) != "applied" {
		t.Fatalf("a fact beyond through_install_seq, depending on a discarded one: %+v", r[1])
	}
	if recs := tw.comp.records(); strings.Contains(recs["episode/"+tw.episode("E4")["episode_id"].(string)+"/favorite"], `"on":true`) {
		t.Fatalf("a discarded favourite applied: %v", recs)
	}
}

// pushAt pushes facts at a given first install_seq.
func (tw *twin) pushAt(e *env, d *device, first int64, stale *protocol.StaleConsent, facts ...map[string]any) []protocol.PushResult {
	tw.t.Helper()
	var ops []protocol.PushOp
	for i, f := range facts {
		a, err := protocol.ParseFact(f)
		if err != nil {
			tw.t.Fatal(err)
		}
		ops = append(ops, protocol.PushOp{InstallSeq: first + int64(i), Fact: a})
	}
	inst := d.inst
	resp, err := e.svc.Push(context.Background(), protocol.PushRequest{AccountID: e.account, Cursor: e.head(), InstallID: inst.InstallID,
		AckedInstallSeq: d.seq, Operations: ops, Stale: stale}, func(tx *storage.WriteTx) (*storage.Installation, error) {
		i, err := tx.Account(e.account).Installation(inst.InstallID)
		return &i, err
	})
	if err != nil {
		tw.t.Fatal(err)
	}
	d.seq = resp.InstallWatermark
	return resp.Results
}

func cloneFact(f map[string]any) map[string]any {
	b, _ := contract.Canonical(f)
	v, _ := contract.DecodeJSON(b)
	return v.(map[string]any)
}

// ConsumedSlotReceiptExpired (PROTOCOL §17.7): a consumed slot whose body
// compaction deleted answers duplicate with receipt_expired; a recent one
// still answers with its receipt; different content still answers
// installation_conflict.
func TestConsumedSlotReceiptExpired(t *testing.T) {
	tw := newHousehold(t, 12)
	fav := tw.lfact("A", "favorite.set", "E1", map[string]any{"on": true})
	tw.push("A", fav)
	seq := tw.devs["A"][1].seq
	tw.day(5)
	again := func(f map[string]any) protocol.PushResult {
		c := tw.devs["A"][1]
		return tw.pushAt(tw.comp, c, seq, nil, f)[0]
	}
	if r := again(fav); r.Status != "duplicate" || r.Receipt == nil || r.ReceiptExpired {
		t.Fatalf("before compaction: %+v", r)
	}
	tw.compact(CompactOptions{})
	if r := again(fav); r.Status != "duplicate" || r.Receipt != nil || !r.ReceiptExpired {
		t.Fatalf("after compaction: %+v", r)
	}
	other := cloneFact(fav)
	other["client_time"] = tw.clock + 5
	if r := again(other); r.Status != "installation_conflict" {
		t.Fatalf("different content in a consumed slot: %+v", r)
	}
	// The same fact through another transport: duplicate, receipt_expired
	// (the twin answers it with its receipt).
	cb, bb := tw.devs["B"][1], tw.devs["B"][0]
	r := tw.pushAt(tw.comp, cb, cb.seq+1, nil, fav)[0]
	if r.Status != "duplicate" || !r.ReceiptExpired {
		t.Fatalf("another transport: %+v", r)
	}
	if rb := tw.pushAt(tw.base, bb, bb.seq+1, nil, fav)[0]; rb.Status != "duplicate" || rb.Receipt == nil {
		t.Fatalf("the twin, another transport: %+v", rb)
	}
	tw.compare("after the repeats")
}

// CompactionOffSwitch: with compaction off no run starts and nothing is
// removed; the service line says so.
func TestCompactionOffSwitch(t *testing.T) {
	tw := newHousehold(t, 13)
	tw.day(20)
	for _, off := range []func(*CompactOptions){
		func(o *CompactOptions) { o.Off = true },
		func(*CompactOptions) { tw.comp.svc.CompactionOff = true },
	} {
		opt := CompactOptions{F: headPosition(t, tw.comp), LogFloor: headPosition(t, tw.comp)[1], Horizon: tw.clock}
		off(&opt)
		rep, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, opt)
		if !errors.Is(err, ErrCompactionOff) || rep.Held != "off" {
			t.Fatalf("compaction off: %+v, %v", rep, err)
		}
	}
	var st storage.CompactionState
	var compacted int64
	if err := tw.comp.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		var ok bool
		var err error
		if st, ok, err = r.Account(tw.comp.account).CompactionState(); err != nil || ok {
			return fmt.Errorf("a compaction state exists (%v)", err)
		}
		compacted, _, _, err = r.Account(tw.comp.account).CompactedBodyCounts()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if compacted != 0 {
		t.Fatalf("%d bodies removed with compaction off", compacted)
	}
	if line := CompactionLine(st, true); !strings.Contains(line, "turned off") {
		t.Fatalf("service line %q", line)
	}
	tw.compare("compaction off")
}

// CompactionRowCheckInjectedFailure: each per-row check made to fail keeps
// that node's body, and the service line names the changes kept in full.
// Each check runs on a history that needs it: a household's for most, one
// whose receipts a recovery superseded, one that began with an import.
func TestCompactionRowCheckInjectedFailure(t *testing.T) {
	for _, check := range []string{"contribution", "step", "no_media", "receipt_hash", "superseded", "decision", "import"} {
		t.Run(check, func(t *testing.T) {
			var svc *protocol.Service
			var account string
			var compare func(string)
			switch check {
			case "superseded":
				e := supersededEnv(t)
				svc, account, compare = e.svc, e.account, func(string) {}
			case "import":
				tw, _, _ := newImportedHousehold(t, 14)
				tw.day(40)
				svc, account, compare = tw.comp.svc, tw.comp.account, tw.compare
			default:
				tw := newHousehold(t, 14)
				tw.day(40)
				svc, account, compare = tw.comp.svc, tw.comp.account, tw.compare
			}
			failed := 0
			var head storage.Head
			if err := svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
				var err error
				head, err = r.Account(account).Head()
				return err
			}); err != nil {
				t.Fatal(err)
			}
			opt := CompactOptions{F: [2]int64{head.Epoch, head.Seq}, LogFloor: head.Seq, Horizon: 1, fault: func(c string) bool {
				if c == check && failed == 0 {
					failed++
					return true
				}
				return false
			}}
			rep, err := Compact(context.Background(), svc, account, opt)
			if err != nil {
				t.Fatal(err)
			}
			compare("compacted with a failed check")
			if failed == 0 {
				t.Fatalf("no node needed the %s check: the fixture does not test it", check)
			}
			if rep.Kept != 1 {
				t.Fatalf("kept %d bodies, want 1 (%+v)", rep.Kept, rep)
			}
			var st storage.CompactionState
			if err := svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
				var err error
				st, _, err = r.Account(account).CompactionState()
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if line := CompactionLine(st, false); !strings.Contains(line, "Except 1 changes kept in full") {
				t.Fatalf("service line %q", line)
			}
		})
	}
}

// supersededEnv is an account whose receipts a recovery superseded: a
// restore lost a subscription and a mark, a phone pushed them again
// (provisional receipts), and another phone's recovery uploaded the
// originals, which replaced them; the recovery is finished.
func supersededEnv(t *testing.T) *env {
	e := newEnv(t)
	e.noRebuild = "it is compacted"
	a, d := e.device("A"), e.device("D")
	e.pushOK(t, d, e.fact(d, "account.set_discovery_policy", nil, []any{map[string]any{"entity": "account", "id": e.account}},
		map[string]any{"new_episodes_action": "inbox"}), "applied")
	backup := e.backup(t)
	atBackup := e.headSeq(t)
	e.clock += minute
	sub := e.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://example.com/feed"})
	e.pushOK(t, a, sub, "applied")
	p := contract.PodcastID(e.namespace, sub["op_id"].(string))
	g := contract.GenerationID(e.namespace, p, sub["op_id"].(string))
	e.clock += minute
	e.pushOK(t, a, e.lfact(a, "episode.mark_played", e.episodeRef(p, g, "one"), map[string]any{"reset_position": false}), "applied")
	lost := e.logCommits(t, atBackup)
	e.restore(t, backup)
	a2 := e.successor(t, a)
	var outbox []map[string]any
	for _, cm := range lost {
		for _, x := range cm.entries {
			if x.Fact != nil {
				outbox = append(outbox, x.Fact.Object)
			}
		}
	}
	e.clock += minute
	for _, x := range e.push(a2, outbox...) {
		if x.Status != "accepted" {
			t.Fatalf("a provisional re-push: %+v", x)
		}
	}
	r, _ := e.startRecovery(t, e.successor(t, d), nil)
	if st := statuses(r.upload(t, entries(lost))); st["replaced"] != len(outbox) {
		t.Fatalf("the originals' upload: %v", st)
	}
	r.finish(t, true)
	e.endRecovery(t) // the restore's recovery, ended by its owner: F moves again
	e.clock += minute
	return e
}

// AndroidExportEqualityAcrossCompaction (PROTOCOL §17.22 P1): the Android
// database export (the file a person downloads, byte for byte), OPML and the
// statistics screen (all time with and without episodes marked as played,
// a window, and the months) are the same on the compacted account as on its
// twin, on a library that began with an Android backup's import, through
// history removals, clears, statistics resets, a podcast merged into another,
// discarded changes, late merges of offline listening and compaction. The
// records and every row their readers read are compared by tw.compare.
func TestAndroidExportEqualityAcrossCompaction(t *testing.T) {
	android := func(e *env) (string, string) {
		ctx := context.Background()
		path := filepath.Join(t.TempDir(), "export.db")
		var opml []byte
		var shown []views.Statistics
		if err := e.svc.Store.Read(ctx, func(r *storage.ReadTx) error {
			acct := r.Account(e.account)
			src := export.StoreSource{Reader: acct, Open: func(id string, sealed []byte) (map[string]any, error) {
				return e.svc.OpenSecret(e.account, id, sealed)
			}}
			if _, err := export.WriteFile(ctx, src, path, export.Options{ExportTime: *e.clockRef}); err != nil {
				return err
			}
			var err error
			if opml, err = export.OPML(ctx, src, *e.clockRef, 0); err != nil {
				return err
			}
			v, err := views.BuildVersion(acct, e.account)
			if err != nil {
				return err
			}
			lib := &views.Library{V: v}
			now := *e.clockRef
			shown = []views.Statistics{lib.Statistics(0, stats.Forever, false, now), lib.Statistics(0, stats.Forever, true, now),
				lib.Statistics(now-20*day, now, false, now)}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		file, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		screens, err := json.Marshal(shown)
		if err != nil {
			t.Fatal(err)
		}
		return string(file) + string(opml), string(screens)
	}
	tw, imp, x := newImportedHousehold(t, 71)
	for round := 0; round < 4; round++ {
		tw.day(40)
		tw.importedDay(imp, x)
		if round == 1 {
			tw.mergePodcasts("A")
		}
		tw.discard("B", fmt.Sprintf("E%d", tw.rng.IntN(12)))
		tw.compact(CompactOptions{Horizon: tw.clock - 10*minute})
		// A phone offline for weeks merges its listening (late facts).
		name := fmt.Sprintf("D%d", round)
		tw.device(name)
		for i := 0; i < 3; i++ {
			s := contract.NewUUID()
			title := fmt.Sprintf("E%d", tw.rng.IntN(12))
			at := tw.clock - int64(20-i)*86_400_000
			st := tw.lfact(name, "session.start", title, start(s, 0, true))
			st["client_time"] = at
			cp := tw.lfact(name, "session.checkpoint", title, checkpoint(s, 1, 15*minute, 15*minute))
			cp["client_time"] = at + 15*minute
			d := tw.devs[name]
			d[1].author, d[1].last = d[0].author, d[0].last
			if r := tw.pushTo(tw.comp, d[1], nil, st, cp); r[0].Status != "late" {
				t.Fatalf("an offline phone's listening below the horizon: %+v", r[0])
			}
			tw.pushWith(name, &protocol.StaleConsent{Decision: "merge"}, st, cp)
		}
		exportA, statsA := android(tw.base)
		exportB, statsB := android(tw.comp)
		if exportA != exportB {
			t.Fatalf("round %d: the Android export differs from the uncompacted twin's", round)
		}
		if statsA != statsB {
			t.Fatalf("round %d: the statistics differ:\n%s\n--- uncompacted\n%s", round, statsB, statsA)
		}
		tw.compare(fmt.Sprintf("round %d", round))
	}
}

// A clear or a reset records, at its admission, the candidates it does not
// cover (PROTOCOL §17.12): a concurrent entry, here another phone's start
// the cut did not see; the entries it covers are not listed.
func TestCutUncoveredAtAdmission(t *testing.T) {
	l := newListenEnv(t)
	a, b := l.device("A"), l.device("B")
	seen := l.lfact(a, "session.start", l.ref, start(newID(), 0, true))
	l.pushOK(t, a, seen, "applied")
	l.clock += minute
	unseen := l.lfact(b, "session.start", copyRef(l.ref), start(newID(), 0, true))
	l.pushOK(t, b, unseen, "applied")
	for _, kind := range []string{"history.clear", "statistics.reset"} {
		l.clock += minute
		cut := l.lfact(a, kind, nil, map[string]any{})
		l.pushOK(t, a, cut, "applied")
		var got []string
		if err := l.svc.Probe(context.Background(), l.account, func(c *protocol.ApplyContext) error {
			var err error
			got, err = c.Account.CutUncovered(cut["op_id"].(string))
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 || got[0] != unseen["op_id"] {
			t.Fatalf("%s's uncovered candidates %v, want only %s", kind, got, unseen["op_id"])
		}
	}
}

// An import's summary (a whole library's queue and counts) is read outside
// the writer: a push made while it is read commits at once; the summary is
// written and checked in the transaction that compacts the import's first
// decision, and the twins stay equal.
func TestImportSummaryReadOutsideWriter(t *testing.T) {
	tw, _, _ := newImportedHousehold(t, 15)
	tw.day(20)
	pushed := 0
	rep := tw.compact(CompactOptions{reading: func() {
		pushed++
		tw.push("A", tw.lfact("A", "favorite.set", "E1", map[string]any{"on": pushed%2 == 1}))
	}})
	if pushed == 0 {
		t.Fatalf("no import summary was read: %+v", rep)
	}
	if rep.Kept != 0 {
		t.Fatalf("kept %d bodies: %+v", rep.Kept, rep)
	}
	if summary := manifestSummary(t, tw.comp); summary == nil {
		t.Fatal("the manifest's step has no summary")
	}
	tw.compare("after the import's decisions are compacted")
}

// An import's summary over the transaction's byte budget is not written:
// the import's decisions keep their bodies, are counted as kept, and the
// twins stay equal.
func TestImportSummaryOverBudgetKept(t *testing.T) {
	tw, _, _ := newImportedHousehold(t, 16)
	tw.day(10)
	var size int
	if err := tw.base.svc.Probe(context.Background(), tw.base.account, func(c *protocol.ApplyContext) error {
		rows, err := c.Account.DecisionsOf("import.podcast", "import.episode")
		if err != nil {
			return err
		}
		form, _, _, _, err := importSummary(rows, testImportID)
		size = len(form)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	rep := tw.compact(CompactOptions{MaxBytes: size - 1})
	if manifestSummary(t, tw.comp) != nil {
		t.Fatalf("a summary of %d bytes was written under a budget of %d", size, size-1)
	}
	if err := tw.comp.svc.Probe(context.Background(), tw.comp.account, func(c *protocol.ApplyContext) error {
		rows, err := c.Account.DecisionsOf("import.podcast", "import.episode")
		for _, row := range rows {
			if row.Decision == nil {
				return fmt.Errorf("the import's decision %s was compacted without its summary", row.DecisionID)
			}
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if rep.Kept == 0 {
		t.Fatalf("nothing counted as kept: %+v", rep)
	}
	tw.compare("after the import's decisions are kept")
}

// manifestSummary is the import manifest step's summary (nil for none).
func manifestSummary(t *testing.T, e *env) []byte {
	var summary []byte
	if err := e.svc.Probe(context.Background(), e.account, func(c *protocol.ApplyContext) error {
		m, err := c.Account.DecisionBySubject("import.manifest", "import")
		if err != nil || m == "" {
			return fmt.Errorf("no manifest (%v)", err)
		}
		row, ok, err := c.Account.QueueStep(m)
		if err != nil || !ok {
			return fmt.Errorf("no manifest step (%v)", err)
		}
		summary = row.ImportSummary
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return summary
}
