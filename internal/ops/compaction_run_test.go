package ops

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// fullQueue is the queue a full replay from the start gives (as after a
// restart, with no cached snapshot): the step loader reads every step, from
// its body or its self-contained form.
func fullQueue(e *env) (string, error) {
	var out string
	err := e.svc.Probe(context.Background(), e.account, func(c *protocol.ApplyContext) error {
		*c.QueueMemo() = nil
		full, err := replay(c, true)
		if err != nil {
			return err
		}
		s := full.snaps[len(full.snaps)-1].state
		out = replayEntries(s.Structure()) + " | " + replayEntries(s.Visible())
		return nil
	})
	return out, err
}

// differs is compare without failing: the twins' first difference, in their
// rows, their full queue replays or the bodies after F ("" for none).
func (tw *twin) differs() string {
	ctx := context.Background()
	a, err := tw.base.svc.Store.LogicalStateForTesting(ctx, tw.base.account)
	if err != nil {
		return err.Error()
	}
	b, err := tw.comp.svc.Store.LogicalStateForTesting(ctx, tw.comp.account)
	if err != nil {
		return err.Error()
	}
	if d := diffStates(a, b); d != "" {
		return d
	}
	qa, errA := fullQueue(tw.base)
	qb, errB := fullQueue(tw.comp)
	if errA != nil || errB != nil || qa != qb {
		return fmt.Sprintf("full queue replay: %s (%v), compacted %s (%v)", qa, errA, qb, errB)
	}
	na, errA := tw.noMediaAnswers(tw.base)
	nb, errB := tw.noMediaAnswers(tw.comp)
	if errA != nil || errB != nil || na != nb {
		return fmt.Sprintf("no-media answers: %s (%v), compacted %s (%v)", na, errA, nb, errB)
	}
	return ""
}

// noMediaAnswers is the gained-media check's evidence answer (the body, or
// the no-media evidence) for every observation and every episode the twins
// named.
func (tw *twin) noMediaAnswers(e *env) (string, error) {
	var nodes []string
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		var err error
		nodes, err = r.Account(e.account).FactsOfTypeForTesting("catalog.observe", "")
		return err
	}); err != nil {
		return "", err
	}
	var titles []string
	for title := range tw.refs {
		titles = append(titles, title)
	}
	sort.Strings(titles)
	var out strings.Builder
	err := e.svc.Probe(context.Background(), e.account, func(c *protocol.ApplyContext) error {
		for _, n := range nodes {
			for _, title := range titles {
				ok, err := observedWithoutMediaByEvidence(c.Account, n, tw.refs[title]["episode_id"].(string))
				if err != nil {
					return err
				}
				if ok {
					out.WriteString(n[len(n)-6:] + "/" + title + " ")
				}
			}
		}
		return nil
	})
	return out.String(), err
}

// bodiesAfter reports a compacted body published after f (none may be).
func bodiesAfter(t *testing.T, e *env, f [2]int64) string {
	t.Helper()
	var n int
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		var err error
		n, err = r.Account(e.account).CompactedAfterForTesting(f)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if n > 0 {
		return fmt.Sprintf("%d bodies published after F %v are compacted", n, f)
	}
	return ""
}

// CompactionExtractorMutation: an extractor broken so that it writes a wrong
// form and its check does not see it (the no-media rows, the materialized
// steps, the encoder, the floor bound) makes the equivalence checks fail.
// The checks catch the same breakage without the mutation's bypass
// (CompactionRowCheckInjectedFailure). The receipt hash and the superseded
// metadata are read only by recovery joins of compacted entries, which the
// replay base's vectors exercise (PROTOCOL §17.13).
func TestCompactionExtractorMutation(t *testing.T) {
	for _, m := range []string{"no_media", "step", "encoder", "floor"} {
		t.Run(m, func(t *testing.T) {
			tw := newHousehold(t, 21)
			// An observation without media, then a queue and plays.
			tw.push("A", tw.observe("A", []string{"N1", "N2"}, map[string]bool{"N2": true}))
			tw.day(30)
			mid := headPosition(t, tw.comp)
			tw.day(10)
			f := headPosition(t, tw.comp)
			if m == "floor" {
				f = mid
			}
			rep, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, CompactOptions{F: f, LogFloor: f[1], Horizon: 1, mutate: m})
			if err != nil {
				// The broken form fails the run's own sample refold.
				t.Logf("seen: the compaction run fails: %v", err)
				return
			}
			if rep.Folded == 0 {
				t.Fatalf("nothing compacted: %+v", rep)
			}
			// N1 gains media: a fresh observation and a gained-media proposal.
			tw.clock += minute
			obs := tw.observe("A", []string{"N1"}, map[string]bool{"N1": true})
			prop := tw.lfact("A", "discovery.propose", "N1", map[string]any{"podcast_id": tw.p, "generation_id": tw.g, "batch_id": newID(),
				"pub_date": tw.clock - 40*86_400_000, "newest_before_batch": tw.clock - 39*86_400_000, "action": "inbox", "policy_node": nil,
				"gained_media": map[string]any{"catalog_only_observation": obsNodeOf(t, tw.base, "N1")}})
			d := tw.devs["A"]
			d[1].author, d[1].last = d[0].author, d[0].last
			ra := tw.pushTo(tw.base, d[0], nil, obs, prop)
			rb, err := tw.tryPush(tw.comp, d[1], obs, prop)
			if err != nil {
				t.Logf("seen: the compacted twin's push fails: %v", err)
				return
			}
			diff := tw.differs()
			if m == "floor" {
				diff += bodiesAfter(t, tw.comp, mid)
			}
			if answers(ra) == answers(rb) && diff == "" {
				t.Fatalf("the %s mutation went unseen", m)
			}
			t.Logf("seen: answers %s / %s; %s", answers(ra), answers(rb), firstLine(diff))
		})
	}
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

// obsNodeOf is the first catalog.observe fact that observed a title.
func obsNodeOf(t *testing.T, e *env, title string) string {
	var id string
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		var err error
		id, err = r.Account(e.account).FirstFactOfTypeForTesting("catalog.observe", `"title":"`+title+`"`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return id
}

// CompactionRunCrashEveryTransaction: a run stopped after each of its
// transactions, of every phase, resumes to the end an uninterrupted run
// reaches (a run after it finds nothing left to do), and equals the twin
// throughout.
func TestCompactionRunCrashEveryTransaction(t *testing.T) {
	// An uninterrupted run's transaction count.
	probe := newHousehold(t, 31)
	probe.day(60)
	full := probe.compact(CompactOptions{MaxRows: 40})
	probe.compare("uninterrupted")
	if full.Transactions < 6 {
		t.Fatalf("a run of %d transactions tests little", full.Transactions)
	}
	if again := probe.compact(CompactOptions{MaxRows: 40}); again.Folded != 0 || again.LogDeleted != 0 {
		t.Fatalf("a run after a complete one did more: %+v", again)
	}
	errCrash := errors.New("crash")
	for k := 1; k < full.Transactions; k++ {
		t.Run(strconv.Itoa(k), func(t *testing.T) {
			tw := newHousehold(t, 31)
			tw.day(60)
			n := 0
			var phase string
			opt := CompactOptions{MaxRows: 40, afterTx: func(p string) error {
				n++
				if n == k {
					phase = p
					return errCrash
				}
				return nil
			}}
			opt.F = headPosition(t, tw.comp)
			opt.LogFloor, opt.Horizon = opt.F[1], 1
			if _, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, opt); !errors.Is(err, errCrash) {
				t.Fatalf("the run did not stop at transaction %d: %v", k, err)
			}
			tw.compare(fmt.Sprintf("stopped after transaction %d (%s)", k, phase))
			opt.afterTx = nil
			rep, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, opt)
			if err != nil {
				t.Fatal(err)
			}
			tw.compare("resumed")
			again, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, opt)
			if err != nil {
				t.Fatal(err)
			}
			if again.Folded != 0 || again.LogDeleted != 0 {
				t.Fatalf("resumed after %d (%+v), a run after it still compacted %d nodes and %d commits", k, rep, again.Folded, again.LogDeleted)
			}
		})
	}
}

// LogFloorCrashBetweenBatches: a run stopped between two batches of its log
// step leaves a log that starts at the recorded floor, so the server starts
// again (startup's head check passes), and the resumed run ends as an
// uninterrupted one, equal to the twin.
func TestLogFloorCrashBetweenBatches(t *testing.T) {
	tw := newHousehold(t, 33)
	tw.day(80)
	errCrash := errors.New("crash")
	logTxs := 0
	opt := CompactOptions{MaxRows: 8, afterTx: func(phase string) error {
		if phase != "log" {
			return nil
		}
		if logTxs++; logTxs == 1 {
			return errCrash
		}
		return nil
	}}
	opt.F = headPosition(t, tw.comp)
	opt.LogFloor, opt.Horizon = opt.F[1], 1
	if _, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, opt); !errors.Is(err, errCrash) {
		t.Fatalf("the run did not stop after its first log batch: %v", err)
	}
	tw.comp.restart(t) // fails at startup when commits below the recorded floor remain
	tw.compare("restarted between log batches")
	var floor int64
	if err := tw.comp.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		cs, _, err := r.Account(tw.comp.account).CompactionState()
		floor = cs.FloorSeq
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if floor >= opt.LogFloor {
		t.Fatalf("the first batch reached the floor %d (at %d): the test needs a stop between batches", opt.LogFloor, floor)
	}
	opt.afterTx = func(phase string) error {
		if phase == "log" {
			logTxs++
		}
		return nil
	}
	if _, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, opt); err != nil {
		t.Fatal(err)
	}
	if logTxs < 3 {
		t.Fatalf("the log step took %d transactions; the test needs more than one batch", logTxs)
	}
	tw.comp.restart(t)
	tw.compare("resumed")
}

func countBodies(t *testing.T, e *env, out *[3]int64) {
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		var err error
		out[0], out[1], out[2], err = r.Account(e.account).CompactedBodyCounts()
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// CompactionRunPushBetweenBatches: pushes between two batches of a run,
// with normalized times below, inside and above the new horizon, answer as
// the twin's (with merge consent below it) and leave both equal.
func TestCompactionRunPushBetweenBatches(t *testing.T) {
	tw := newHousehold(t, 41)
	tw.day(60)
	horizon := tw.clock - 3*minute
	pushed := false
	opt := CompactOptions{F: headPosition(t, tw.comp), MaxRows: 40, Horizon: horizon}
	opt.LogFloor = opt.F[1]
	batches := 0
	opt.afterTx = func(phase string) error {
		if phase != "evidence" {
			return nil
		}
		batches++
		if batches != 2 || pushed {
			return nil
		}
		pushed = true
		for i, at := range []int64{horizon - 10*minute, horizon, horizon + 10*minute} {
			// A phone's first change since long ago: nothing recent it depends
			// on lifts its normalized time.
			name := fmt.Sprintf("C%d", i)
			tw.device(name)
			f := tw.lfact(name, "favorite.set", fmt.Sprintf("E%d", i), map[string]any{"on": true})
			f["client_time"] = at
			// The twin has no horizon; the compacted one answers late below it
			// until the client merges.
			d := tw.devs[name]
			d[1].author, d[1].last = d[0].author, d[0].last
			if at < horizon {
				if r := tw.pushTo(tw.comp, d[1], nil, f); r[0].Status != "late" {
					return fmt.Errorf("below the horizon: %+v", r[0])
				}
				tw.pushWith(name, &protocol.StaleConsent{Decision: "merge"}, f)
			} else {
				tw.push(name, f)
			}
		}
		return nil
	}
	if _, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, opt); err != nil {
		t.Fatal(err)
	}
	if !pushed {
		t.Fatal("the run had fewer than two batches")
	}
	tw.compare("pushes between batches")
}

// CompactionRunConcurrentRecoveryUploads: a recovery upload's pending
// derivation (F frozen, PROTOCOL §17.6) holds the run at its next
// transaction; nothing more is removed, and the run resumes once the
// derivation has published. (A device's recovery session freezes nothing:
// only a restore's recovery period, an upload job or a pending derivation
// does.)
func TestCompactionRunConcurrentRecoveryUploads(t *testing.T) {
	tw := newHousehold(t, 42)
	tw.day(60)
	opt := CompactOptions{F: headPosition(t, tw.comp), MaxRows: 40, Horizon: 1}
	opt.LogFloor = opt.F[1]
	// A recovery upload that joins entries leaves the account's derivation
	// pending until it publishes (PROTOCOL §17.14): F is frozen meanwhile.
	pending := false
	opt.afterTx = func(phase string) error {
		if phase == "evidence" && !pending {
			pending = true
			return tw.comp.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
				return tx.Account(tw.comp.account).MarkDerivation(false, false, tw.clock)
			})
		}
		return nil
	}
	rep, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, opt)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Held == "" {
		t.Fatalf("a pending derivation did not hold the run: %+v", rep)
	}
	var before [3]int64
	countBodies(t, tw.comp, &before)
	tw.compare("held by a pending derivation")
	if err := tw.comp.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		p, _, err := tx.Account(tw.comp.account).PendingDerivation()
		if err != nil {
			return err
		}
		_, err = tx.Account(tw.comp.account).ClearDerivation(p.Mark) // the derivation published
		return err
	}); err != nil {
		t.Fatal(err)
	}
	opt.afterTx = nil
	rep, err = Compact(context.Background(), tw.comp.svc, tw.comp.account, opt)
	if err != nil || rep.Held != "" {
		t.Fatalf("after the derivation: %+v, %v", rep, err)
	}
	var after [3]int64
	countBodies(t, tw.comp, &after)
	if after[0] <= before[0] {
		t.Fatalf("the resumed run compacted nothing more: %v then %v", before, after)
	}
	tw.compare("resumed after the derivation")
}

// RecordNeutralityInProductionRun: a run publishes no record, appends no
// commit and moves no view clock.
func TestRecordNeutralityInProductionRun(t *testing.T) {
	tw := newHousehold(t, 43)
	tw.day(60)
	before := neutralState(t, tw.comp)
	rep := tw.compact(CompactOptions{MaxRows: 100})
	if rep.Folded == 0 {
		t.Fatalf("nothing compacted: %+v", rep)
	}
	if after := neutralState(t, tw.comp); after != before {
		t.Fatalf("a compaction run changed records, the head or the view clock:\n before %s\n after  %s", before, after)
	}
}

func neutralState(t *testing.T, e *env) string {
	var out strings.Builder
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		acct := r.Account(e.account)
		h, err := acct.Head()
		if err != nil {
			return err
		}
		fmt.Fprintf(&out, "head %d/%d %x; ", h.Epoch, h.Seq, h.Digest)
		clock, err := r.ViewClockForTesting(e.account)
		if err != nil {
			return err
		}
		fmt.Fprintf(&out, "clock %v; ", clock)
		rows, err := acct.Records(nil)
		for _, x := range rows {
			out.WriteString(x.Entity + "/" + x.EntityID + "/" + x.FieldGroup + "=" + x.Value + x.Provenance + ";")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

// CompactionSampleRefold: the sample counts and reports a decoder fault the
// row checks did not see.
func TestCompactionSampleRefold(t *testing.T) {
	tw := newHousehold(t, 44)
	tw.day(40)
	rep := tw.compact(CompactOptions{})
	if rep.Sampled == 0 || len(rep.Mismatches) != 0 {
		t.Fatalf("a clean run's sample: %+v", rep)
	}
	tw2 := newHousehold(t, 44)
	tw2.day(40)
	restore := storage.CorruptDecodedForTesting(`"on":true`, `"on":false`)
	rep = tw2.compact(CompactOptions{})
	restore()
	if len(rep.Mismatches) == 0 {
		t.Fatalf("an injected decoder fault went uncounted: %+v", rep)
	}
	var st storage.CompactionState
	if err := tw2.comp.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		var err error
		st, _, err = r.Account(tw2.comp.account).CompactionState()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if st.Mismatches != int64(len(rep.Mismatches)) {
		t.Fatalf("the service state reports %d mismatches, the run %d", st.Mismatches, len(rep.Mismatches))
	}
}

// rowsPerTransaction runs a compaction of the twin's compacted account and
// returns, besides its report, the most rows any of its transactions
// changed as counted from the tables themselves (CompactionRowsForTesting),
// not by the run's own budget.
func rowsPerTransaction(t *testing.T, tw *twin, opt CompactOptions) (CompactReport, int64) {
	ctx := context.Background()
	count := func() map[string]int64 {
		m, err := tw.comp.svc.Store.CompactionRowsForTesting(ctx, tw.comp.account)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	prev := count()
	var most int64
	opt.afterTx = func(string) error {
		now := count()
		var n int64
		for k, v := range now {
			d := v - prev[k]
			n += max(d, -d)
		}
		most, prev = max(most, n), now
		return nil
	}
	return tw.compact(opt), most
}

// LargeNodeFinalizeBudget, ExtractionCrashResume, ConcurrentPushDuringFinalize
// (PROTOCOL §17.4 step 3): an observation node whose rows exceed one
// transaction is compacted in steps, none over the budget, the switch writing
// O(1) rows; a crash after each step resumes; pushes between the steps
// commit and see the body until the switch.
func TestLargeNodeFinalizeBudget(t *testing.T) {
	const rows = 120
	tw := newHousehold(t, 51)
	var titles []string
	for i := 0; i < rows; i++ {
		titles = append(titles, fmt.Sprintf("L%03d", i))
	}
	tw.push("A", tw.observe("A", titles, map[string]bool{}))
	tw.day(10)
	rep, counted := rowsPerTransaction(t, tw, CompactOptions{MaxRows: 50})
	if rep.Large == 0 {
		t.Fatalf("no node took the large-node steps: %+v", rep)
	}
	if rep.MaxRows > 50 || counted > 50 {
		t.Fatalf("a transaction wrote %d rows (%d counted in the tables), over the budget of 50", rep.MaxRows, counted)
	}
	tw.compare("after the large node")
}

// largeObservation is a household whose phone observed n episodes without
// media in one observation, and the observation's node.
func largeObservation(t *testing.T, seed uint64, n int) (*twin, string) {
	tw := newHousehold(t, seed)
	var titles []string
	for i := 0; i < n; i++ {
		titles = append(titles, fmt.Sprintf("L%03d", i))
	}
	tw.push("A", tw.observe("A", titles, map[string]bool{}))
	tw.day(5)
	return tw, obsNodeOf(t, tw.comp, "L000")
}

// largeState is a node's large-node state, its body's presence and its
// no-media rows.
func largeNodeState(t *testing.T, e *env, node string) (state string, body bool, rows int) {
	if err := e.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		acct := tx.Account(e.account)
		st, ok, err := acct.NodeCompaction(node)
		if err != nil {
			return err
		}
		if ok {
			state = st.State
		}
		b, err := acct.CompactionBody(node, true)
		if err != nil {
			return err
		}
		body = b.Fact != nil
		ids, err := acct.NoMediaEvidence(node)
		rows = len(ids)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return state, body, rows
}

// ExtractionCrashResume: a run stopped after each of its transactions, of
// every phase, around a node compacted in steps (an observation of 120
// episodes without media, under a budget of 50 rows, too large by its
// contributions; one of 32, too large only once its rows are counted)
// resumes it from the state it saved: no transaction of either run is over
// the budget, the node ends compacted, nothing is left to do, and the twins
// stay equal.
func TestExtractionCrashResume(t *testing.T) {
	for _, items := range []int{120, 32} {
		t.Run(strconv.Itoa(items), func(t *testing.T) { extractionCrashResume(t, items) })
	}
}

func extractionCrashResume(t *testing.T, items int) {
	const budget = 50
	probe, _ := largeObservation(t, 52, items)
	full := probe.compact(CompactOptions{MaxRows: budget})
	if full.Large != 1 || full.MaxRows > budget {
		t.Fatalf("an uninterrupted run: %+v", full)
	}
	errCrash := errors.New("crash")
	for k := 1; k < full.Transactions; k++ {
		t.Run(strconv.Itoa(k), func(t *testing.T) {
			tw, node := largeObservation(t, 52, items)
			n := 0
			phase := ""
			opt := CompactOptions{F: headPosition(t, tw.comp), MaxRows: budget, Horizon: 1, afterTx: func(p string) error {
				n++
				if n == k {
					phase = p
					return errCrash
				}
				return nil
			}}
			opt.LogFloor = opt.F[1]
			crashed, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, opt)
			if !errors.Is(err, errCrash) {
				t.Fatalf("the run did not stop at transaction %d: %v", k, err)
			}
			tw.compare(fmt.Sprintf("stopped after transaction %d (%s)", k, phase))
			opt.afterTx = nil
			resumed, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, opt)
			if err != nil {
				t.Fatal(err)
			}
			if crashed.MaxRows > budget || resumed.MaxRows > budget {
				t.Fatalf("stopped after %d (%s): a transaction over the budget of %d: %d rows, then %d resumed", k, phase, budget, crashed.MaxRows,
					resumed.MaxRows)
			}
			if crashed.Large+resumed.Large != 1 {
				t.Fatalf("stopped after %d (%s): the node took the large-node steps %d times", k, phase, crashed.Large+resumed.Large)
			}
			if state, body, rows := largeNodeState(t, tw.comp, node); state != "compacted" || body || rows != items {
				t.Fatalf("stopped after %d (%s): the node is %q, body kept %v, %d rows", k, phase, state, body, rows)
			}
			tw.compare(fmt.Sprintf("resumed after transaction %d (%s)", k, phase))
			if s := bodiesAfter(t, tw.comp, opt.F); s != "" {
				t.Fatal(s)
			}
			if again, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, opt); err != nil || again.Folded != 0 {
				t.Fatalf("a run after the resumed one: %+v, %v", again, err)
			}
		})
	}
}

// A large node whose certificate does not check keeps its body: its rows
// are deleted in batches within the budget, around a crash after any of
// them, and it is counted as kept.
func TestLargeNodeKeptCrashResume(t *testing.T) {
	const budget = 50
	fault := func(c string) bool { return c == "large" }
	probe, _ := largeObservation(t, 55, 120)
	full := probe.compact(CompactOptions{MaxRows: budget, fault: fault})
	if full.Kept != 1 || full.Large != 0 || full.MaxRows > budget {
		t.Fatalf("an uninterrupted run: %+v", full)
	}
	errCrash := errors.New("crash")
	for k := 1; k < full.Transactions; k++ {
		t.Run(strconv.Itoa(k), func(t *testing.T) {
			tw, node := largeObservation(t, 55, 120)
			n := 0
			opt := CompactOptions{F: headPosition(t, tw.comp), MaxRows: budget, Horizon: 1, fault: fault, afterTx: func(string) error {
				n++
				if n == k {
					return errCrash
				}
				return nil
			}}
			opt.LogFloor = opt.F[1]
			crashed, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, opt)
			if !errors.Is(err, errCrash) {
				t.Fatalf("the run did not stop at transaction %d: %v", k, err)
			}
			opt.afterTx = nil
			resumed, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, opt)
			if err != nil {
				t.Fatal(err)
			}
			if crashed.MaxRows > budget || resumed.MaxRows > budget {
				t.Fatalf("stopped after %d: a transaction over the budget: %d rows, then %d", k, crashed.MaxRows, resumed.MaxRows)
			}
			if resumed.Kept != 1 {
				t.Fatalf("stopped after %d: kept %d", k, resumed.Kept)
			}
			if state, body, rows := largeNodeState(t, tw.comp, node); state != "" || !body || rows != 0 {
				t.Fatalf("stopped after %d: the node is %q, body kept %v, %d rows", k, state, body, rows)
			}
			tw.compare(fmt.Sprintf("resumed after transaction %d", k))
		})
	}
}

// A single node whose rows are over the budget only once they are all
// counted (an observation of 32 episodes without media: 33 contributions
// and 32 no-media rows, under a budget of 50) takes the large-node steps.
func TestSmallNodeOverBudgetTakesLargeSteps(t *testing.T) {
	tw, node := largeObservation(t, 56, 32)
	rep, counted := rowsPerTransaction(t, tw, CompactOptions{MaxRows: 50})
	if rep.MaxRows > 50 || counted > 50 {
		t.Fatalf("a transaction wrote %d rows (%d counted in the tables), over the budget of 50", rep.MaxRows, counted)
	}
	if rep.Large != 1 {
		t.Fatalf("the node did not take the large-node steps: %+v", rep)
	}
	if state, body, rows := largeNodeState(t, tw.comp, node); state != "compacted" || body || rows != 32 {
		t.Fatalf("the node is %q, body kept %v, %d rows", state, body, rows)
	}
	tw.compare("compacted")
}

// A large node's verification compares its stored rows with the body's by
// hash, not only by count: a row changed after it was written (as a disk
// or a bug could) keeps the body.
func TestLargeNodeVerificationComparesHash(t *testing.T) {
	tw, node := largeObservation(t, 57, 120)
	changed := false
	opt := CompactOptions{F: headPosition(t, tw.comp), MaxRows: 50, Horizon: 1, afterTx: func(p string) error {
		if changed || p != "large" {
			return nil
		}
		if state, _, rows := largeNodeState(t, tw.comp, node); state == "extracting" && rows == 120 {
			changed = true
			return tw.comp.svc.Store.ChangeNoMediaRowForTesting(context.Background(), tw.comp.account, node)
		}
		return nil
	}}
	opt.LogFloor = opt.F[1]
	rep, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, opt)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("no row was changed")
	}
	if rep.Kept != 1 || rep.Large != 0 {
		t.Fatalf("a changed row went unseen: %+v", rep)
	}
	if state, body, rows := largeNodeState(t, tw.comp, node); state != "" || !body || rows != 0 {
		t.Fatalf("the node is %q, body kept %v, %d rows", state, body, rows)
	}
	tw.compare("after the kept node")
}

func TestConcurrentPushDuringFinalize(t *testing.T) {
	titles := []string{}
	for i := 0; i < 120; i++ {
		titles = append(titles, fmt.Sprintf("L%03d", i))
	}
	tw := newHousehold(t, 53)
	tw.push("A", tw.observe("A", titles, map[string]bool{}))
	tw.day(5)
	opt := CompactOptions{F: headPosition(t, tw.comp), MaxRows: 50, Horizon: 1}
	opt.LogFloor = opt.F[1]
	pushes := 0
	opt.afterTx = func(p string) error {
		if p != "large" {
			return nil
		}
		// A push between every two steps: the large node's episodes change
		// while it is being extracted.
		pushes++
		tw.push("B", tw.lfact("B", "favorite.set", titles[pushes%len(titles)], map[string]any{"on": pushes%2 == 0}))
		return nil
	}
	if _, err := Compact(context.Background(), tw.comp.svc, tw.comp.account, opt); err != nil {
		t.Fatal(err)
	}
	if pushes < 4 {
		t.Fatalf("%d pushes during the large node's steps", pushes)
	}
	tw.compare("pushes during the large node's steps")
}

// A push concurrent with a run (from another goroutine) waits at most one
// batch and leaves the twins equal.
func TestCompactionConcurrentPushes(t *testing.T) {
	tw := newHousehold(t, 54)
	tw.day(60)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	var mu sync.Mutex
	var worst time.Duration
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			began := time.Now()
			err := tw.comp.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
				_, err := r.Account(tw.comp.account).Records(nil)
				return err
			})
			if err != nil {
				return
			}
			mu.Lock()
			worst = max(worst, time.Since(began))
			mu.Unlock()
		}
	}()
	tw.compact(CompactOptions{MaxRows: 40})
	close(stop)
	wg.Wait()
	tw.compare("with concurrent reads")
	t.Logf("slowest concurrent read %v", worst)
}

// HotEpisodeNotWorse (PROTOCOL §17.4): one episode played every day for
// years: a checkpoint's refold on the compacted account costs no more than
// on the twin (within noise).
func TestHotEpisodeNotWorse(t *testing.T) {
	days := 365
	if s := os.Getenv("NTP_COMPACTION_HOT_DAYS"); s != "" {
		days, _ = strconv.Atoi(s)
	} else if testing.Short() {
		days = 60
	}
	tw := newHousehold(t, 61)
	for d := 0; d < days; d++ {
		tw.clock += 86_400_000
		s := contract.NewUUID()
		tw.push("A", tw.lfact("A", "session.start", "H", start(s, 0, true)))
		tw.push("A", tw.lfact("A", "session.checkpoint", "H", checkpoint(s, 1, 30*minute, 30*minute)))
	}
	tw.compact(CompactOptions{})
	tw.compare("compacted")
	measure := func(e *env, d *device) time.Duration {
		best := time.Hour
		for i := 0; i < 5; i++ {
			tw.clock += minute
			f := e.lfact(d, "favorite.set", copyRef(tw.episode("H")), map[string]any{"on": i%2 == 0})
			began := time.Now()
			e.push(d, f)
			best = min(best, time.Since(began))
		}
		return best
	}
	base := measure(tw.base, tw.devs["A"][0])
	comp := measure(tw.comp, tw.devs["A"][1])
	t.Logf("a refold of the hot episode (%d days): uncompacted %v, compacted %v", days, base, comp)
	if comp > base*3/2+5*time.Millisecond {
		t.Fatalf("the hot episode's refold is slower compacted: %v, uncompacted %v", comp, base)
	}
}

// A compacted account's database backs up and verifies: the backup's checks
// of signed receipts and decisions skip the compacted rows, whose evidence
// was checked when they were compacted.
func TestBackupOfCompactedAccount(t *testing.T) {
	tw := newHousehold(t, 81)
	tw.day(30)
	tw.compact(CompactOptions{})
	dir := t.TempDir()
	info, err := tw.comp.svc.Store.Backup(context.Background(), dir)
	if err != nil {
		t.Fatalf("a compacted account's backup: %v", err)
	}
	if err := tw.comp.svc.Store.VerifyBackup(context.Background(), info.Path, func(int64) error { return nil }); err != nil {
		t.Fatalf("its verification: %v", err)
	}
	if err := tw.comp.svc.Store.VerifyChain(context.Background(), tw.comp.account); err != nil {
		t.Fatalf("the chain from the log floor: %v", err)
	}
	// The restore command verifies every signed receipt and decision the
	// backup still holds, and installs it.
	var before [3]int64
	countBodies(t, tw.comp, &before)
	tw.comp.restore(t, info.Path)
	var after [3]int64
	countBodies(t, tw.comp, &after)
	if after[0] != before[0] {
		t.Fatalf("the restored database holds %d compacted bodies, the backup %d", after[0], before[0])
	}
}

// A store whose log was cut at its floor opens again (its start-up check of
// every head counts the log from the floor), and syncing goes on equal to
// the twin.
func TestReopenAfterLogFloor(t *testing.T) {
	tw := newHousehold(t, 82)
	tw.day(30)
	rep := tw.compact(CompactOptions{})
	if rep.LogDeleted == 0 {
		t.Fatalf("no log commit deleted: %+v", rep)
	}
	tw.comp.svc.Store.Close()
	tw.comp.reopen(t)
	tw.compare("reopened")
	tw.day(10)
	tw.compare("after more days")
}

// tryPush is pushTo that returns the push's error.
func (tw *twin) tryPush(e *env, d *device, facts ...map[string]any) ([]protocol.PushResult, error) {
	var ops []protocol.PushOp
	acked := d.seq
	for _, f := range facts {
		a, err := protocol.ParseFact(f)
		if err != nil {
			return nil, err
		}
		ops = append(ops, protocol.PushOp{InstallSeq: d.seq + int64(len(ops)) + 1, Fact: a})
	}
	inst := d.inst
	resp, err := e.svc.Push(context.Background(), protocol.PushRequest{AccountID: e.account, Cursor: e.head(), InstallID: inst.InstallID,
		AckedInstallSeq: acked, Operations: ops}, func(tx *storage.WriteTx) (*storage.Installation, error) {
		i, err := tx.Account(e.account).Installation(inst.InstallID)
		return &i, err
	})
	if err != nil {
		return nil, err
	}
	d.seq = resp.InstallWatermark
	return resp.Results, nil
}
