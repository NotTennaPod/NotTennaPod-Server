package ops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/rebuildtest"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// The staged derivation (PROTOCOL §17.14): a recovery derives from a clone
// of the replay base, publishes only what changed, takes in what pushes
// commit meanwhile, and holds the writer only for a bounded final attempt.

// stagedDay is a library with a replay base, a backup, a day the backup
// lacks (A's favourite of "one" taken back, "three" favourited), and the
// restore, its restore checkpoint removed (so the upload derives from the
// base, staged).
type stagedDay struct {
	*catalogEnv
	a, b, c *device
	lost    []replicaCommit
	r       *recovery
	f       storage.Revision
}

var stagedTitles = []string{"one", "two", "three", "four", "five", "six"}

func newStagedDay(t *testing.T) *stagedDay {
	t.Helper()
	s := &stagedDay{catalogEnv: newCatalogEnv(t, stagedTitles...)}
	s.a, s.b, s.c = s.device("A"), s.device("B"), s.device("C")
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", s.refs["one"], map[string]any{"on": true}), "applied")
	s.pushOK(t, s.b, s.lfact(s.b, "favorite.set", s.refs["two"], map[string]any{"on": true}), "applied")
	s.f = s.headRevision()
	s.advanceBase(t, s.f)
	// After F, before the backup: the derivation replays it again, and
	// finds its rows as the main file holds them.
	s.clock += minute
	s.pushOK(t, s.b, s.lfact(s.b, "favorite.set", s.refs["four"], map[string]any{"on": true}), "applied")
	backup := s.backup(t)
	at := s.headSeq(t)
	s.clock += minute
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", s.refs["one"], map[string]any{"on": false}), "applied")
	s.clock += minute
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", s.refs["three"], map[string]any{"on": true}), "applied")
	s.lost = s.logCommits(t, at)
	s.restore(t, backup)
	s.dropRestoreCheckpoint(t)
	s.a, s.b, s.c = s.successor(t, s.a), s.successor(t, s.b), s.successor(t, s.c)
	s.r, _ = s.startRecovery(t, s.a, nil)
	return s
}

// dropRestoreCheckpoint removes the restore checkpoint, so a recovery
// upload derives from the base, staged.
func (e *env) dropRestoreCheckpoint(t *testing.T) {
	t.Helper()
	if err := e.svc.Store.RemoveRestoreCheckpoint(); err != nil {
		t.Fatal(err)
	}
}

// scope is an episode's scope.
func (s *stagedDay) scope(title string) string {
	ref := s.refs[title]
	return protocol.EpisodeScope(ref["generation_id"].(string), ref["episode_id"].(string))
}

func (s *stagedDay) favourite(title string) string {
	return s.records()["episode/"+s.refs[title]["episode_id"].(string)+"/favorite"]
}

// recoverLost uploads A's lost changes and requires them joined.
func (s *stagedDay) recoverLost(t *testing.T) {
	t.Helper()
	mine := own(s.lost, s.a)
	if st := statuses(s.r.upload(t, mine)); st["joined"] != len(mine) || len(st) != 1 {
		t.Fatalf("A's upload: %v", st)
	}
}

// checkedFromBase derives the account from its base comparing every row
// with the main file's, refolding the dirty set or every scope: nothing is
// written when the base, the dirty end pass and the main file agree.
func (e *env) checkedFromBase(t *testing.T, refoldAll bool) protocol.RebuildReport {
	t.Helper()
	rep, err := e.svc.RebuildFromBaseCheckedForTest(context.Background(), e.account, refoldAll)
	if err != nil {
		t.Fatalf("deriving from the base: %v", err)
	}
	if rep.Written > 0 {
		d := protocol.LastDerivationForTest()
		t.Logf("the checked derivation wrote %v (%d moved); records %s", d.Plan, d.Moved, rebuildtest.Describe(rep))
	}
	return rep
}

// commitsAfter reads the account's commits after seq.
func (e *env) commitsAfter(t *testing.T, seq int64) []storage.StoredCommit {
	t.Helper()
	var out []storage.StoredCommit
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		var err error
		out, err = r.Account(e.account).Commits(seq, math.MaxInt64, 0)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func withDerivationHooks(t *testing.T, h *protocol.DerivationHooks) {
	protocol.SetDerivationHooksForTest(h)
	t.Cleanup(func() { protocol.SetDerivationHooksForTest(nil) })
}

// DerivationPublishesUnderSteadyPushes: while a recovery's derivation is
// staged, other devices keep pushing (a live favourite, a background fetch,
// a queue change, an import-sized burst of changes): every push commits, the
// derivation catches up with each, an import-sized catch-up is replayed
// without the writer first, the last attempt holds the writer, and the
// result is the full replay's.
func TestDerivationPublishesUnderSteadyPushes(t *testing.T) {
	// The burst is over the final attempt's budget: 2,200 entries at its
	// size, or (short) 60 over a budget of 50.
	batches, size, budget := 11, 200, 0
	if testing.Short() {
		batches, size, budget = 1, 60, 50
	}
	s := newStagedDay(t)
	var answers []string
	push := func(d *device, facts ...map[string]any) {
		for _, r := range s.push(d, facts...) {
			answers = append(answers, r.Status)
		}
	}
	start := s.env.head()
	var pushHead contract.Cursor
	var during []string
	lost := map[string]bool{}
	for _, e := range own(s.lost, s.a) {
		lost[e.Fact.Fact.OpID] = true
	}
	withDerivationHooks(t, &protocol.DerivationHooks{FinalAttemptEntries: budget, BeforePublish: func(attempt int) error {
		s.clock += minute
		switch attempt {
		case 1:
			push(s.b, s.lfact(s.b, "favorite.set", s.refs["four"], map[string]any{"on": true}))
			// The joins are archived, not published: the push's head's
			// causal frontier doesn't show them, now or later.
			pushHead = s.env.head()
			during = frontierOf(t, s.env, pushHead)
		case 2:
			t0 := s.clock - 10*day
			s.serverFetch(t, idFeed(t, s.clock, idItem{"guid-one", "one", "https://cdn.example.com/one.mp3", t0},
				idItem{"guid-seven", "seven", "https://cdn.example.com/seven.mp3", t0 + day}), "")
		case 3:
			push(s.c, s.add(t, s.c, atEnd(), "", "five"))
		case 4:
			// An import-sized burst: over the final attempt's budget.
			for range batches {
				var batch []map[string]any
				for i := range size {
					batch = append(batch, s.lfact(s.b, "favorite.set", s.refs["six"], map[string]any{"on": i%2 == 0}))
				}
				push(s.b, batch...)
			}
		case 5:
			push(s.c, s.lfact(s.c, "favorite.set", s.refs["five"], map[string]any{"on": true}))
		}
		return nil
	}})
	s.recoverLost(t)
	protocol.SetDerivationHooksForTest(nil)
	for i, a := range answers {
		if a != "accepted" {
			t.Fatalf("push %d during the derivation: %s", i, a)
		}
	}
	if len(answers) != 2+batches*size+1 {
		t.Fatalf("%d pushes answered", len(answers))
	}
	// One upload is one commit: the derivation's, with the joins and the
	// records they change.
	var carrying []int64
	for _, c := range s.commitsAfter(t, start.Seq) {
		var body struct {
			Accepted []struct {
				Fact struct {
					OpID string `json:"op_id"`
				} `json:"fact"`
			} `json:"accepted"`
			Records []any `json:"records"`
		}
		if err := json.Unmarshal(c.Canonical, &body); err != nil {
			t.Fatal(err)
		}
		joined := 0
		for _, a := range body.Accepted {
			if lost[a.Fact.OpID] {
				joined++
			}
		}
		if joined > 0 {
			carrying = append(carrying, c.Seq)
			if joined != len(lost) || len(body.Records) == 0 {
				t.Errorf("commit %d carries %d of the %d joins and %d records", c.Seq, joined, len(lost), len(body.Records))
			}
		}
	}
	if h := s.env.head(); len(carrying) != 1 || carrying[0] != h.Seq {
		t.Errorf("the joins are published in commits %v; want the derivation's, %d", carrying, h.Seq)
	}
	if after := frontierOf(t, s.env, pushHead); !slices.Equal(during, after) {
		t.Errorf("the frontier at the push's head %d changed when the joins were published: %v, then %v", pushHead.Seq, during, after)
	}
	rep := protocol.LastDerivationForTest()
	t.Logf("derivation: %d attempts, final %v (writer %v), %d entries, %d rows written, %d refolds reused", rep.Attempts, rep.Final, rep.Locked,
		rep.Entries, rep.Rows, rep.Reused)
	if rep.From != "base" || !rep.Final || rep.Attempts != 6 {
		t.Fatalf("the derivation started from %q, ran %d attempts, final %v; want the base, 6, a final attempt", rep.From, rep.Attempts, rep.Final)
	}
	if got := s.favourite("one"); !strings.Contains(got, `"on":false`) {
		t.Errorf("A's lost change to one: %s", got)
	}
	if got := s.favourite("three"); !strings.Contains(got, `"on":true`) {
		t.Errorf("A's lost favourite of three: %s", got)
	}
	if pending, err := s.svc.DerivationPending(context.Background(), s.account); err != nil || pending {
		t.Errorf("a derivation is still pending: %v %v", pending, err)
	}
	s.fullDerivationAgrees(t, "after the derivation under pushes")
	if rep := s.checkedFromBase(t, true); rep.Written > 0 {
		t.Errorf("the base and the full end pass differ from the published state: %d rows", rep.Written)
	}
}

// DerivationMovedHeadKeepsEndPassResults: the head moves twice during a
// derivation. After the first move (a live push to a scope the derivation
// refolded, another to a scope it did not touch) the end pass refolds those
// two and keeps every other scope's result from the output file; after the
// second (a push that makes a waiting entry ready: the end pass joins a
// different set of entries anyway) it refolds what that entry touches. The
// publication equals the full end pass; keeping a result the rule refolds
// is caught.
func TestDerivationMovedHeadKeepsEndPassResults(t *testing.T) {
	for _, mutated := range []bool{false, true} {
		t.Run(map[bool]string{false: "the rule", true: "a result kept that the rule refolds"}[mutated], func(t *testing.T) {
			s := newMovedHeadDay(t)
			if mutated {
				s.noRebuild = "the test breaks the end pass on purpose"
				withDerivationHooks(t, &protocol.DerivationHooks{BeforePublish: s.moves(t), ForceReuse: func(scope string) bool { return scope == s.scope("one") }})
			} else {
				withDerivationHooks(t, &protocol.DerivationHooks{BeforePublish: s.moves(t)})
			}
			s.recoverLost(t)
			protocol.SetDerivationHooksForTest(nil)
			rep := protocol.LastDerivationForTest()
			t.Logf("written %v\nrefolded %v\njoined anyway %v, %d reused", rep.Written, rep.Refolded, rep.JoinedAnyway, rep.Reused)
			if rep.Attempts != 3 {
				t.Fatalf("%d attempts, want 3", rep.Attempts)
			}
			check := s.checkedFromBase(t, true)
			if mutated {
				if check.Written == 0 {
					t.Fatal("a scope's result kept where the rule refolds it went unnoticed")
				}
				return
			}
			if check.Written > 0 {
				t.Fatalf("the publication differs from the full end pass: %d rows", check.Written)
			}
			// Attempt 2 refolds exactly the scopes the catch-up wrote (one
			// refolded before, five untouched before); three keeps its result.
			if got, want := rep.Refolded[1], rep.Written[1]; !slices.Equal(got, want) {
				t.Errorf("attempt 2 refolded %v, want the catch-up's scopes %v", got, want)
			}
			for _, title := range []string{"one", "five"} {
				if !slices.Contains(rep.Refolded[1], s.scope(title)) {
					t.Errorf("attempt 2 did not refold %s's scope", title)
				}
			}
			if slices.Contains(rep.Refolded[1], s.scope("three")) {
				t.Errorf("attempt 2 refolded three's scope, which nothing changed")
			}
			// Attempt 3: A's registration runs at its place (no longer
			// joined anyway): the podcast's scope is refolded.
			if !slices.Contains(rep.Refolded[2], protocol.PodcastScope(s.pod)) || slices.Contains(rep.JoinedAnyway, s.waiting) {
				t.Errorf("attempt 3 refolded %v and joined %v anyway; want the podcast's scope, and the registration at its place", rep.Refolded[2],
					rep.JoinedAnyway)
			}
			if rep.Reused == 0 {
				t.Errorf("no result came from the output file")
			}
			s.fullDerivationAgrees(t, "after the moved heads")
		})
	}
}

// movedHeadDay is a stagedDay whose lost day also has B registering a feed
// (creating its podcast) and A registering it too (joining that podcast).
// A uploads its own changes and its registration's commit, not B's: its
// registration waits for the podcast, and the end pass joins it anyway,
// until B's phone pushes its registration again.
type movedHeadDay struct {
	*stagedDay
	bSub    map[string]any
	waiting string // A's registration
	pod     string // the podcast B's registration creates
}

func newMovedHeadDay(t *testing.T) *movedHeadDay {
	t.Helper()
	const feed = "https://example.com/held"
	s := &stagedDay{catalogEnv: newCatalogEnv(t, stagedTitles...)}
	s.a, s.b, s.c = s.device("A"), s.device("B"), s.device("C")
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", s.refs["one"], map[string]any{"on": true}), "applied")
	s.pushOK(t, s.b, s.lfact(s.b, "favorite.set", s.refs["two"], map[string]any{"on": true}), "applied")
	s.f = s.headRevision()
	s.advanceBase(t, s.f)
	backup := s.backup(t)
	at := s.headSeq(t)
	s.clock += minute
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", s.refs["one"], map[string]any{"on": false}), "applied")
	s.clock += minute
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", s.refs["three"], map[string]any{"on": true}), "applied")
	s.clock += minute
	bSub := s.fact(s.b, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": feed})
	s.pushOK(t, s.b, bSub, "applied")
	s.clock += minute
	aSub := s.fact(s.a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": feed})
	s.pushOK(t, s.a, aSub, "applied")
	s.lost = s.logCommits(t, at)
	s.restore(t, backup)
	s.dropRestoreCheckpoint(t)
	s.a, s.b, s.c = s.successor(t, s.a), s.successor(t, s.b), s.successor(t, s.c)
	s.r, _ = s.startRecovery(t, s.a, nil)
	return &movedHeadDay{stagedDay: s, bSub: bSub, waiting: aSub["op_id"].(string),
		pod: contract.PodcastID(s.namespace, bSub["op_id"].(string))}
}

// recoverLost uploads A's own changes and its registration's commit (its
// resolution, which joined B's podcast).
func (s *movedHeadDay) recoverLost(t *testing.T) {
	t.Helper()
	mine := own(s.lost, s.a)
	for _, c := range s.lost {
		has := false
		for _, x := range c.entries {
			if x.Fact != nil && x.Fact.OpID == s.waiting {
				has = true
			}
		}
		for _, x := range c.entries {
			if has && x.Decision != nil {
				mine = append(mine, x)
			}
		}
	}
	if st := statuses(s.r.upload(t, mine)); st["joined"] != len(mine) || len(st) != 1 {
		t.Fatalf("A's upload: %v", st)
	}
}

// moves is the hook that moves the head twice.
func (s *movedHeadDay) moves(t *testing.T) func(int) error {
	return func(attempt int) error {
		s.clock += minute
		t.Logf("moving the head after attempt %d", attempt)
		switch attempt {
		case 1:
			e := s.device("E")
			s.pushOK(t, s.c, s.lfact(s.c, "favorite.set", s.refs["one"], map[string]any{"on": true}), "applied")
			s.pushOK(t, e, s.lfact(e, "favorite.set", s.refs["five"], map[string]any{"on": true}), "applied")
		case 2:
			// B's phone lost its receipt and pushes its registration again:
			// A's registration finds its podcast.
			if r := s.push(s.b, s.bSub); r[0].Status != "accepted" {
				return fmt.Errorf("B's push again: %+v", r[0])
			}
		}
		return nil
	}
}

// RefoldDirtyEqualsRefoldAll: over every recovery-bearing rule vector (the
// replay base at its first, middle and last commits) and a household's
// random restore, the dirty end pass publishes exactly what refolding every
// scope and comparing every row gives; a dirty set that misses a scope is
// caught.
func TestRefoldDirtyEqualsRefoldAll(t *testing.T) {
	files, _ := filepath.Glob("../../contract/vectors/rules_*.json")
	var recovery []string
	for _, f := range files {
		stem := strings.TrimSuffix(filepath.Base(f), ".json")
		if testing.Short() && strings.Contains(stem, "recovery_floor") {
			continue // TestRuleVectors derives each of them from its replay base
		}
		if strings.Contains(stem, "recover") || strings.Contains(stem, "restore") || strings.Contains(stem, "pending_registration") ||
			strings.Contains(stem, "admission_merge") || strings.Contains(stem, "episode_leave") {
			recovery = append(recovery, f)
		}
	}
	if len(recovery) < 4 {
		t.Fatalf("found only %d recovery vector files", len(recovery))
	}
	for _, file := range recovery {
		for i, c := range readRuleCases(t, file) {
			name := strings.TrimSuffix(filepath.Base(file), ".json") + "_" + itoa(i)
			if testing.Short() && i > 3 {
				continue
			}
			t.Run(name, func(t *testing.T) {
				runRuleCaseThen(t, c, func(svc *protocol.Service, account string) { rebuildtest.CheckDirtyEndPass(t, svc, account) })
			})
		}
	}
	t.Run("random restore", func(t *testing.T) {
		seeds := 3
		if testing.Short() {
			seeds = 1
		}
		for seed := range seeds {
			s := newRandomRestore(t, uint64(71+seed))
			checkRebuild(t, s.svc, s.account)
			if rep := s.checkedFromBase(t, false); rep.Written > 0 {
				t.Errorf("seed %d: the dirty end pass differs from the full replay: %d rows", seed, rep.Written)
			}
			if rep := s.checkedFromBase(t, true); rep.Written > 0 {
				t.Errorf("seed %d: refolding every scope differs from the full replay: %d rows", seed, rep.Written)
			}
		}
	})
	t.Run("a dirty set that misses a scope", func(t *testing.T) {
		// The moved-head day: the catch-up's push to one is not recorded,
		// so one keeps the first end pass's result.
		s := newMovedHeadDay(t)
		s.noRebuild = "the test breaks the dirty set on purpose"
		withDerivationHooks(t, &protocol.DerivationHooks{BeforePublish: s.moves(t),
			DropDirty: func(attempt int, scope string) bool { return attempt > 1 && scope == s.scope("one") }})
		mine := own(s.lost, s.a)
		for _, c := range s.lost {
			for _, x := range c.entries {
				if x.Decision != nil && slices.ContainsFunc(c.entries, func(y protocol.RecoveryEntry) bool { return y.Fact != nil && y.Fact.OpID == s.waiting }) {
					mine = append(mine, x)
				}
			}
		}
		if _, err := s.svc.RecoveryUpload(context.Background(), protocol.RecoveryUploadRequest{AccountID: s.account, InstallID: s.a.inst.InstallID,
			RecoveryID: s.r.id, Entries: mine, Steps: protocol.AllRecoveryEndSteps}, s.r.authorize); err != nil {
			t.Fatalf("the upload: %+v", err)
		}
		protocol.SetDerivationHooksForTest(nil)
		if rep := s.checkedFromBase(t, true); rep.Written == 0 {
			t.Fatal("a scope missing from the dirty set went unnoticed")
		}
	})
}

// readRuleCases reads a rule vector file's cases.
func readRuleCases(t *testing.T, file string) []map[string]any {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	v, err := contract.DecodeJSON(data)
	if err != nil {
		t.Fatalf("%s: %v", file, err)
	}
	var out []map[string]any
	for _, c := range v.(map[string]any)["cases"].([]any) {
		out = append(out, c.(map[string]any))
	}
	return out
}

func (e *env) advanceBaseIgnoringFreeze(t *testing.T, at storage.Revision) {
	t.Helper()
	if _, err := e.svc.AdvanceBaseIgnoringFreezeForTest(context.Background(), e.account, at); err != nil {
		t.Fatalf("advancing the base to %v: %v", at, err)
	}
}

// newRandomRestore is a household's random month with a base at its middle,
// a backup, a random lost day of both phones, the restore (its restore
// checkpoint removed) and the recovery of both phones' lost changes.
func newRandomRestore(t *testing.T, seed uint64) *env {
	t.Helper()
	tw := newHousehold(t, seed)
	e := tw.base
	tw.day(30)
	e.advanceBase(t, e.headRevision())
	tw.day(10)
	backup := e.backup(t)
	at := e.headSeq(t)
	tw.day(20)
	lost := e.logCommits(t, at)
	e.restore(t, backup)
	e.dropRestoreCheckpoint(t)
	for _, name := range []string{"A", "B"} {
		d := tw.devs[name][0]
		d2 := e.successor(t, d)
		r, _ := e.startRecovery(t, d2, nil)
		if st := statuses(r.upload(t, own(lost, d))); st["joined"] == 0 {
			t.Fatalf("%s's upload: %v", name, st)
		}
		r.finish(t, true)
	}
	return e
}

// DirtyPublicationWritesOnlyChanges: a recovery's staged derivation writes
// exactly the rows that differ from what the main file held, in one commit.
func TestDirtyPublicationWritesOnlyChanges(t *testing.T) {
	s := newStagedDay(t)
	ctx := context.Background()
	before, err := s.svc.Store.PublishedRowsForTest(ctx, s.account)
	if err != nil {
		t.Fatal(err)
	}
	head := s.headSeq(t)
	s.recoverLost(t)
	after, err := s.svc.Store.PublishedRowsForTest(ctx, s.account)
	if err != nil {
		t.Fatal(err)
	}
	changed := 0
	for table, rows := range after {
		for k, v := range rows {
			if before[table][k] != v {
				changed++
			}
		}
		for k := range before[table] {
			if _, ok := rows[k]; !ok {
				changed++
			}
		}
	}
	rep := protocol.LastDerivationForTest()
	t.Logf("%d rows changed; the publication wrote %d (%d moved), compared %d", changed, rep.Rows, rep.Moved, rep.Touched)
	if rep.From != "base" || changed == 0 || rep.Rows != changed || rep.Moved != 0 {
		t.Fatalf("the publication wrote %d rows (%d moved), %d changed", rep.Rows, rep.Moved, changed)
	}
	// One upload is one commit: the derivation's carries the joins.
	if got := s.headSeq(t); got != head+1 {
		t.Errorf("%d commits appended; want the derivation's alone", got-head)
	}
	s.fullDerivationAgrees(t, "after the recovery")
}

// RestoreCheckpointEqualsReplayAtHead: on random settled libraries, the main
// file at the head equals the replay's state at the head (a replay base
// built there) on every derived table; a derivation continued from either
// over a random suffix writes nothing to the main file, whose state is the
// full replay's.
func TestRestoreCheckpointEqualsReplayAtHead(t *testing.T) {
	for seed := range 3 {
		t.Run(itoa(seed), func(t *testing.T) {
			ctx := context.Background()
			tw := newHousehold(t, uint64(91+seed))
			e := tw.base
			tw.day(40)
			h := e.headRevision()
			// The checkpoint: the main file as a backup leaves it.
			dir := t.TempDir()
			cp, err := e.svc.Store.StageCopy(ctx, dir)
			if err != nil {
				t.Fatal(err)
			}
			if err := cp.Close(); err != nil {
				t.Fatal(err)
			}
			checkpoint := filepath.Join(dir, "nottennapod.db")
			e.advanceBase(t, h)
			main, err := e.svc.Store.DerivedState(ctx, e.account)
			if err != nil {
				t.Fatal(err)
			}
			base, err := baseDerivedState(t, e)
			if err != nil {
				t.Fatal(err)
			}
			for _, table := range []string{"feed_responses", "refresh_schedule"} {
				delete(main, table) // RestoreSaved's: the main file's alone
				delete(base, table)
			}
			// The queue's publication is an end step: the replay's state
			// before its end steps has none of it.
			for _, st := range []map[string][]string{main, base} {
				st["records"] = slices.DeleteFunc(st["records"], func(r string) bool { return strings.Contains(r, " field_group=queue_position ") })
			}
			if diff := rebuildtest.Diff(main, base); diff != "" {
				t.Fatalf("the main file at the head differs from the replay's state there:\n%s", diff)
			}
			tw.day(15)
			// Every row compared: nothing to write.
			rep, err := e.svc.DeriveFromCheckpointForTest(ctx, e.account, checkpoint, h)
			if err != nil {
				t.Fatal(err)
			}
			if rep.From != "checkpoint" || rep.Rows > 0 || rep.Committed {
				t.Errorf("from the checkpoint: %d rows written %v, committed %v (from %s): %+v", rep.Rows, rep.Plan, rep.Committed, rep.From, rep.Changed)
			}
			if rep := e.checkedFromBase(t, false); rep.Written > 0 || rep.Committed {
				t.Errorf("from the base: %d rows written", rep.Written)
			}
			checkRebuild(t, e.svc, e.account)
		})
	}
}

// baseDerivedState dumps the replay base file's derived tables.
func baseDerivedState(t *testing.T, e *env) (map[string][]string, error) {
	t.Helper()
	ctx := context.Background()
	h := e.head()
	b, err := e.svc.Store.OpenBase(ctx, e.account, h.LogID)
	if err != nil {
		return nil, err
	}
	defer b.CloseBase(ctx)
	return b.DerivedState(ctx, e.account)
}

// LiveDependencyOfJoinedAnywayEntryDerives: a registration the recovery
// joined anyway (its podcast is another device's lost change) on an account
// with a replay base; B's phone pushes what creates the podcast again: one
// staged derivation from the base, and the account equals its full replay.
func TestLiveDependencyOfJoinedAnywayEntryDerives(t *testing.T) {
	const feed = "https://example.com/held"
	h := newHeldBackDay(t, feed, func(e *env, b *device) []map[string]any {
		return []map[string]any{e.fact(b, "podcast.register_preview", nil, []any{}, map[string]any{"feed_url": feed})}
	}, nil, nil)
	ctx := context.Background()
	rep, err := h.svc.AdvanceBaseIgnoringFreezeForTest(ctx, h.account, h.headRevision())
	if err != nil {
		t.Fatal(err)
	}
	if rep.Waiting == 0 {
		t.Fatalf("the base holds no waiting entry; want A's registration (and its resolution)")
	}
	before := protocol.PushDerivations()
	base0, _, _ := protocol.StagedDerivations()
	h.pushAgain(t)
	if s := h.subscription(); !strings.Contains(s, `"state":"subscribed"`) {
		t.Errorf("subscription = %s; want subscribed", s)
	}
	if n := protocol.PushDerivations() - before; n != 1 {
		t.Errorf("%d push derivations; want 1", n)
	}
	if base, _, _ := protocol.StagedDerivations(); base != base0+1 {
		t.Errorf("%d staged derivations from the base; want 1", base-base0)
	}
	if pending, err := h.svc.DerivationPending(ctx, h.account); err != nil || pending {
		t.Errorf("a derivation is still pending: %v %v", pending, err)
	}
	h.fullDerivationAgrees(t, "after B's push")
	if rep := h.checkedFromBase(t, true); rep.Written > 0 {
		t.Errorf("the base's derivation differs from the full replay: %d rows", rep.Written)
	}
}

// SuffixFetchEvidenceFromTheBase: the identity evidence of a fetch at or
// before F (its bodies compacted) is in the replay base, and a later fetch
// listing evidence no written item carries (a repeated item's new
// enclosure) is replayed from its part: derived from the base, the dispute
// and the evidence rows are the full replay's.
func TestSuffixFetchEvidenceFromTheBase(t *testing.T) {
	c := newCatalogEnv(t)
	c.noRebuild = "it is compacted"
	t0 := c.clock - 10*day
	c.serverFetch(t, idFeed(t, c.clock, idItem{"g", "g", sharedA, t0}, idItem{"h", "h", sharedB, t0 + 2*day}), "")
	f := c.headRevision()
	c.advanceBase(t, f)
	if rep := c.compactThrough(t, f, f.Seq); rep.Folded == 0 {
		t.Fatal("nothing compacted")
	}
	c.clock += minute
	c.serverFetch(t, idFeed(t, c.clock, idItem{"g", "g", sharedA, t0}, idItem{"g", "g", sharedB, t0 + day},
		idItem{"h", "h", sharedB, t0 + 2*day}), "")
	rules := c.rulesOf(c.p)
	if !strings.Contains(rules, disputedB) {
		t.Fatalf("the fetch after F did not dispute the shared enclosure: %s", rules)
	}
	ctx := context.Background()
	before, err := c.svc.Store.DerivedState(ctx, c.account)
	if err != nil {
		t.Fatal(err)
	}
	if rep := c.checkedFromBase(t, true); rep.Written > 0 || rep.Committed {
		t.Fatalf("derived from the base: %d rows written\n%s", rep.Written, rebuildtest.Describe(rep))
	}
	after, err := c.svc.Store.DerivedState(ctx, c.account)
	if err != nil {
		t.Fatal(err)
	}
	if b, a := before["identity_occurrences"], after["identity_occurrences"]; !slices.Equal(b, a) || len(a) == 0 {
		t.Errorf("the evidence derived from the base: %d rows, the full replay's %d", len(a), len(b))
	}
	if got := c.rulesOf(c.p); got != rules {
		t.Errorf("identity_rules from the base:\n  %s\nwant\n  %s", got, rules)
	}
}

// A push on a compacted account that lets a held-back entry take effect
// (A's registration, joined anyway, waits for the podcast B's lost
// registration creates; B's phone pushes it again) commits, and the
// account derives from its replay base, staged: never from the whole
// archive, whose bodies before F are gone. The records equal those of an
// uncompacted twin that derives the same push from its whole archive.
func TestUnblockingPushOnACompactedAccount(t *testing.T) {
	const feed = "https://example.com/held"
	h := newHeldBackDay(t, feed, func(e *env, b *device) []map[string]any {
		return []map[string]any{e.fact(b, "podcast.register_preview", nil, []any{}, map[string]any{"feed_url": feed})}
	}, nil, nil)
	h.noRebuild = "it is compacted; the test compares it with its uncompacted twin"
	ctx := context.Background()
	h.ra.finish(t, true)
	// Something compaction folds: a new phone's favourite of another
	// podcast's episode, set twice (A's later changes wait, as its
	// registration does, and keep their bodies).
	d := h.device("D")
	p2, g2, _ := subscribeOne(t, h.env, d)
	ref := h.episodeRef(p2, g2, "other")
	for _, on := range []bool{true, false} {
		h.clock += minute
		h.pushOK(t, d, h.lfact(d, "favorite.set", ref, map[string]any{"on": on}), "applied")
	}
	f := h.headRevision()
	h.endRecovery(t) // the restore's recovery, ended by its owner: F moves again
	h.advanceBase(t, f)
	// The uncompacted twin: a copy of the store now, deriving in place.
	twin, err := h.svc.Store.StageCopy(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer twin.Close()
	tsvc := &protocol.Service{Store: twin, Registry: h.svc.Registry, Box: h.svc.Box, Now: h.svc.Now, Random: h.svc.Random, StagingThreshold: -1}
	if rep := h.compactThrough(t, f, f.Seq); rep.Folded == 0 {
		t.Fatalf("nothing compacted: %+v", rep)
	}
	h.clock += minute
	parsed, err := protocol.ParseFact(h.bFacts[0])
	if err != nil {
		t.Fatal(err)
	}
	push := func(svc *protocol.Service, store *storage.Store) *protocol.PushResponse {
		t.Helper()
		var head storage.Head
		if err := store.Read(ctx, func(r *storage.ReadTx) error {
			var err error
			head, err = r.Account(h.account).Head()
			return err
		}); err != nil {
			t.Fatal(err)
		}
		inst := h.b.inst
		resp, err := svc.Push(ctx, protocol.PushRequest{AccountID: h.account, InstallID: inst.InstallID, AckedInstallSeq: h.b.seq,
			Cursor:     contract.Cursor{LogID: head.LogID, Epoch: head.Epoch, Seq: head.Seq, Digest: head.Digest},
			Operations: []protocol.PushOp{{InstallSeq: h.b.seq + 1, Fact: parsed}}}, func(tx *storage.WriteTx) (*storage.Installation, error) {
			i, err := tx.Account(h.account).Installation(inst.InstallID)
			return &i, err
		})
		if err != nil {
			t.Fatalf("the push: %v", err)
		}
		return resp
	}
	base0, _, _ := protocol.StagedDerivations()
	if r := push(h.svc, h.svc.Store); r.Results[0].Status != "accepted" {
		t.Fatalf("the push on the compacted account: %+v", r.Results[0])
	}
	if base, _, _ := protocol.StagedDerivations(); base != base0+1 {
		t.Errorf("%d staged derivations from the base; want 1", base-base0)
	}
	if s := h.subscription(); !strings.Contains(s, `"state":"subscribed"`) {
		t.Errorf("subscription = %s; want subscribed", s)
	}
	// The twin's server knows what its account holds back, as a started
	// server does (a full rebuild notes it).
	if _, err := tsvc.Rebuild(ctx, h.account); err != nil {
		t.Fatal(err)
	}
	if r := push(tsvc, twin); r.Results[0].Status != "accepted" {
		t.Fatalf("the twin's push: %+v", r.Results[0])
	}
	checkRebuild(t, tsvc, h.account)
	var want map[string]string
	if err := twin.Read(ctx, func(r *storage.ReadTx) error {
		rows, err := r.Account(h.account).Records(nil)
		want = map[string]string{}
		for _, x := range rows {
			want[x.Entity+"/"+x.EntityID+"/"+x.FieldGroup] = x.Value
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	sameRecords(t, want, h.records())
	if rep := h.checkedFromBase(t, true); rep.Written > 0 {
		t.Errorf("the base's derivation differs from the published state: %d rows", rep.Written)
	}
	h.b.seq++
}

// A file system without copy-on-write clones: the staged derivation's base
// is a byte copy, and the derivation is the same.
func TestDerivationFromACopiedBase(t *testing.T) {
	storage.ForceCopiesForTest(true)
	t.Cleanup(func() { storage.ForceCopiesForTest(false) })
	s := newStagedDay(t)
	s.recoverLost(t)
	if rep := protocol.LastDerivationForTest(); rep.From != "base" || rep.Stage.Cloned || rep.Stage.Bytes == 0 {
		t.Fatalf("the derivation started from %q, cloned %v, %d bytes; want a copy of the base", rep.From, rep.Stage.Cloned, rep.Stage.Bytes)
	}
	if got := s.favourite("three"); !strings.Contains(got, `"on":true`) {
		t.Errorf("A's lost favourite of three: %s", got)
	}
	s.fullDerivationAgrees(t, "after a derivation from a copied base")
}

// A moved-head attempt never takes one generation's result for another's:
// a podcast B resubscribed after the restore has an episode with lost
// changes in its closed generation, and changes in the open one, the last
// pushed while the derivation runs. The episode's records show the open
// generation's state, the live change included, whichever generation's
// scope sorts first.
func TestDerivationKeepsNoResultAcrossGenerations(t *testing.T) {
	s := &stagedDay{catalogEnv: newCatalogEnv(t, stagedTitles...)}
	s.a, s.b, s.c = s.device("A"), s.device("B"), s.device("C")
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", s.refs["one"], map[string]any{"on": true}), "applied")
	s.f = s.headRevision()
	s.advanceBase(t, s.f)
	backup := s.backup(t)
	at := s.headSeq(t)
	s.clock += minute
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", s.refs["two"], map[string]any{"on": true}), "applied")
	s.lost = s.logCommits(t, at)
	s.restore(t, backup)
	s.dropRestoreCheckpoint(t)
	s.a, s.b, s.c = s.successor(t, s.a), s.successor(t, s.b), s.successor(t, s.c)
	// After the restore B resubscribes; the new generation's scopes sort
	// before the closed one's.
	s.clock += minute
	s.pushOK(t, s.b, s.fact(s.b, "podcast.unsubscribe", nil, podTarget(s.p, s.g), map[string]any{}), "applied")
	for contract.GenerationID(s.namespace, s.p, fmt.Sprintf("00000000-0000-4000-8000-%012x", idCounter+1)) > s.g {
		newID()
	}
	s.clock += minute
	sub := s.fact(s.b, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://example.com/feed",
		"observed": map[string]any{"podcast_id": s.p, "generation_id": s.g, "state": "removed"}})
	s.pushOK(t, s.b, sub, "applied")
	g2 := contract.GenerationID(s.namespace, s.p, sub["op_id"].(string))
	two := maps.Clone(s.refs["two"])
	two["generation_id"] = g2
	s.clock += minute
	s.pushOK(t, s.b, s.lfact(s.b, "favorite.set", two, map[string]any{"on": false}), "applied")
	s.r, _ = s.startRecovery(t, s.a, nil)
	withDerivationHooks(t, &protocol.DerivationHooks{BeforePublish: func(attempt int) error {
		if attempt == 1 {
			s.clock += minute
			s.pushOK(t, s.c, s.lfact(s.c, "favorite.set", two, map[string]any{"on": true}), "applied")
		}
		return nil
	}})
	s.recoverLost(t)
	protocol.SetDerivationHooksForTest(nil)
	rep := protocol.LastDerivationForTest()
	t.Logf("written %v\nrefolded %v\n%d reused", rep.Written, rep.Refolded, rep.Reused)
	if rep.Attempts != 2 || rep.Reused == 0 {
		t.Fatalf("%d attempts, %d results reused; want 2, and the second attempt to reuse results", rep.Attempts, rep.Reused)
	}
	if got := s.favourite("two"); !strings.Contains(got, `"on":true`) || !strings.Contains(got, g2) {
		t.Errorf("two's favourite after the derivation: %s; want the open generation's, on", got)
	}
	s.fullDerivationAgrees(t, "after the derivation")
	if rep := s.checkedFromBase(t, true); rep.Written > 0 {
		t.Errorf("the published state differs from the full end pass: %d rows", rep.Written)
	}
}

// A push that lets held-back entries take effect (A's registration waits
// for the podcast B's lost registration creates, and A's unsubscription of
// it waits for the registration) commits, and while its derivation runs C
// starts listening to an episode of the generation the unsubscription
// closes, and favourites it. The main
// file ends as the full replay: none of the rows of C's listening and
// favourite, which only the main file's order made, is left behind.
func TestUnblockingPushLeavesNoRowOnlyTheOldOrderMade(t *testing.T) {
	// C's listening comes during the first attempt, or (the head moving at
	// every attempt) just before the final attempt, which compares only
	// what changed since the attempt before it.
	for _, final := range []bool{false, true} {
		t.Run(map[bool]string{false: "during an attempt", true: "before the final attempt"}[final], func(t *testing.T) {
			unblockingPushDuringItsDerivation(t, final)
		})
	}
}

func unblockingPushDuringItsDerivation(t *testing.T, final bool) {
	const feed = "https://example.com/held"
	e := newEnv(t)
	a, b, c := e.device("A"), e.device("B"), e.device("C")
	backup := e.backup(t)
	atBackup := e.headSeq(t)
	e.clock += minute
	bSub := e.fact(b, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": feed})
	if r := e.push(b, bSub); r[0].Status != "accepted" {
		t.Fatalf("B's subscribe: %+v", r)
	}
	p := contract.PodcastID(e.namespace, bSub["op_id"].(string))
	g := contract.GenerationID(e.namespace, p, bSub["op_id"].(string))
	e.clock += minute
	if r := e.push(a, e.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": feed})); r[0].Status != "accepted" {
		t.Fatalf("A's subscribe: %+v", r)
	}
	e.clock += minute
	e.pushOK(t, a, e.fact(a, "podcast.unsubscribe", []string{a.last}, podTarget(p, g), map[string]any{}), "applied")
	lost := e.logCommits(t, atBackup)
	e.restore(t, backup)
	a, b, c = e.successor(t, a), e.successor(t, b), e.successor(t, c)
	r, _ := e.startRecovery(t, a, nil)
	mine := entries(lost[1:])
	if st := statuses(r.upload(t, mine)); st["joined"] != len(mine) || len(st) != 1 {
		t.Fatalf("A's upload: %v", st)
	}
	e.advanceBaseIgnoringFreeze(t, e.headRevision())
	listen := func(guid string) {
		e.clock += minute
		x := e.episodeRef(p, g, guid)
		e.pushOK(t, c, e.lfact(c, "session.start", x, start(newID(), 0, true)), "applied")
		e.pushOK(t, c, e.lfact(c, "favorite.set", x, map[string]any{"on": true}), "applied")
	}
	withDerivationHooks(t, &protocol.DerivationHooks{BeforePublish: func(attempt int) error {
		switch {
		case !final && attempt == 1, final && attempt == 4:
			listen("x")
		case final && attempt < 4:
			listen(fmt.Sprintf("y%d", attempt))
		}
		return nil
	}})
	e.clock += minute
	if r := e.push(b, bSub); r[0].Status != "accepted" {
		t.Fatalf("B's push again: %+v", r)
	}
	protocol.SetDerivationHooksForTest(nil)
	if rep := protocol.LastDerivationForTest(); rep.Final != final {
		t.Fatalf("%d attempts, final %v", rep.Attempts, rep.Final)
	}
	e.fullDerivationAgrees(t, "after the unblocking push")
	if rep := e.checkedFromBase(t, true); rep.Written > 0 {
		t.Errorf("rows the main file's order alone made are left: %d rows", rep.Written)
	}
}

// A staged upload whose end steps resolve a recovered registration
// provisionally (A's lost subscription and its favourite, without the
// resolution the lost server made) is one commit, as in place: the joins,
// the resolution and the favourite's records together.
func TestStagedUploadWithAProvisionalResolutionIsOneCommit(t *testing.T) {
	const feed = "https://example.com/new"
	s := &stagedDay{catalogEnv: newCatalogEnv(t, stagedTitles...)}
	s.a = s.device("A")
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", s.refs["one"], map[string]any{"on": true}), "applied")
	s.f = s.headRevision()
	s.advanceBase(t, s.f)
	backup := s.backup(t)
	at := s.headSeq(t)
	s.clock += minute
	sub := s.fact(s.a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": feed})
	if r := s.push(s.a, sub); r[0].Status != "accepted" {
		t.Fatalf("A's subscribe: %+v", r)
	}
	p := contract.PodcastID(s.namespace, sub["op_id"].(string))
	g := contract.GenerationID(s.namespace, p, sub["op_id"].(string))
	ref := s.episodeRef(p, g, "n1")
	s.clock += minute
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", ref, map[string]any{"on": true}), "applied")
	s.lost = s.logCommits(t, at)
	s.restore(t, backup)
	s.dropRestoreCheckpoint(t)
	s.a = s.successor(t, s.a)
	s.r, _ = s.startRecovery(t, s.a, nil)
	start := s.headSeq(t)
	s.recoverLost(t)
	commits := s.commitsAfter(t, start)
	if len(commits) != 1 {
		t.Fatalf("%d commits appended; want one", len(commits))
	}
	var body struct {
		Accepted  []any            `json:"accepted"`
		Decisions []map[string]any `json:"decisions"`
		Records   []map[string]any `json:"records"`
	}
	if err := json.Unmarshal(commits[0].Canonical, &body); err != nil {
		t.Fatal(err)
	}
	resolution, favourite := false, false
	for _, d := range body.Decisions {
		resolution = resolution || d["decision_type"] == "podcast.resolution"
	}
	for _, r := range body.Records {
		favourite = favourite || r["entity"] == "episode" && r["field_group"] == "favorite"
	}
	if len(body.Accepted) != 2 || !resolution || !favourite {
		t.Errorf("the commit carries %d joins, a resolution %v, the favourite %v; want both joins, the resolution and the favourite",
			len(body.Accepted), resolution, favourite)
	}
	if got := s.records()["episode/"+ref["episode_id"].(string)+"/favorite"]; !strings.Contains(got, `"on":true`) {
		t.Errorf("A's lost favourite: %s", got)
	}
	s.fullDerivationAgrees(t, "after the upload")
	if rep := s.checkedFromBase(t, true); rep.Written > 0 {
		t.Errorf("the published state differs from the full end pass: %d rows", rep.Written)
	}
}

// While a staged upload's derivation runs, nothing outside it sees the
// joins: a snapshot names none of the joined facts or decisions, and the
// account's decisions are those published.
func TestStagedJoinsUnseenUntilPublished(t *testing.T) {
	s := newMovedHeadDay(t)
	var ids []string
	for _, c := range s.lost {
		for _, x := range c.entries {
			switch {
			case x.Fact != nil && x.Fact.Fact != nil && x.Fact.Fact.AuthorID != s.b.inst.InstallID:
				ids = append(ids, x.Fact.OpID)
			case x.Decision != nil:
				ids = append(ids, x.Decision["decision_id"].(string))
			}
		}
	}
	resolutions := func() []string {
		var out []string
		if err := s.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
			ds, err := tx.Account(s.account).DecisionsOf("podcast.resolution")
			for _, d := range ds {
				out = append(out, d.DecisionID)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	before := resolutions()
	withDerivationHooks(t, &protocol.DerivationHooks{BeforePublish: func(attempt int) error {
		if attempt != 1 {
			return nil
		}
		resp, err := s.svc.Snapshot(context.Background(), protocol.SnapshotRequest{AccountID: s.account, Mode: "attach", InstallID: s.c.inst.InstallID})
		if err != nil {
			return err
		}
		data, err := json.Marshal(resp)
		if err != nil {
			return err
		}
		for _, id := range ids {
			if strings.Contains(string(data), id) {
				t.Errorf("a snapshot during the derivation names the joined %s", id)
			}
		}
		if got := resolutions(); !slices.Equal(got, before) {
			t.Errorf("the account's resolutions during the derivation: %v; published: %v", got, before)
		}
		return nil
	}})
	s.recoverLost(t)
	protocol.SetDerivationHooksForTest(nil)
	s.fullDerivationAgrees(t, "after the upload")
}

// unresolvedDay is a library with a replay base, a backup, and a lost day
// in which B subscribed a feed (its resolution and alias made then) and A
// subscribed the same feed and favourited one of its episodes; the
// restore's checkpoint is removed (an upload derives staged from the
// base). A uploads its own facts without the resolution the lost server
// made for them, and B's whole commit: A's subscription is resolved
// provisionally by the upload's end steps, and unified with B's.
type unresolvedDay struct {
	*stagedDay
	upload []protocol.RecoveryEntry
	bSub   map[string]any
	ref    map[string]any // A's favourited episode
}

func newUnresolvedDay(t *testing.T) *unresolvedDay {
	t.Helper()
	const feed = "https://example.com/shared"
	s := &stagedDay{catalogEnv: newCatalogEnv(t, stagedTitles...)}
	s.a, s.b, s.c = s.device("A"), s.device("B"), s.device("C")
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", s.refs["one"], map[string]any{"on": true}), "applied")
	s.f = s.headRevision()
	s.advanceBase(t, s.f)
	backup := s.backup(t)
	at := s.headSeq(t)
	s.clock += minute
	bSub := s.fact(s.b, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": feed})
	if r := s.push(s.b, bSub); r[0].Status != "accepted" {
		t.Fatalf("B's subscribe: %+v", r)
	}
	p := contract.PodcastID(s.namespace, bSub["op_id"].(string))
	g := contract.GenerationID(s.namespace, p, bSub["op_id"].(string))
	s.clock += minute
	if r := s.push(s.a, s.fact(s.a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": feed})); r[0].Status != "accepted" {
		t.Fatalf("A's subscribe: %+v", r)
	}
	ref := s.episodeRef(p, g, "shared-one")
	s.clock += minute
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", ref, map[string]any{"on": true}), "applied")
	s.lost = s.logCommits(t, at)
	s.restore(t, backup)
	s.dropRestoreCheckpoint(t)
	upload := append(own(s.lost, s.a), entries(s.lost[:1])...)
	s.a, s.b, s.c = s.successor(t, s.a), s.successor(t, s.b), s.successor(t, s.c)
	s.r, _ = s.startRecovery(t, s.a, nil)
	return &unresolvedDay{stagedDay: s, upload: upload, bSub: bSub, ref: ref}
}

// recover uploads A's facts and B's commit, and requires them joined.
func (u *unresolvedDay) recover(t *testing.T) {
	t.Helper()
	if st := statuses(u.r.upload(t, u.upload)); st["joined"] != len(u.upload) || len(st) != 1 {
		t.Fatalf("the upload: %v", st)
	}
}

// requireDerived requires no derivation pending and the account equal to
// its full replay.
func (e *env) requireDerived(t *testing.T, when string) {
	t.Helper()
	if pending, err := e.svc.DerivationPending(context.Background(), e.account); err != nil || pending {
		t.Fatalf("%s: a derivation is still pending (%v)", when, err)
	}
	e.fullDerivationAgrees(t, when)
	if rep := e.checkedFromBase(t, true); rep.Written > 0 {
		t.Errorf("%s: the published state differs from the full replay: %d rows", when, rep.Written)
	}
}

// A staged upload whose end steps both resolve a registration
// provisionally (A's lost subscription to a second feed, uploaded without
// its resolution) and unify (A's lost subscription to a feed B subscribed
// to after the restore, with its resolution and alias: two podcasts for
// one feed) publishes, in one commit, the joins, the resolution, the merge
// and the records.
func TestStagedProvisionalResolutionAndUnification(t *testing.T) {
	const feed, second = "https://example.com/shared", "https://example.com/second"
	s := &stagedDay{catalogEnv: newCatalogEnv(t, stagedTitles...)}
	s.a, s.b = s.device("A"), s.device("B")
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", s.refs["one"], map[string]any{"on": true}), "applied")
	s.f = s.headRevision()
	s.advanceBase(t, s.f)
	backup := s.backup(t)
	at := s.headSeq(t)
	for _, url := range []string{feed, second} {
		s.clock += minute
		if r := s.push(s.a, s.fact(s.a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": url})); r[0].Status != "accepted" {
			t.Fatalf("A's subscribe: %+v", r)
		}
	}
	s.lost = s.logCommits(t, at)
	s.restore(t, backup)
	s.dropRestoreCheckpoint(t)
	s.clock += minute
	if r := s.push(s.b, s.fact(s.b, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": feed})); r[0].Status != "accepted" {
		t.Fatalf("B's subscribe: %+v", r)
	}
	upload := append(entries(s.lost[:1]), own(s.lost[1:], s.a)...)
	s.a = s.successor(t, s.a)
	s.r, _ = s.startRecovery(t, s.a, nil)
	start := s.headSeq(t)
	if st := statuses(s.r.upload(t, upload)); st["joined"] != len(upload) || len(st) != 1 {
		t.Fatalf("the upload: %v", st)
	}
	if n := len(s.commitsAfter(t, start)); n != 1 {
		t.Errorf("%d commits appended; want one", n)
	}
	if merges := s.decisionsOf(t, "podcast.merge"); len(merges) == 0 {
		t.Errorf("no merge of the feed's two podcasts")
	}
	requireAdmissionOrder(t, s.commitsAfter(t, start)[0])
	s.requireDerived(t, "after the upload")
}

// requireAdmissionOrder requires what a commit first commits (the receipts
// and decisions at its own epoch and seq) to hold the indexes 0, 1, … once
// each (PROTOCOL §6.2), in the order a staged publication makes them: the
// provisional resolutions first, then the unification's decisions, the
// queue's layout last (§7.6).
func requireAdmissionOrder(t *testing.T, c storage.StoredCommit) {
	t.Helper()
	type position struct{ Epoch, Seq, Index int64 }
	var body struct {
		Accepted []struct {
			Receipt position `json:"receipt"`
		} `json:"accepted"`
		Decisions []struct {
			position
			Type string `json:"decision_type"`
		} `json:"decisions"`
	}
	if err := json.Unmarshal(c.Canonical, &body); err != nil {
		t.Fatal(err)
	}
	stage := func(typ string) int {
		switch typ {
		case "podcast.resolution", "podcast.alias":
			return 0
		case "queue.layout":
			return 2
		}
		return 1
	}
	at := map[int64]string{}
	place := func(p position, what string) {
		if p.Epoch != c.Epoch || p.Seq != c.Seq {
			return // a recovered entry, at its own place
		}
		if other, ok := at[p.Index]; ok {
			t.Errorf("commit %d: %s and %s both at index %d", c.Seq, other, what, p.Index)
		}
		at[p.Index] = what
	}
	for _, a := range body.Accepted {
		place(a.Receipt, "a receipt")
	}
	for _, d := range body.Decisions {
		place(d.position, d.Type)
	}
	last := -1
	for i := range int64(len(at)) {
		what, ok := at[i]
		if !ok {
			t.Errorf("commit %d: no entry at index %d of %d: %v", c.Seq, i, len(at), at)
			return
		}
		if stage(what) < last {
			t.Errorf("commit %d: %s at index %d after a later step's decision: %v", c.Seq, what, i, at)
		}
		last = max(last, stage(what))
	}
}

// A staged upload whose end steps resolve a registration provisionally
// publishes while another phone keeps pushing: every push moves the head
// under the derivation, which catches up with each, reaches its bounded
// final attempt (PROTOCOL §17.14 step 4) and publishes the resolution in
// its commit, signed there, first, and the account ends as its full replay.
func TestProvisionalResolutionPublishesUnderSteadyPushes(t *testing.T) {
	u := newUnresolvedDay(t)
	start := u.headSeq(t)
	const most = 12 // ordinary attempts the hook lets run (a derivation that never publishes is stopped)
	calls := 0
	var answers []string
	withDerivationHooks(t, &protocol.DerivationHooks{BeforePublish: func(int) error {
		if calls++; calls > most {
			protocol.SetDerivationHooksForTest(nil)
			return errors.New("the derivation has not published after steady pushes")
		}
		u.clock += minute
		for _, r := range u.push(u.c, u.lfact(u.c, "favorite.set", u.refs["two"], map[string]any{"on": calls%2 == 1})) {
			answers = append(answers, r.Status)
		}
		return nil
	}})
	u.recover(t)
	protocol.SetDerivationHooksForTest(nil)
	if calls > most {
		t.Fatalf("the derivation ran %d attempts under pushes without publishing", calls)
	}
	for i, a := range answers {
		if a != "accepted" {
			t.Fatalf("push %d during the derivation: %s", i, a)
		}
	}
	rep := protocol.LastDerivationForTest()
	t.Logf("derivation: %d attempts, final %v (writer %v), %d pushes during it", rep.Attempts, rep.Final, rep.Locked, len(answers))
	if !rep.Final || len(answers) == 0 {
		t.Fatalf("the derivation published in attempt %d, final %v, after %d pushes; want its final attempt after the pushes",
			rep.Attempts, rep.Final, len(answers))
	}
	head := u.env.head()
	var resolved bool
	for _, c := range u.commitsAfter(t, start) {
		if c.Seq != head.Seq {
			continue
		}
		var body struct {
			Decisions []map[string]any `json:"decisions"`
		}
		if err := json.Unmarshal(c.Canonical, &body); err != nil {
			t.Fatal(err)
		}
		for _, d := range body.Decisions {
			resolved = resolved || d["decision_type"] == "podcast.resolution"
		}
		requireAdmissionOrder(t, c)
	}
	if !resolved {
		t.Errorf("the derivation's commit %d carries no resolution", head.Seq)
	}
	u.requireDerived(t, "after the upload under pushes")
}

// While such an upload's derivation runs, another phone subscribes to the
// same feed: no decision the publication carries takes the rank the live
// push took, and the account ends as its full replay.
func TestStagedProvisionalResolutionDuringALivePush(t *testing.T) {
	u := newUnresolvedDay(t)
	pushed := false
	withDerivationHooks(t, &protocol.DerivationHooks{BeforePublish: func(int) error {
		if !pushed {
			pushed = true
			u.clock += minute
			if r := u.push(u.c, u.fact(u.c, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://example.com/shared"})); r[0].Status != "accepted" {
				return fmt.Errorf("C's subscribe: %+v", r)
			}
		}
		return nil
	}})
	u.recover(t)
	protocol.SetDerivationHooksForTest(nil)
	if !pushed {
		t.Fatal("no push during the derivation")
	}
	head := u.env.head()
	if err := u.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		ds, err := tx.Account(u.account).DecisionsOf("podcast.resolution", "podcast.alias", "podcast.merge")
		for _, d := range ds {
			if d.Epoch == head.Epoch && (d.PubEpoch != d.Epoch || d.PubSeq != d.Seq) {
				t.Errorf("%s %s ranked at %d published at %d", d.DecisionType, d.DecisionID, d.Seq, d.PubSeq)
			}
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	u.requireDerived(t, "after the upload")
}

// An account not compacted whose replay base has moved past a recovered
// entry's place (the base advanced after the restore, so the lost
// timeline's receipts sort before its position) derives the upload from its
// whole archive, never from the base, which already went past where the
// entry belongs (PROTOCOL §17.14, "Where it starts"): the published state is
// the full replay's.
func TestJoinBeforeTheBaseDerivesFromTheWholeArchive(t *testing.T) {
	s := newStagedDay(t)
	s.clock += minute
	s.pushOK(t, s.b, s.lfact(s.b, "favorite.set", s.refs["five"], map[string]any{"on": true}), "applied")
	s.advanceBaseIgnoringFreeze(t, s.headRevision())
	s.recoverLost(t)
	if rep := protocol.LastDerivationForTest(); rep.From != "empty" {
		t.Errorf("the derivation started from %q; want the whole archive (empty)", rep.From)
	}
	if got := s.favourite("three"); !strings.Contains(got, `"on":true`) {
		t.Errorf("A's lost favourite of three: %s", got)
	}
	s.fullDerivationAgrees(t, "after the upload")
}

// newProvisionalDay is a library with a replay base, a backup and a lost
// day in which A subscribed (subscribe builds the fact), A recovering: it
// uploads its own facts, without the resolution the lost server made, so
// its derivation resolves the subscription provisionally. before runs
// before the backup.
func newProvisionalDay(t *testing.T, before func(s *stagedDay), subscribe func(s *stagedDay, d *device) map[string]any) *stagedDay {
	t.Helper()
	s := &stagedDay{catalogEnv: newCatalogEnv(t, stagedTitles...)}
	s.a, s.b, s.c = s.device("A"), s.device("B"), s.device("C")
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", s.refs["one"], map[string]any{"on": true}), "applied")
	s.f = s.headRevision()
	s.advanceBase(t, s.f)
	if before != nil {
		before(s)
	}
	backup := s.backup(t)
	at := s.headSeq(t)
	s.clock += minute
	if r := s.push(s.a, subscribe(s, s.a)); r[0].Status != "accepted" {
		t.Fatalf("A's subscribe: %+v", r)
	}
	s.lost = s.logCommits(t, at)
	s.restore(t, backup)
	s.dropRestoreCheckpoint(t)
	s.a, s.b, s.c = s.successor(t, s.a), s.successor(t, s.b), s.successor(t, s.c)
	s.r, _ = s.startRecovery(t, s.a, nil)
	return s
}

// recoverWhileCSubscribes uploads A's own lost facts while C, once, pushes
// the same subscription live during the derivation.
func (s *stagedDay) recoverWhileCSubscribes(t *testing.T, subscribe func(s *stagedDay, d *device) map[string]any) {
	t.Helper()
	pushed := false
	withDerivationHooks(t, &protocol.DerivationHooks{BeforePublish: func(int) error {
		if !pushed {
			pushed = true
			s.clock += minute
			if r := s.push(s.c, subscribe(s, s.c)); r[0].Status != "accepted" {
				return fmt.Errorf("C's subscribe: %+v", r)
			}
		}
		return nil
	}})
	s.recoverLost(t)
	protocol.SetDerivationHooksForTest(nil)
	if !pushed {
		t.Fatal("no push during the derivation")
	}
}

// A staged upload resolves A's lost re-subscription of a podcast it had
// unsubscribed before the backup (opening a generation) while C re-subscribes
// it live: the provisional resolution is made again after C's, so the
// podcast has one open generation, unsubscribing it leaves the podcast
// unsubscribed, and the account is its full replay.
func TestProvisionalReopenDuringALiveReopen(t *testing.T) {
	resubscribe := func(s *stagedDay, d *device) map[string]any {
		return s.fact(d, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://example.com/feed",
			"observed": map[string]any{"podcast_id": s.p, "generation_id": s.g, "state": "removed"}})
	}
	s := newProvisionalDay(t, func(s *stagedDay) {
		s.clock += minute
		s.pushOK(t, s.a, s.fact(s.a, "podcast.unsubscribe", nil, podTarget(s.p, s.g), map[string]any{}), "applied")
	}, resubscribe)
	s.recoverWhileCSubscribes(t, resubscribe)
	open := func() []string {
		var ids []string
		if err := s.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
			gens, err := tx.Account(s.account).Generations(s.p)
			for _, g := range gens {
				if g.ClosedBy == "" {
					ids = append(ids, g.ID)
				}
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return ids
	}
	live := open()
	if len(live) != 1 {
		t.Fatalf("the podcast has %d open generations after the recovery: %v; want one", len(live), live)
	}
	s.requireDerived(t, "after the upload")
	s.clock += minute
	s.pushOK(t, s.c, s.fact(s.c, "podcast.unsubscribe", nil, podTarget(s.p, live[0]), map[string]any{}), "applied")
	if got := s.records()["podcast/"+s.p+"/subscription"]; strings.Contains(got, `"state":"subscribed"`) {
		t.Errorf("the podcast is still subscribed after its open generation was unsubscribed: %s (open: %v)", got, open())
	}
	s.requireDerived(t, "after the unsubscribe")
}

// A staged upload resolves A's lost subscription to a feed new to the
// library (creating its podcast) while C subscribes to the same feed live:
// the provisional resolution is made again after C's, and the account is its
// full replay.
func TestProvisionalCreateDuringALiveSubscribe(t *testing.T) {
	subscribe := func(s *stagedDay, d *device) map[string]any {
		return s.fact(d, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://example.com/new"})
	}
	s := newProvisionalDay(t, nil, subscribe)
	s.recoverWhileCSubscribes(t, subscribe)
	s.requireDerived(t, "after the upload")
}

// heldBackDayOn is a library with a replay base whose lost day has B
// subscribing a feed and A subscribing it too (waiting for B's podcast once
// recovered without it) and then listening to and favouriting an episode of
// the podcast A had before: A's upload holds the subscription back, and the
// listening and favourite, which wait for it, are joined anyway, their rows
// in the main file. unsubscribe is a lost unsubscription of that podcast by
// C, after A's changes.
type heldBackDayOn struct {
	*stagedDay
	bSub        map[string]any
	unsubCommit []replicaCommit
}

func newHeldBackDayOn(t *testing.T) *heldBackDayOn {
	t.Helper()
	const feed = "https://example.com/later"
	s := &stagedDay{catalogEnv: newCatalogEnv(t, stagedTitles...)}
	s.a, s.b, s.c = s.device("A"), s.device("B"), s.device("C")
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", s.refs["one"], map[string]any{"on": true}), "applied")
	s.f = s.headRevision()
	s.advanceBase(t, s.f)
	backup := s.backup(t)
	at := s.headSeq(t)
	s.clock += minute
	bSub := s.fact(s.b, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": feed})
	if r := s.push(s.b, bSub); r[0].Status != "accepted" {
		t.Fatalf("B's subscribe: %+v", r)
	}
	s.clock += minute
	if r := s.push(s.a, s.fact(s.a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": feed})); r[0].Status != "accepted" {
		t.Fatalf("A's subscribe: %+v", r)
	}
	ja := s.episodeRef(s.p, s.g, "joined-anyway")
	s.clock += minute
	s.pushOK(t, s.a, s.lfact(s.a, "session.start", ja, start(newID(), 0, true)), "applied")
	s.clock += minute
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", ja, map[string]any{"on": true}), "applied")
	s.clock += minute
	s.pushOK(t, s.c, s.fact(s.c, "podcast.unsubscribe", nil, podTarget(s.p, s.g), map[string]any{}), "applied")
	s.lost = s.logCommits(t, at)
	s.restore(t, backup)
	s.dropRestoreCheckpoint(t)
	h := &heldBackDayOn{stagedDay: s, bSub: bSub, unsubCommit: s.lost[len(s.lost)-1:]}
	mine := own(s.lost, s.a)
	for _, x := range entries(s.lost[1:2]) {
		if x.Decision != nil {
			mine = append(mine, x) // the resolution that joined B's podcast
		}
	}
	s.a, s.b, s.c = s.successor(t, s.a), s.successor(t, s.b), s.successor(t, s.c)
	s.r, _ = s.startRecovery(t, s.a, nil)
	if st := statuses(s.r.upload(t, mine)); st["joined"] != len(mine) || len(st) != 1 {
		t.Fatalf("A's upload: %v", st)
	}
	return h
}

// A new phone unsubscribes from the podcast live, then B pushes its lost
// subscription again, which lets A's held-back subscription take effect:
// A's listening and favourite now come after the unsubscription, and none
// of the rows the main file holds for them stays.
func TestUnblockingPushLeavesNoEarlierJoinedAnywayRow(t *testing.T) {
	h := newHeldBackDayOn(t)
	h.clock += minute
	d := h.device("D")
	h.pushOK(t, d, h.fact(d, "podcast.unsubscribe", nil, podTarget(h.p, h.g), map[string]any{}), "applied")
	h.clock += minute
	if r := h.push(h.b, h.bSub); r[0].Status != "accepted" {
		t.Fatalf("B's push again: %+v", r)
	}
	h.requireDerived(t, "after the unblocking push")
}

// C's phone recovers its lost unsubscription, which comes after A's
// listening and favourite: none of the rows the main file holds for them
// stays.
func TestRecoveryUploadLeavesNoEarlierJoinedAnywayRow(t *testing.T) {
	h := newHeldBackDayOn(t)
	r, _ := h.startRecovery(t, h.c, nil)
	if st := statuses(r.upload(t, entries(h.unsubCommit))); st["joined"] == 0 {
		t.Fatalf("C's upload: %v", st)
	}
	h.requireDerived(t, "after C's upload")
}

// An upload's derivation fails twice (a transient fault): the derivation
// stays pending and is tried again in the background until it publishes,
// with no request waiting for it, and the phone's next push of a recovered
// fact finds it archived.
func TestPendingDerivationFinishesAfterATransientFailure(t *testing.T) {
	s := newStagedDay(t)
	s.svc.SetRecoveryJobHooksForTest(nil, 0, 20*time.Millisecond)
	t.Cleanup(func() { s.svc.SetRecoveryJobHooksForTest(nil, 0, 0) })
	failures := 2
	withDerivationHooks(t, &protocol.DerivationHooks{BeforePublish: func(int) error {
		if failures > 0 {
			failures--
			return errors.New("a transient fault")
		}
		return nil
	}})
	mine := own(s.lost, s.a)
	if st := statuses(s.r.upload(t, mine)); st["joined"] != len(mine) {
		t.Fatalf("A's upload: %v", st)
	}
	deadline := time.Now().Add(time.Minute)
	for {
		pending, err := s.svc.DerivationPending(context.Background(), s.account)
		if err != nil {
			t.Fatal(err)
		}
		if !pending {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the derivation is still pending a minute after its faults")
		}
		runtime.Gosched()
	}
	s.svc.WaitRecoveryJobsForTest()
	protocol.SetDerivationHooksForTest(nil)
	resp, err := s.rawPush(s.a, []protocol.PushOp{{InstallSeq: s.a.seq + 1, Fact: mine[0].Fact}}, nil)
	if err != nil || resp.Results[0].Status != "duplicate" {
		t.Fatalf("the recovered fact pushed again: %+v %v", resp, err)
	}
	s.requireDerived(t, "after the retries")
}

// A rebuild from the base while an upload's derivation is pending publishes
// as the derivation would: the joins with the end steps, in one commit, and
// nothing stays pending.
func TestRebuildPublishesAPendingDerivation(t *testing.T) {
	s := newStagedDay(t)
	s.svc.SetRecoveryJobHooksForTest(nil, 0, time.Hour)
	t.Cleanup(func() { s.svc.SetRecoveryJobHooksForTest(nil, 0, 0) })
	failing := true
	withDerivationHooks(t, &protocol.DerivationHooks{BeforePublish: func(int) error {
		if failing {
			return errors.New("a fault")
		}
		return nil
	}})
	mine := own(s.lost, s.a)
	if st := statuses(s.r.upload(t, mine)); st["joined"] != len(mine) {
		t.Fatalf("A's upload: %v", st)
	}
	if pending, err := s.svc.DerivationPending(context.Background(), s.account); err != nil || !pending {
		t.Fatalf("no derivation pending after the fault: %v", err)
	}
	failing = false
	start := s.headSeq(t)
	var err error
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); runtime.Gosched() {
		// The background retry may hold the claim a moment.
		if _, err = s.svc.RebuildFromBase(context.Background(), s.account); err == nil || !strings.Contains(err.Error(), "server_busy") {
			break
		}
	}
	if err != nil {
		t.Fatalf("the rebuild: %v", err)
	}
	if n := len(s.commitsAfter(t, start)); n != 1 {
		t.Errorf("%d commits appended; want one", n)
	}
	if got := s.favourite("three"); !strings.Contains(got, `"on":true`) {
		t.Errorf("A's lost favourite of three: %s", got)
	}
	s.requireDerived(t, "after the rebuild")
}

// finalWindowDay is a library with a replay base whose lost day has B
// subscribing a feed and A subscribing it too and favouriting one of its
// episodes; A uploads its own facts and its subscription's resolution, not
// B's subscription: A's subscription and favourite wait for B's podcast.
type finalWindowDay struct {
	*stagedDay
	mine []protocol.RecoveryEntry
	bSub map[string]any
	ref  map[string]any // A's favourite's episode
}

func newFinalWindowDay(t *testing.T) *finalWindowDay {
	t.Helper()
	const feed = "https://example.com/waited"
	s := &stagedDay{catalogEnv: newCatalogEnv(t, stagedTitles...)}
	s.a, s.b = s.device("A"), s.device("B")
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", s.refs["one"], map[string]any{"on": true}), "applied")
	s.f = s.headRevision()
	s.advanceBase(t, s.f)
	backup := s.backup(t)
	at := s.headSeq(t)
	s.clock += minute
	bSub := s.fact(s.b, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": feed})
	if r := s.push(s.b, bSub); r[0].Status != "accepted" {
		t.Fatalf("B's subscribe: %+v", r)
	}
	p := contract.PodcastID(s.namespace, bSub["op_id"].(string))
	g := contract.GenerationID(s.namespace, p, bSub["op_id"].(string))
	s.clock += minute
	if r := s.push(s.a, s.fact(s.a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": feed})); r[0].Status != "accepted" {
		t.Fatalf("A's subscribe: %+v", r)
	}
	ref := s.episodeRef(p, g, "waited")
	s.clock += minute
	s.pushOK(t, s.a, s.lfact(s.a, "favorite.set", ref, map[string]any{"on": true}), "applied")
	s.lost = s.logCommits(t, at)
	s.restore(t, backup)
	s.dropRestoreCheckpoint(t)
	mine := own(s.lost, s.a)
	for _, x := range entries(s.lost[1:2]) {
		if x.Decision != nil {
			mine = append(mine, x)
		}
	}
	s.a, s.b = s.successor(t, s.a), s.successor(t, s.b)
	s.r, _ = s.startRecovery(t, s.a, nil)
	return &finalWindowDay{stagedDay: s, mine: mine, bSub: bSub, ref: ref}
}

// toggle is another phone's favourite of one, pushed to move the head.
func (w *finalWindowDay) toggle(t *testing.T, on bool) {
	t.Helper()
	d := w.device("D")
	w.clock += minute
	w.pushOK(t, d, w.lfact(d, "favorite.set", w.refs["two"], map[string]any{"on": on}), "applied")
}

// The final attempt is over its budget, so another ordinary attempt runs
// first: during it B's phone pushes its subscription again with a burst of
// changes, which lets A's subscription and favourite take effect in that
// attempt's catch-up. One more push moves the head. The final attempt
// compares what changed since that ordinary attempt, its new rows included:
// A's favourite is published with its episode.
func TestFinalAttemptAfterAnOverBudgetCatchUp(t *testing.T) {
	w := newFinalWindowDay(t)
	attempts := 0
	withDerivationHooks(t, &protocol.DerivationHooks{FinalAttemptEntries: 5, BeforePublish: func(attempt int) error {
		attempts++
		switch attempts {
		case 4:
			w.clock += minute
			if r := w.push(w.b, w.bSub); r[0].Status != "accepted" {
				return fmt.Errorf("B's push again: %+v", r)
			}
			for i := range 10 {
				w.toggle(t, i%2 == 0)
			}
		case 1, 2, 3, 5:
			w.toggle(t, attempts%2 == 0)
		}
		return nil
	}})
	if st := statuses(w.r.upload(t, w.mine)); st["joined"] != len(w.mine) || len(st) != 1 {
		t.Fatalf("A's upload: %v", st)
	}
	protocol.SetDerivationHooksForTest(nil)
	if rep := protocol.LastDerivationForTest(); !rep.Final || attempts != 5 {
		t.Fatalf("%d end passes, final %v; want an over-budget fallback, then the final attempt", attempts, rep.Final)
	}
	if got := w.records()["episode/"+w.ref["episode_id"].(string)+"/favorite"]; !strings.Contains(got, `"on":true`) {
		t.Errorf("A's favourite: %q", got)
	}
	w.requireDerived(t, "after the upload")
}

// A final attempt that rolls back (its request goes away) leaves no note
// of the main file's writes behind: the pushes after it are not noted.
func TestRolledBackFinalAttemptLeavesNoWriteNote(t *testing.T) {
	s := newStagedDay(t)
	s.recoverLost(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	attempts := 0
	withDerivationHooks(t, &protocol.DerivationHooks{
		BeforePublish: func(int) error {
			attempts++
			s.clock += minute
			d := s.device("D")
			s.pushOK(t, d, s.lfact(d, "favorite.set", s.refs["two"], map[string]any{"on": attempts%2 == 0}), "applied")
			return nil
		},
		DropDirty: func(attempt int, _ string) bool {
			if attempt > 4 {
				cancel()
			}
			return false
		},
	})
	if _, err := s.svc.RebuildFromBase(ctx, s.account); err == nil {
		t.Fatal("the derivation published although its request went away")
	}
	protocol.SetDerivationHooksForTest(nil)
	s.clock += minute
	d := s.device("D")
	s.pushOK(t, d, s.lfact(d, "favorite.set", s.refs["three"], map[string]any{"on": true}), "applied")
	if err := s.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		if _, noted, err := tx.DerivedWrites(s.account); err != nil || noted {
			t.Errorf("the main file's writes are still noted after the final attempt rolled back (%v)", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// The background runner, asked to derive again just as it finds nothing
// pending and ends, derives once more: what was asked meanwhile is not left
// pending.
func TestDerivationRunnerAskedAgainAsItEnds(t *testing.T) {
	s := newStagedDay(t)
	s.recoverLost(t)
	mark := func() {
		if err := s.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
			return tx.Account(s.account).MarkDerivation(false, false, s.clock)
		}); err != nil {
			t.Fatal(err)
		}
	}
	asked := false
	s.svc.SetRecoveryJobHooksForTest(func(point string) error {
		if point == "derivations idle" && !asked {
			asked = true
			mark()
			s.svc.RetryDerivationsForTest(s.account)
		}
		return nil
	}, 0, 20*time.Millisecond)
	t.Cleanup(func() { s.svc.SetRecoveryJobHooksForTest(nil, 0, 0) })
	mark()
	s.svc.RetryDerivationsForTest(s.account)
	s.svc.WaitRecoveryJobsForTest()
	if !asked {
		t.Fatal("the runner never ended")
	}
	if pending, err := s.svc.DerivationPending(context.Background(), s.account); err != nil || pending {
		t.Fatalf("a derivation asked for as the runner ended is still pending (%v)", err)
	}
}

// The final attempt compares the rows the attempt before it wrote in its
// end pass: A's listening and favourite, joined anyway (their rows in the
// main file since A's upload), are made again by that end pass; then a new
// phone unsubscribes from their podcast, so the final attempt's end pass
// rejects them and writes none of their rows. None of them stays.
func TestFinalAttemptComparesTheLastEndPassRows(t *testing.T) {
	h := newHeldBackDayOn(t)
	attempts := 0
	withDerivationHooks(t, &protocol.DerivationHooks{BeforePublish: func(int) error {
		attempts++
		h.clock += minute
		d := h.device("D")
		if attempts == 4 {
			h.pushOK(t, d, h.fact(d, "podcast.unsubscribe", nil, podTarget(h.p, h.g), map[string]any{}), "applied")
		} else if attempts < 4 {
			h.pushOK(t, d, h.lfact(d, "favorite.set", h.refs["two"], map[string]any{"on": attempts%2 == 0}), "applied")
		}
		return nil
	}})
	if _, err := h.svc.RebuildFromBase(context.Background(), h.account); err != nil {
		t.Fatal(err)
	}
	protocol.SetDerivationHooksForTest(nil)
	if rep := protocol.LastDerivationForTest(); !rep.Final {
		t.Fatalf("no final attempt (%d attempts)", rep.Attempts)
	}
	h.requireDerived(t, "after the derivation")
}
