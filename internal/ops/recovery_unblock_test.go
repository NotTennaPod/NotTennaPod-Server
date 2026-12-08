package ops

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// A recovery's derivation joins anyway a registration whose podcast or
// generation the archive does not create yet, and a promoted fact whose
// dependency it does not hold (storage/heldback.go). What creates it later
// (a push) derives the account again, so that the state is always the whole
// archive's replay, and a backup taken afterwards is settled.

// heldBackDay is a day a backup lacks: B registers a feed (creating its
// podcast), A registers it too (joining it), and C changes its discovery
// policy last. After the restore, A recovers first: its registration is
// joined without the podcast.
type heldBackDay struct {
	*env
	a, b, c    *device
	lost       []replicaCommit
	bFacts     []map[string]any // B's facts of the day, in order
	p          string
	ra         *recovery
	aSecret    *protocol.Secret
	aSubscribe map[string]any
}

// newHeldBackDay runs the day: bFacts builds B's facts (the first creates
// the podcast), aPayload is A's subscribe payload beyond the feed URL.
func newHeldBackDay(t *testing.T, feed string, bFacts func(e *env, b *device) []map[string]any, aPayload map[string]any,
	aSecret *protocol.Secret) *heldBackDay {
	t.Helper()
	e := newEnv(t)
	h := &heldBackDay{env: e, a: e.device("A"), b: e.device("B"), c: e.device("C"), aSecret: aSecret}
	backup := e.backup(t)
	atBackup := e.headSeq(t)
	e.clock += minute
	h.bFacts = bFacts(e, h.b)
	for _, f := range h.bFacts {
		e.clock += minute
		if r := e.push(h.b, f); r[0].Status != "accepted" {
			t.Fatalf("B's %s: %+v", f["type"], r)
		}
	}
	h.p = contract.PodcastID(e.namespace, h.bFacts[0]["op_id"].(string))
	e.clock += minute
	payload := map[string]any{"feed_url": feed}
	for k, v := range aPayload {
		payload[k] = v
	}
	h.aSubscribe = e.fact(h.a, "podcast.subscribe", nil, []any{}, payload)
	parsed, err := protocol.ParseFact(h.aSubscribe)
	if err != nil {
		t.Fatal(err)
	}
	var secrets []protocol.Secret
	if aSecret != nil {
		secrets = []protocol.Secret{*aSecret}
	}
	if resp, err := e.rawPush(h.a, []protocol.PushOp{{InstallSeq: h.a.seq + 1, Fact: parsed}}, secrets); err != nil || resp.Results[0].Status != "accepted" {
		t.Fatalf("A's subscribe: %+v %v", resp, err)
	}
	h.a.seq++
	e.clock += minute
	e.pushOK(t, h.c, e.fact(h.c, "account.set_discovery_policy", nil, []any{map[string]any{"entity": "account", "id": e.account}},
		map[string]any{"new_episodes_action": "inbox"}), "applied")
	h.lost = e.logCommits(t, atBackup)
	e.restore(t, backup)
	h.a, h.b, h.c = e.successor(t, h.a), e.successor(t, h.b), e.successor(t, h.c)
	h.ra, _ = e.startRecovery(t, h.a, nil)
	// A's commit: its subscribe and the resolution that joined B's podcast.
	mine := entries(h.lost[len(h.bFacts) : len(h.bFacts)+1])
	req := protocol.RecoveryUploadRequest{AccountID: e.account, InstallID: h.a.inst.InstallID, RecoveryID: h.ra.id, Entries: mine,
		Steps: protocol.AllRecoveryEndSteps}
	if aSecret != nil {
		req.Secrets = []protocol.Secret{*aSecret}
	}
	resp, err := e.svc.RecoveryUpload(context.Background(), req, h.ra.authorize)
	if err != nil {
		t.Fatal(err)
	}
	if st := statuses(resp); st["joined"] != len(mine) || len(st) != 1 {
		t.Fatalf("A's upload: %v", st)
	}
	if got := h.subscription(); got != "" {
		t.Fatalf("A's registration joined a podcast the archive does not create: %s", got)
	}
	e.fullDerivationAgrees(t, "after A's upload")
	return h
}

func (h *heldBackDay) subscription() string { return h.records()["podcast/"+h.p+"/subscription"] }

// pushAgain is B's phone, which lost its receipts, pushing its facts again
// (provisional receipts): the first creates the podcast A's registration
// waits for.
func (h *heldBackDay) pushAgain(t *testing.T) {
	t.Helper()
	h.clock += minute
	for _, r := range h.push(h.b, h.bFacts...) {
		if r.Status != "accepted" {
			t.Fatalf("B's push again: %+v", r)
		}
	}
}

func subscribeFacts(feed string, more ...string) func(e *env, b *device) []map[string]any {
	return func(e *env, b *device) []map[string]any {
		sub := e.fact(b, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": feed})
		out := []map[string]any{sub}
		p := contract.PodcastID(e.namespace, sub["op_id"].(string))
		g := contract.GenerationID(e.namespace, p, sub["op_id"].(string))
		for _, typ := range more {
			out = append(out, e.fact(b, typ, nil, podTarget(p, g), map[string]any{}))
		}
		return out
	}
}

// When B's phone pushes again what creates the podcast A's registration
// joined, the push derives the account: A's registration takes effect as
// in the whole archive's replay, at once (what a person sees on the
// subscriptions screen and in the feed's settings).
func TestPushCreatingAHeldBackRegistrationsPodcastDerivesTheAccount(t *testing.T) {
	const feed = "https://example.com/held"
	secret := protocol.Secret{ID: newID(), Username: "listener", Password: "example-password"}
	cases := []struct {
		name    string
		bFacts  func(e *env, b *device) []map[string]any
		payload map[string]any
		secret  *protocol.Secret
		restart bool
		check   func(t *testing.T, h *heldBackDay)
	}{
		{name: "preview, then subscribe", bFacts: func(e *env, b *device) []map[string]any {
			return []map[string]any{e.fact(b, "podcast.register_preview", nil, []any{}, map[string]any{"feed_url": feed})}
		}, check: func(t *testing.T, h *heldBackDay) {
			rec := h.records()
			if s := rec["podcast/"+h.p+"/subscription"]; !strings.Contains(s, `"state":"subscribed"`) {
				t.Errorf("subscription = %s; want subscribed", s)
			}
			if s := rec["podcast/"+h.p+"/policy"]; !strings.Contains(s, `"keep_updated":true`) {
				t.Errorf("policy = %s; want kept updated", s)
			}
		}},
		{name: "preview, then subscribe, after a restart", restart: true, bFacts: func(e *env, b *device) []map[string]any {
			return []map[string]any{e.fact(b, "podcast.register_preview", nil, []any{}, map[string]any{"feed_url": feed})}
		}, check: func(t *testing.T, h *heldBackDay) {
			if s := h.subscription(); !strings.Contains(s, `"state":"subscribed"`) {
				t.Errorf("subscription = %s; want subscribed", s)
			}
		}},
		{name: "archive, then subscribe", bFacts: subscribeFacts(feed, "podcast.archive"), check: func(t *testing.T, h *heldBackDay) {
			if s := h.subscription(); !strings.Contains(s, `"state":"subscribed"`) {
				t.Errorf("subscription = %s; want subscribed", s)
			}
		}},
		{name: "credentials", bFacts: subscribeFacts(feed), payload: map[string]any{"credentials_secret": secret.ID}, secret: &secret,
			check: func(t *testing.T, h *heldBackDay) {
				found := false
				for k := range h.records() {
					if strings.HasPrefix(k, "podcast/"+h.p+"/") && strings.HasSuffix(k, "credentials") {
						found = true
					}
				}
				if !found {
					t.Errorf("the feed's credentials record is missing: %v", h.records())
				}
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHeldBackDay(t, feed, tc.bFacts, tc.payload, tc.secret)
			if tc.restart {
				h.restart(t)
			}
			before := protocol.PushDerivations()
			h.pushAgain(t)
			tc.check(t, h)
			h.fullDerivationAgrees(t, "after B's push")
			if n := protocol.PushDerivations() - before; n != 1 {
				t.Fatalf("%d push derivations; want 1", n)
			}
		})
	}
}

// A registration joined anyway because its generation does not exist yet
// (B reopened the podcast on the lost day, A joined that generation and
// marked one of its episodes a favorite): when B's push opens the
// generation again, A's registration and its favorite take effect.
func TestPushOpeningAHeldBackGenerationRunsItsDependents(t *testing.T) {
	e := newEnv(t)
	a, b := e.device("A"), e.device("B")
	p, g0, _ := subscribeOne(t, e, b)
	e.clock += minute
	e.pushOK(t, b, e.fact(b, "podcast.unsubscribe", nil, podTarget(p, g0), map[string]any{}), "applied")
	backup := e.backup(t)
	atBackup := e.headSeq(t)
	e.clock += minute
	reopen := e.fact(b, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://example.com/feed",
		"observed": map[string]any{"podcast_id": p, "generation_id": g0, "state": "removed"}})
	e.pushOK(t, b, reopen, "applied")
	g1 := contract.GenerationID(e.namespace, p, reopen["op_id"].(string))
	e.clock += minute
	e.pushOK(t, a, e.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://example.com/feed"}), "applied")
	ref := e.episodeRef(p, g1, "one")
	e.clock += minute
	e.pushOK(t, a, e.lfact(a, "favorite.set", ref, map[string]any{"on": true}), "applied")
	lost := e.logCommits(t, atBackup)
	e.restore(t, backup)
	a, b = e.successor(t, a), e.successor(t, b)
	// A's commits, with the resolution that joined the reopened generation.
	ra, _ := e.startRecovery(t, a, nil)
	if st := statuses(ra.upload(t, entries(lost[1:]))); st["joined"] < 2 || len(st) != 1 {
		t.Fatalf("A's upload: %v", st)
	}
	favorite := "episode/" + ref["episode_id"].(string) + "/favorite"
	if e.records()[favorite] != "" {
		t.Fatalf("A's favorite took effect on a generation the archive does not open")
	}
	before := protocol.PushDerivations()
	e.clock += minute
	if r := e.push(b, reopen); r[0].Status != "accepted" {
		t.Fatalf("B's push again: %+v", r)
	}
	if !strings.Contains(e.records()[favorite], `"on":true`) {
		t.Errorf("A's favorite is missing after B's push: %q", e.records()[favorite])
	}
	e.fullDerivationAgrees(t, "after B's push")
	if n := protocol.PushDerivations() - before; n != 1 {
		t.Fatalf("%d push derivations; want 1", n)
	}
}

// A backup taken after such a push is settled: after its restore, a
// recovery of what followed it derives from the restored state, and agrees
// with the whole archive's replay.
func TestBackupAfterAnUnblockingPushIsSettled(t *testing.T) {
	h := newHeldBackDay(t, "https://example.com/held", func(e *env, b *device) []map[string]any {
		return []map[string]any{e.fact(b, "podcast.register_preview", nil, []any{}, map[string]any{"feed_url": "https://example.com/held"})}
	}, nil, nil)
	h.pushAgain(t)
	backup := h.backup(t)
	atBackup := h.headSeq(t)
	d := h.device("D")
	h.clock += minute
	h.pushOK(t, d, h.fact(d, "account.set_discovery_policy", nil, []any{map[string]any{"entity": "account", "id": h.account}},
		map[string]any{"new_episodes_action": "queue"}), "applied")
	lost := h.logCommits(t, atBackup)
	h.restore(t, backup)
	d = h.successor(t, d)
	all0, rewound0 := derivations(t)
	rd, _ := h.startRecovery(t, d, nil)
	if st := statuses(rd.upload(t, own(lost, d))); st["joined"] != 1 || len(st) != 1 {
		t.Fatalf("D's upload: %v", st)
	}
	if all, rewound := derivations(t); all-all0 != 1 || rewound-rewound0 != 1 {
		t.Fatalf("%d derivations, %d from the restored state; want 1 and 1", all-all0, rewound-rewound0)
	}
	h.fullDerivationAgrees(t, "after D's upload")
	if s := h.subscription(); !strings.Contains(s, `"state":"subscribed"`) {
		t.Fatalf("subscription = %s; want subscribed", s)
	}
}

// Routine pushes derive nothing and read nothing for it: neither on an
// account whose recoveries finished nor on one with an entry held back
// that the push does not create (a listening fact, a new subscription).
func TestRoutinePushesDeriveNothing(t *testing.T) {
	for _, held := range []bool{false, true} {
		t.Run(map[bool]string{false: "finished recovery", true: "an entry held back"}[held], func(t *testing.T) {
			h := newHeldBackDay(t, "https://example.com/held", subscribeFacts("https://example.com/held"), nil, nil)
			if !held {
				h.pushAgain(t)
				h.ra.finish(t, true)
			}
			p, g, _ := subscribeOne(t, h.env, h.a) // a podcast of its own
			ref := h.episodeRef(p, g, "one")
			derived, computed := protocol.PushDerivations(), storage.HeldBackComputations()
			for i := 0; i < 3; i++ {
				h.clock += minute
				h.pushOK(t, h.a, h.lfact(h.a, "favorite.set", ref, map[string]any{"on": i%2 == 0}), "applied")
			}
			d := h.device("D")
			h.clock += minute
			h.pushOK(t, d, h.fact(d, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://example.com/new"}), "applied")
			if n := protocol.PushDerivations() - derived; n != 0 {
				t.Errorf("%d push derivations; want 0", n)
			}
			if n := storage.HeldBackComputations() - computed; n != 0 {
				t.Errorf("%d reads of the held-back index; want 0", n)
			}
		})
	}
}

// On an account large enough to derive in a staging copy, the push runs
// there with its derivation, and both are published together; the request
// is answered within the push wait (server_busy while the work goes on), and
// its retry gets its receipts back as duplicates.
func TestUnblockingPushOnALargeAccountIsStaged(t *testing.T) {
	const feed = "https://example.com/held"
	h := newHeldBackDay(t, feed, func(e *env, b *device) []map[string]any {
		return []map[string]any{e.fact(b, "podcast.register_preview", nil, []any{}, map[string]any{"feed_url": feed})}
	}, nil, nil)
	h.svc.StagingThreshold = 1
	const wait = 300 * time.Millisecond
	h.svc.SetPushWaitForTest(wait, nil)
	hold, entered := make(chan struct{}), make(chan struct{}, 4)
	h.svc.SetPushBeforeCommitForTest(func() error {
		entered <- struct{}{}
		<-hold
		return nil
	})
	parsed, err := protocol.ParseFact(h.bFacts[0])
	if err != nil {
		t.Fatal(err)
	}
	inst := h.b.inst
	req := protocol.PushRequest{AccountID: h.account, Cursor: h.head(), InstallID: inst.InstallID, AckedInstallSeq: h.b.seq,
		Operations: []protocol.PushOp{{InstallSeq: h.b.seq + 1, Fact: parsed}}}
	authorize := func(tx *storage.WriteTx) (*storage.Installation, error) {
		i, err := tx.Account(h.account).Installation(inst.InstallID)
		return &i, err
	}
	before := protocol.PushDerivations()
	head := h.headSeq(t)
	started := time.Now()
	_, err = h.svc.PushAnswered(context.Background(), req, authorize)
	var pe *protocol.Error
	if !errors.As(err, &pe) || pe.Code != "server_busy" {
		t.Fatalf("the push: %v; want server_busy while the staged derivation runs", err)
	}
	if took := time.Since(started); took > wait+2*time.Second {
		t.Fatalf("answered after %v", took)
	}
	select {
	case <-entered: // the staged push holds its copy, not the server's writer
	case <-time.After(time.Minute):
		t.Fatal("the staged push did not run")
	}
	if h.headSeq(t) != head {
		t.Fatal("something was published before the staged push")
	}
	close(hold)
	h.svc.WaitPushes()
	h.svc.SetPushBeforeCommitForTest(nil)
	if s := h.subscription(); !strings.Contains(s, `"state":"subscribed"`) {
		t.Errorf("subscription = %s; want subscribed", s)
	}
	h.fullDerivationAgrees(t, "after the staged push")
	if n := protocol.PushDerivations() - before; n != 1 {
		t.Fatalf("%d push derivations; want 1", n)
	}
	req.Cursor = h.head()
	resp, err := h.svc.Push(context.Background(), req, authorize)
	if err != nil || resp.Results[0].Status != "duplicate" {
		t.Fatalf("the retry: %+v %v", resp, err)
	}
	h.b.seq++
}

// setCapabilities changes what a device declares (in the store and for its
// successors).
func (e *env) setCapabilities(t *testing.T, d *device, caps string) {
	t.Helper()
	d.inst.Capabilities = caps
	if err := e.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		return tx.Account(e.account).UpdateInstallationDevice(d.inst.InstallID, d.inst.Name, d.inst.AppVersion, caps)
	}); err != nil {
		t.Fatal(err)
	}
}

// factEntries returns the upload entries of one fact in commits.
func factEntries(commits []replicaCommit, opID string) []protocol.RecoveryEntry {
	var out []protocol.RecoveryEntry
	for _, c := range commits {
		for _, x := range c.entries {
			if x.Fact != nil && x.Fact.OpID == opID {
				out = append(out, x)
			}
		}
	}
	return out
}

// A fact rejected on the day a backup lacks (its device did not declare
// favorites) depends on another device's fact, rejected too; on a second
// timeline, lost as well, both were admitted. A recovery of the dependent
// fact's two receipts without its dependency promotes it to a node without
// effects that waits for that dependency: the restored state of a backup
// taken then is not settled, so a recovery after its base derives the
// whole archive; and the dependency's push, when it comes, derives the
// account, so the promoted fact gets its edge as in the whole archive's
// replay.
func TestPromotedFactWaitingForItsDependency(t *testing.T) {
	l := newListenEnv(t)
	x, y, c := l.device("X"), l.device("Y"), l.device("C")
	const without, with = `["history","inbox","queue","statistics"]`, `["favorites","history","inbox","queue","statistics"]`
	l.setCapabilities(t, x, without)
	l.setCapabilities(t, y, without)
	backup := l.backup(t)
	atBackup := l.headSeq(t)
	l.clock += minute
	dep := l.lfact(x, "favorite.set", l.ref, map[string]any{"on": true})
	l.pushOK(t, x, dep, "rejected/capability_not_declared")
	l.clock += minute
	promoted := l.lfact(y, "favorite.set", l.ref, map[string]any{"on": false}, dep["op_id"].(string))
	l.pushOK(t, y, promoted, "rejected/capability_not_declared")
	l.clock += minute
	l.pushOK(t, c, l.fact(c, "account.set_discovery_policy", nil, []any{map[string]any{"entity": "account", "id": l.account}},
		map[string]any{"new_episodes_action": "inbox"}), "applied")
	first := l.logCommits(t, atBackup)
	l.restore(t, backup)
	x, y, c = l.successor(t, x), l.successor(t, y), l.successor(t, c)
	l.setCapabilities(t, x, with)
	l.setCapabilities(t, y, with)
	atRestore := l.headSeq(t)
	l.clock += minute
	l.pushOK(t, x, dep, "applied")
	l.pushOK(t, y, promoted, "applied")
	second := l.logCommits(t, atRestore)
	l.restore(t, backup) // the second timeline is lost too
	x, y, c = l.successor(t, x), l.successor(t, y), l.successor(t, c)
	ry, _ := l.startRecovery(t, y, nil)
	op := promoted["op_id"].(string)
	if st := statuses(ry.upload(t, append(factEntries(first, op), factEntries(second, op)...))); st["joined"] != 1 || st["known"] != 1 {
		t.Fatalf("Y's upload: %v", st)
	}
	l.fullDerivationAgrees(t, "after Y's upload")
	l.restore(t, l.backup(t))
	x, c = l.successor(t, x), l.successor(t, c)
	all0, rewound0 := derivations(t)
	rc, _ := l.startRecovery(t, c, nil)
	if st := statuses(rc.upload(t, own(first, c))); st["joined"] != 1 || len(st) != 1 {
		t.Fatalf("C's upload: %v", st)
	}
	if all, rewound := derivations(t); all-all0 != 1 || rewound-rewound0 != 0 {
		t.Fatalf("%d derivations, %d from the restored state; want 1 and 0", all-all0, rewound-rewound0)
	}
	l.fullDerivationAgrees(t, "after C's upload")
	before := protocol.PushDerivations()
	l.clock += minute
	l.pushOK(t, x, dep, "applied")
	l.fullDerivationAgrees(t, "after the dependency's push")
	if n := protocol.PushDerivations() - before; n != 1 {
		t.Fatalf("%d push derivations; want 1", n)
	}
}

// A registration recovered without its resolution and without the end
// steps (a direct caller's request) is in a second backup; the resolution
// the server made for it afterwards, lost with that timeline, is uploaded
// after the restore: it sorts after the restored state's base, but it
// changes what the registration, before the base, does. The account is
// derived from its whole archive and has the podcast.
func TestRecoveredResolutionOfARegistrationBeforeTheBaseUsesTheArchive(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	a, w := e.device("A"), e.device("W")
	backup := e.backup(t)
	atBackup := e.headSeq(t)
	e.clock += minute
	sub := e.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://example.com/unresolved"})
	e.pushOK(t, a, sub, "applied")
	lost := e.logCommits(t, atBackup)
	e.restore(t, backup)
	a, w = e.successor(t, a), e.successor(t, w)
	r, _ := e.startRecovery(t, a, nil)
	resp, err := e.svc.RecoveryUpload(ctx, protocol.RecoveryUploadRequest{AccountID: e.account, InstallID: a.inst.InstallID, RecoveryID: r.id,
		Entries: own(lost, a)}, r.authorize)
	if err != nil {
		t.Fatal(err)
	}
	if st := statuses(resp); st["joined"] != 1 {
		t.Fatalf("the registration: %v", st)
	}
	second := e.backup(t)
	atSecond := e.headSeq(t)
	e.clock += minute
	if err := e.svc.RecoveryEnd(ctx, e.account, protocol.AllRecoveryEndSteps); err != nil {
		t.Fatal(err)
	}
	resolved := e.logCommits(t, atSecond)
	if len(resolved) != 1 {
		t.Fatalf("%d commits resolving the registration", len(resolved))
	}
	e.restore(t, second)
	w = e.successor(t, w)
	all0, rewound0 := derivations(t)
	rw, _ := e.startRecovery(t, w, nil)
	if st := statuses(rw.upload(t, entries(resolved))); st["joined"] == 0 || len(st) != 1 {
		t.Fatalf("W's upload: %v", st)
	}
	if all, rewound := derivations(t); all-all0 != 1 || rewound-rewound0 != 0 {
		t.Fatalf("%d derivations, %d from the restored state; want 1 and 0", all-all0, rewound-rewound0)
	}
	e.fullDerivationAgrees(t, "after W's upload")
	p := contract.PodcastID(e.namespace, sub["op_id"].(string))
	if s := e.records()["podcast/"+p+"/subscription"]; !strings.Contains(s, `"state":"subscribed"`) {
		t.Fatalf("subscription = %q; want subscribed", s)
	}
}

// A registration that reopened a podcast (its resolution "opened") is
// recovered before the registration that created the podcast: it is joined
// without the podcast, and the upload commits; once the creation is
// recovered, it opens its generation.
func TestRecoveryOfAnOpeningBeforeItsPodcastsCreation(t *testing.T) {
	e := newEnv(t)
	a, b := e.device("A"), e.device("B")
	backup := e.backup(t)
	atBackup := e.headSeq(t)
	const feed = "https://example.com/reopened"
	e.clock += minute
	sub := e.fact(b, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": feed})
	e.pushOK(t, b, sub, "applied")
	p := contract.PodcastID(e.namespace, sub["op_id"].(string))
	g0 := contract.GenerationID(e.namespace, p, sub["op_id"].(string))
	e.clock += minute
	e.pushOK(t, b, e.fact(b, "podcast.unsubscribe", nil, podTarget(p, g0), map[string]any{}), "applied")
	e.clock += minute
	reopen := e.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": feed,
		"observed": map[string]any{"podcast_id": p, "generation_id": g0, "state": "removed"}})
	e.pushOK(t, a, reopen, "applied")
	g1 := contract.GenerationID(e.namespace, p, reopen["op_id"].(string))
	lost := e.logCommits(t, atBackup)
	if len(lost) != 3 {
		t.Fatalf("%d lost commits", len(lost))
	}
	e.restore(t, backup)
	a, b = e.successor(t, a), e.successor(t, b)
	ra, _ := e.startRecovery(t, a, nil)
	if st := statuses(ra.upload(t, entries(lost[2:]))); st["joined"] == 0 || len(st) != 1 {
		t.Fatalf("A's upload: %v", st)
	}
	e.fullDerivationAgrees(t, "after A's upload")
	rb, _ := e.startRecovery(t, b, nil)
	if st := statuses(rb.upload(t, entries(lost[:2]))); st["joined"] == 0 || len(st) != 1 {
		t.Fatalf("B's upload: %v", st)
	}
	e.fullDerivationAgrees(t, "after B's upload")
	if s := e.records()["podcast/"+p+"/subscription"]; !strings.Contains(s, g1) || !strings.Contains(s, `"state":"subscribed"`) {
		t.Fatalf("subscription = %q; want subscribed on the reopened generation", s)
	}
}
