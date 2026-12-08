package ops

import (
	"context"
	"strings"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// A server decision of a day the backup lacks names a podcast that the
// recovered archive does not create yet: B's phone recovers its registration
// without the resolution that created the podcast, and the restored server's
// own podcast for the same feed (A subscribed again after the restore)
// resolves it. D, signed in after B's registration, uploads the server's
// commits it pulled. Such a decision applies nothing, as every replay of that
// archive does, and the upload commits; once a device that pulled the whole
// day uploads the resolution, the account is derived over the decision and
// it takes effect.

const missingFeed = "https://example.com/feed"

type missingPodcastDay struct {
	*env
	b, d, w *device
	lost    []replicaCommit // the day
	dHolds  []replicaCommit // what D pulled: the day after B's registration
	pb, gb  string          // the podcast and generation B's registration created
}

// fetchOf applies a server fetch of a podcast, capturing its refresh state
// first as the scheduler does.
func (e *env) fetchOf(t *testing.T, x ServerFetch) {
	t.Helper()
	x.Namespace, x.FetchTime = e.namespace, e.clock
	if x.RefreshID == "" {
		x.RefreshID = newID()
	}
	if err := e.svc.ServerCommit(context.Background(), e.account, func(ctx *protocol.ApplyContext) error {
		rc, err := CaptureRefresh(ctx, x.PodcastID)
		x.RefreshBy, x.Bases = rc.RefreshBy, rc.Bases
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.svc.ServerCommit(context.Background(), e.account, func(ctx *protocol.ApplyContext) error { return ApplyServerFetch(ctx, x) }); err != nil {
		t.Fatal(err)
	}
}

// newMissingPodcastDay runs the day (B's registration, then day's server
// work), the restore, A's subscription again and B's recovery.
func newMissingPodcastDay(t *testing.T, day func(m *missingPodcastDay)) *missingPodcastDay {
	t.Helper()
	e := newEnv(t)
	m := &missingPodcastDay{env: e, b: e.device("B"), d: e.device("D"), w: e.device("W")}
	a := e.device("A")
	backup := e.backup(t)
	atBackup := e.headSeq(t)
	e.clock += minute
	sub := e.fact(m.b, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": missingFeed})
	e.pushOK(t, m.b, sub, "applied")
	m.pb = contract.PodcastID(e.namespace, sub["op_id"].(string))
	m.gb = contract.GenerationID(e.namespace, m.pb, sub["op_id"].(string))
	atD := e.headSeq(t)
	day(m)
	m.lost, m.dHolds = e.logCommits(t, atBackup), e.logCommits(t, atD)
	e.restore(t, backup)
	a, m.b, m.d, m.w = e.successor(t, a), e.successor(t, m.b), e.successor(t, m.d), e.successor(t, m.w)
	e.clock += minute
	e.pushOK(t, a, e.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": missingFeed}), "applied")
	rb, _ := e.startRecovery(t, m.b, nil)
	if st := statuses(rb.upload(t, own(m.lost, m.b))); st["joined"] != 1 || len(st) != 1 {
		t.Fatalf("B's upload: %v", st)
	}
	if exists := m.podcastExists(t, m.pb); exists {
		t.Fatal("B's registration created its podcast without its resolution")
	}
	return m
}

func (m *missingPodcastDay) podcastExists(t *testing.T, p string) bool {
	t.Helper()
	exists := false
	if err := m.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		var err error
		exists, err = tx.Account(m.account).PodcastExists(p)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return exists
}

// recordWith reports whether a record whose key has the prefix holds want.
func (m *missingPodcastDay) recordWith(prefix, want string) bool {
	for k, v := range m.records() {
		if strings.HasPrefix(k, prefix) && strings.Contains(v, want) {
			return true
		}
	}
	return false
}

// recover uploads what D holds (it commits, and every entry joins), then what
// W holds (the whole day): the resolution that created B's podcast.
func (m *missingPodcastDay) recover(t *testing.T, before, after func(t *testing.T)) {
	t.Helper()
	rd, _ := m.startRecovery(t, m.d, nil)
	resp, err := m.svc.RecoveryUpload(context.Background(), protocol.RecoveryUploadRequest{AccountID: m.account, InstallID: m.d.inst.InstallID,
		RecoveryID: rd.id, Entries: entries(m.dHolds), Steps: protocol.AllRecoveryEndSteps}, rd.authorize)
	if err != nil {
		t.Fatalf("D's upload: %v", err)
	}
	if st := statuses(resp); st["joined"] != len(resp.Results) {
		t.Fatalf("D's upload: %v", st)
	}
	m.fullDerivationAgrees(t, "after D's upload")
	if m.podcastExists(t, m.pb) {
		t.Fatal("B's podcast exists before its resolution is recovered")
	}
	before(t)
	rw, _ := m.startRecovery(t, m.w, nil)
	if st := statuses(rw.upload(t, entries(m.lost))); st["joined"] == 0 {
		t.Fatalf("W's upload: %v", st)
	}
	m.fullDerivationAgrees(t, "after W's upload")
	if !m.podcastExists(t, m.pb) {
		t.Fatal("B's podcast is missing after its resolution is recovered")
	}
	after(t)
}

// A re-parse of B's podcast (catalog.refresh with outcome re-parse).
func TestRecoveredReparseOfAPodcastNotCreatedYet(t *testing.T) {
	m := newMissingPodcastDay(t, func(m *missingPodcastDay) {
		m.clock += minute
		m.fetchOf(t, ServerFetch{PodcastID: m.pb, GenerationID: m.gb,
			Feed: idFeed(t, m.clock, idItem{"one", "First title", "https://cdn.example.com/one.mp3", m.clock - day})})
		m.clock += minute
		m.fetchOf(t, ServerFetch{PodcastID: m.pb, Reparse: true,
			Feed: idFeed(t, m.clock, idItem{"one", "Reparsed title", "https://cdn.example.com/one.mp3", m.clock - day})})
	})
	m.recover(t, func(t *testing.T) {
		if m.recordWith("episode/", "Reparsed title") {
			t.Fatal("the re-parse took effect without its podcast")
		}
	}, func(t *testing.T) {
		if !m.recordWith("episode/", "Reparsed title") {
			t.Fatalf("the re-parse did not take effect: %v", m.records())
		}
	})
}

// A permanent redirect of B's feed to an unclaimed URL (podcast.moved).
func TestRecoveredMoveOfAPodcastNotCreatedYet(t *testing.T) {
	const alias = "https://alias.example.com/feed"
	m := newMissingPodcastDay(t, func(m *missingPodcastDay) {
		m.clock += minute
		m.fetchOf(t, ServerFetch{PodcastID: m.pb, GenerationID: m.gb, Aliases: []string{alias},
			Feed: idFeed(t, m.clock, idItem{"one", "One", "https://cdn.example.com/one.mp3", m.clock - day})})
	})
	m.recover(t, func(t *testing.T) {
		if m.recordWith("podcast/", "alias.example.com") {
			t.Fatal("the move took effect without its podcast")
		}
	}, func(t *testing.T) {
		if !m.recordWith("podcast/", "alias.example.com") {
			t.Fatalf("the move did not take effect: %v", m.records())
		}
	})
}

// C subscribed a mirror of the feed on the lost day, and the mirror then
// redirected to B's feed: C's podcast merged into B's (podcast.merge, B's
// the survivor), with the occurrence mappings the joining evidence made on
// B's podcast (episode.occurrence_mapping).
func TestRecoveredMergeIntoAPodcastNotCreatedYet(t *testing.T) {
	var pc string
	m := newMissingPodcastDay(t, func(m *missingPodcastDay) {
		c := m.device("C")
		m.clock += minute
		// B's feed reuses one enclosure for a GUID's releases a month apart.
		d1, d2 := m.clock-40*day, m.clock-day
		for _, d := range []int64{d1, d2} {
			m.fetchOf(t, ServerFetch{PodcastID: m.pb, GenerationID: m.gb,
				Feed: idFeed(t, m.clock, idItem{"ep", "Episode", "https://cdn.example.com/latest.mp3", d})})
			m.clock += minute
		}
		sub := m.fact(c, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://mirror.example.com/feed"})
		m.pushOK(t, c, sub, "applied")
		pc = contract.PodcastID(m.namespace, sub["op_id"].(string))
		gc := contract.GenerationID(m.namespace, pc, sub["op_id"].(string))
		// The mirror's evidence: the first release with another enclosure,
		// which the merge's joining evidence disputes.
		ep := idItem{"ep", "Episode", "https://mirror.example.com/latest.mp3", d1}
		m.clock += minute
		m.fetchOf(t, ServerFetch{PodcastID: pc, GenerationID: gc, Feed: idFeed(t, m.clock, ep)})
		m.clock += minute
		m.fetchOf(t, ServerFetch{PodcastID: pc, GenerationID: gc, Aliases: []string{missingFeed}, Feed: idFeed(t, m.clock, ep)})
		if s := m.records()["podcast/"+pc+"/subscription"]; !strings.Contains(s, `"state":"merged"`) {
			t.Fatalf("the mirror did not merge into B's podcast: %s", s)
		}
	})
	types := map[string]bool{}
	for _, x := range entries(m.dHolds) {
		if x.Decision != nil {
			types[x.Decision["decision_type"].(string)] = true
		}
	}
	if !types["podcast.merge"] || !types["episode.occurrence_mapping"] {
		t.Fatalf("the day's decisions: %v", types)
	}
	m.recover(t, func(t *testing.T) {
		if s := m.records()["podcast/"+pc+"/subscription"]; strings.Contains(s, `"state":"merged"`) {
			t.Fatalf("the merge took effect without its survivor: %s", s)
		}
	}, func(t *testing.T) {
		if s := m.records()["podcast/"+pc+"/subscription"]; !strings.Contains(s, `"state":"merged"`) {
			t.Fatalf("the merge did not take effect: %s", s)
		}
	})
}
