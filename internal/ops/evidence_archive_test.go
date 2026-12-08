package ops

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/feed"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
)

// PROTOCOL §9.7 and §6.11: the identity evidence a server fetch records is in
// the archive, so a rebuild or a recovery derives the same disputed
// enclosures. The case: a feed holds one GUID on two items with different
// enclosures within a release, and one of those enclosures is another
// GUID's too, so it is disputed.

const (
	sharedA = "https://cdn.example.com/a.mp3"
	sharedB = "https://cdn.example.com/b.mp3"
	sharedC = "https://cdn.example.com/c.mp3"
)

const disputedB = `"disputed_enclosures":["` + sharedB + `"]`

// rulesOf is a podcast's published identity_rules ("" for none).
func (e *env) rulesOf(p string) string { return e.records()["podcast/"+p+"/identity_rules"] }

// rebuildKeepsEvidence rebuilds the account and requires that nothing
// published changes and that the evidence is derived again exactly.
func (e *env) rebuildKeepsEvidence(t *testing.T, p string) {
	t.Helper()
	rules := e.rulesOf(p)
	if !strings.Contains(rules, disputedB) {
		t.Fatalf("the shared enclosure is not disputed before the rebuild: %s", rules)
	}
	e.rebuildChangesNothing(t)
	if got := e.rulesOf(p); got != rules {
		t.Errorf("identity_rules after the rebuild:\n  %s\nwant\n  %s", got, rules)
	}
}

// rebuildChangesNothing rebuilds the account and requires that nothing
// published changes and that the evidence is derived again exactly.
func (e *env) rebuildChangesNothing(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	before, err := e.svc.Store.DerivedState(ctx, e.account)
	if err != nil {
		t.Fatal(err)
	}
	report, err := e.svc.Rebuild(ctx, e.account)
	if err != nil {
		t.Fatalf("rebuild: %v\n%s", err, describeRebuild(report))
	}
	if report.Committed || len(report.Changed) > 0 {
		t.Errorf("the rebuild changed published records:\n%s", describeRebuild(report))
	}
	after, err := e.svc.Store.DerivedState(ctx, e.account)
	if err != nil {
		t.Fatal(err)
	}
	if b, a := before["identity_occurrences"], after["identity_occurrences"]; !slices.Equal(b, a) {
		t.Errorf("the rebuild derived other evidence: %d rows before, %d after", len(b), len(a))
	}
}

// sharedImport is an imported podcast whose backup holds the case: g on a
// and b a day apart (one release, one episode) and h on b.
func sharedImport(now int64) ImportPodcast {
	t0 := now - 10*day
	return importPodcast(now, importItem{guid: "g", enclosure: sharedA, pub: t0}, importItem{guid: "g", enclosure: sharedB, pub: t0 + day},
		importItem{guid: "h", enclosure: sharedB, pub: t0 + 2*day})
}

// An import of the case: the rebuild keeps the disputed enclosure.
func TestImportedSharedEnclosureSurvivesRebuild(t *testing.T) {
	e := newEnv(t)
	p := e.applyImport(t, sharedImport(e.clock))
	if p.Episodes != 2 || len(p.Merged) != 1 {
		t.Fatalf("the import made %d episodes, merged %v", p.Episodes, p.Merged)
	}
	e.rebuildKeepsEvidence(t, p.PodcastID)
}

// A fetch after an import brings the case: the rebuild keeps the disputed
// enclosure.
func TestFetchedSharedEnclosureSurvivesRebuild(t *testing.T) {
	e := newEnv(t)
	t0 := e.clock - 10*day
	p := e.applyImport(t, importPodcast(e.clock, importItem{guid: "g", enclosure: sharedA, pub: t0},
		importItem{guid: "k", enclosure: sharedC, pub: t0 + 3*day}))
	e.fetchImported(t, p, idItem{"g", "g", sharedA, t0}, idItem{"g", "g", sharedB, t0 + day},
		idItem{"h", "h", sharedB, t0 + 2*day}, idItem{"k", "k", sharedC, t0 + 3*day})
	e.rebuildKeepsEvidence(t, p.PodcastID)
}

// A fetch whose only change is a repeated item's new enclosure: the fetch
// writes nothing else, and the rebuild still derives the dispute.
func TestRepeatedItemAloneSurvivesRebuild(t *testing.T) {
	c := newCatalogEnv(t)
	t0 := c.clock - 10*day
	c.serverFetch(t, idFeed(t, c.clock, idItem{"g", "g", sharedA, t0}, idItem{"h", "h", sharedB, t0 + 2*day}), "")
	if rules := c.rulesOf(c.p); rules != "" {
		t.Fatalf("identity_rules before the repeated item: %s", rules)
	}
	c.clock += minute
	c.serverFetch(t, idFeed(t, c.clock, idItem{"g", "g", sharedA, t0}, idItem{"g", "g", sharedB, t0 + day},
		idItem{"h", "h", sharedB, t0 + 2*day}), "")
	c.rebuildKeepsEvidence(t, c.p)
}

// Recovery after a restore to a backup taken before the case: what a device
// holds of the lost commits restores the disputed enclosure, from an import
// and from a fetch alike.
func TestSharedEnclosureSurvivesRecovery(t *testing.T) {
	for _, via := range []string{"import", "fetch"} {
		t.Run(via, func(t *testing.T) {
			c := newCatalogEnv(t)
			d := c.device("D")
			t0 := c.clock - 10*day
			c.serverFetch(t, idFeed(t, c.clock, idItem{"g", "g", sharedA, t0}, idItem{"h", "h", sharedB, t0 + 2*day}), "")
			backup := c.backup(t)
			atBackup := c.headSeq(t)
			c.clock += minute
			p := c.p
			if via == "import" {
				x := sharedImport(c.clock)
				x.URL = "https://other.example.com/feed"
				p = c.applyImport(t, x).PodcastID
			} else {
				c.serverFetch(t, idFeed(t, c.clock, idItem{"g", "g", sharedA, t0}, idItem{"g", "g", sharedB, t0 + day},
					idItem{"h", "h", sharedB, t0 + 2*day}), "")
			}
			want := c.records()
			if !strings.Contains(want["podcast/"+p+"/identity_rules"], disputedB) {
				t.Fatalf("the shared enclosure is not disputed: %s", want["podcast/"+p+"/identity_rules"])
			}
			lost := c.logCommits(t, atBackup)
			c.restore(t, backup)
			r, _ := c.startRecovery(t, c.successor(t, d), nil)
			if st := statuses(r.upload(t, entries(lost))); st["joined"] == 0 || len(st) != 1 {
				t.Fatalf("the upload: %v", st)
			}
			sameRecords(t, want, c.records())
		})
	}
}

// An archive whose import fetch part does not list the evidence of a
// repeated row: the import's grouped rows are that evidence, so the rebuild
// still derives the dispute the import published.
func TestImportRowsAreEvidenceInAnArchiveWithoutTheList(t *testing.T) {
	e := newEnv(t)
	p := e.applyImport(t, sharedImport(e.clock))
	if n := e.dropListedEvidence(t); n != 1 {
		t.Fatalf("%d fetch parts listed evidence, want 1", n)
	}
	e.rebuildKeepsEvidence(t, p.PodcastID)
}

// dropListedEvidence removes the evidence list from every archived
// catalog.refresh part, as an archive written without it holds them, and
// returns how many parts had one.
func (e *env) dropListedEvidence(t *testing.T) int {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(e.svc.Store.Dir(), "nottennapod.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT decision_id, decision FROM decisions WHERE account_id = ? AND decision_type = 'catalog.refresh'`, e.account)
	if err != nil {
		t.Fatal(err)
	}
	changed := map[string][]byte{}
	for rows.Next() {
		var id string
		var raw []byte
		if err := rows.Scan(&id, &raw); err != nil {
			t.Fatal(err)
		}
		v, err := contract.DecodeJSON(raw)
		if err != nil {
			t.Fatal(err)
		}
		result := v.(map[string]any)["result"].(map[string]any)
		if _, ok := result["evidence"]; !ok {
			continue
		}
		delete(result, "evidence")
		b, err := contract.Canonical(v)
		if err != nil {
			t.Fatal(err)
		}
		changed[id] = b
	}
	rows.Close()
	for id, b := range changed {
		if _, err := db.Exec(`UPDATE decisions SET decision = ? WHERE account_id = ? AND decision_id = ?`, b, e.account, id); err != nil {
			t.Fatal(err)
		}
	}
	return len(changed)
}

// mirrorMergeEnv is a podcast and a second one at a mirror URL, both fetched;
// merge applies the mirror's permanent redirect to the original's URL, which
// merges the mirror (created later) into the original.
func mirrorMergeEnv(t *testing.T) (c *catalogEnv, a *device, p2, g2 string, merge func()) {
	c = newCatalogEnv(t)
	a = c.device("A")
	ep := idItem{"ep", "Episode", "https://cdn.example.com/ep.mp3", c.clock - day}
	c.serverFetch(t, idFeed(t, c.clock, ep), "")
	c.clock += minute
	sub := c.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://mirror.example.com/feed"})
	c.pushOK(t, a, sub, "applied")
	p2 = contract.PodcastID(c.namespace, sub["op_id"].(string))
	g2 = contract.GenerationID(c.namespace, p2, sub["op_id"].(string))
	c.fetchFor(t, p2, g2, idFeed(t, c.clock, ep))
	merge = func() {
		c.clock += minute
		c.fetchFor(t, p2, g2, idFeed(t, c.clock, ep), "https://example.com/feed")
		if got := c.records()["podcast/"+p2+"/subscription"]; !strings.Contains(got, `"merged"`) {
			t.Fatalf("the mirror is not merged: %s", got)
		}
	}
	return c, a, p2, g2, merge
}

// sharedFeed is the mirror's feed with the case.
func sharedFeed(t *testing.T, c *catalogEnv) *feed.Feed {
	t0 := c.clock - 10*day
	return idFeed(t, c.clock, idItem{"ep", "Episode", "https://cdn.example.com/ep.mp3", c.clock - day},
		idItem{"g", "g", sharedA, t0}, idItem{"g", "g", sharedB, t0 + day}, idItem{"h", "h", sharedB, t0 + 2*day})
}

// A restore loses a podcast merge; the restored server fetches the
// merged-away podcast, finding the case, before a device recovers the merge.
// The recovered merge ranks first, so the fetch's evidence is the survivor's,
// as the reference derives it: the survivor's rules keep the dispute, and a
// rebuild derives the same.
func TestRecoveredMergeBeforeProvisionalFetchEvidence(t *testing.T) {
	c, a, p2, g2, merge := mirrorMergeEnv(t)
	backup := c.backup(t)
	atBackup := c.headSeq(t)
	merge()
	lost := c.logCommits(t, atBackup)
	c.restore(t, backup)
	c.clock += minute
	c.fetchFor(t, p2, g2, sharedFeed(t, c))
	if rules := c.rulesOf(p2); !strings.Contains(rules, disputedB) {
		t.Fatalf("the provisional fetch did not dispute the shared enclosure: %s", rules)
	}
	r, _ := c.startRecovery(t, c.successor(t, a), nil)
	if st := statuses(r.upload(t, entries(lost))); st["joined"] == 0 {
		t.Fatalf("the upload: %v", st)
	}
	if got := c.records()["podcast/"+p2+"/subscription"]; !strings.Contains(got, `"merged"`) {
		t.Fatalf("the recovered merge: %s", got)
	}
	c.rebuildKeepsEvidence(t, c.p)
}

// A fetch of a podcast that a merge took away while the fetch ran writes
// nothing: the merged-away podcast is fetched as its survivor, and only the
// survivor records evidence (as the reference, which never fetches a
// merged-away podcast), so a rebuild derives the same.
func TestAFetchOfAMergedAwayPodcastWritesNothing(t *testing.T) {
	c, _, p2, g2, merge := mirrorMergeEnv(t)
	merge()
	want, head := c.records(), c.head(t)
	c.clock += minute
	c.fetchFor(t, p2, g2, sharedFeed(t, c))
	if got := c.head(t); got != head {
		t.Errorf("the fetch of the merged-away podcast wrote commits %d..%d", head+1, got)
	}
	sameRecords(t, want, c.records())
}

// A feed repeating one GUID on thousands of items with long enclosure URLs,
// beside hundreds of items a device observed first: the evidence no record
// carries and the items the server's history newly sees are listed in parts
// of at most refreshPartSize each, so no part outgrows a recovery upload or a
// page, and a rebuild and a recovery derive the same.
func TestListedEvidenceAndSeenAreChunked(t *testing.T) {
	const observed, repeated = 450, 2000
	titles := make([]string, observed)
	for i := range titles {
		titles[i] = fmt.Sprintf("S%03d", i)
	}
	c := newCatalogEnv(t, titles...)
	a := c.device("A")
	pubs := map[string]int64{}
	for i, title := range titles {
		pubs[title] = c.clock - day - int64(i)*minute
	}
	c.pushOK(t, a, c.observe(a, pubs, titles...), "applied")
	backup := c.backup(t)
	atBackup := c.headSeq(t)
	c.clock += minute
	var items []ServerItem
	for _, title := range titles {
		fields := fullItem(map[string]any{"title": title, "pub_date": pubs[title],
			"media": map[string]any{"url": "https://cdn.example.com/" + title + ".mp3", "size": "1000", "mime_type": "audio/mpeg", "duration": int64(0)}})
		items = append(items, ServerItem{Occurrence: maps.Clone(c.refs[title]["occurrence"].(map[string]any)), Fields: fields})
	}
	// Signed CDN URLs: each repeated item's enclosure is long and its own.
	signature := strings.Repeat("0123456789abcdef", 25)
	for i := range repeated {
		u := fmt.Sprintf("https://cdn.example.com/rep.mp3?n=%d&sig=%s", i, signature)
		items = append(items, ServerItem{Occurrence: map[string]any{"guid": "rep", "k": contract.KindRSSGUID, "v": "rep", "title": "Repeated"},
			Fields: fullItem(map[string]any{"title": "Repeated", "pub_date": nil,
				"media": map[string]any{"url": u, "size": "1000", "mime_type": "audio/mpeg", "duration": int64(0)}})})
	}
	refresh := newID()
	c.apply(t, ServerFetch{RefreshID: refresh, FetchTime: c.clock, FeedFields: chunkFeedFields(), Items: items,
		Status: map[string]any{"last_attempt": c.clock, "last_success": c.clock, "error": nil, "next_attempt": nil}})
	listed, seen, total := 0, 0, 0
	for _, d := range c.decisionsOf(t, "catalog.refresh") {
		if !strings.HasPrefix(d["subject"].(string), "refresh:"+c.p+":"+refresh+":") {
			continue
		}
		b, err := contract.Canonical(d)
		if err != nil {
			t.Fatal(err)
		}
		res := d["result"].(map[string]any)
		ev, _ := res["evidence"].([]any)
		sn, _ := res["seen"].([]any)
		if len(ev) > refreshPartSize || len(sn) > refreshPartSize || len(b) > protocol.PageBytes {
			t.Errorf("%s: %d evidence entries, %d seen, %d bytes", d["subject"], len(ev), len(sn), len(b))
		}
		listed, seen, total = listed+len(ev), seen+len(sn), total+len(b)
	}
	if listed != repeated-1 || seen != observed || total <= protocol.PageBytes {
		t.Fatalf("the fetch listed %d evidence entries and %d seen in %d bytes; the case needs %d, %d and more than a page",
			listed, seen, total, repeated-1, observed)
	}
	c.rebuildChangesNothing(t)
	want := c.records()
	lost := c.logCommits(t, atBackup)
	c.restore(t, backup)
	r, _ := c.startRecovery(t, c.successor(t, a), nil)
	if st := statuses(r.upload(t, entries(lost))); st["joined"] == 0 || len(st) != 1 {
		t.Fatalf("the upload: %v", st)
	}
	sameRecords(t, want, c.records())
}

func chunkFeedFields() map[string]any {
	return map[string]any{"title": "Show", "description": nil, "author": nil, "language": nil, "link": nil, "image_url": nil, "type": nil,
		"funding": []any{}, "paged": false, "next_page_url": nil}
}
