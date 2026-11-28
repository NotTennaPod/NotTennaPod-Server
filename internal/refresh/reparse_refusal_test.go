package refresh

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/feed"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// A stored response the previous parser read and today's refuses (ntp-go/2
// refuses an XML declaration inside the document, as Android's Expat does;
// ntp-go/1 read it): the re-parse keeps the catalog, the podcast's state and
// its refresh status, records today's version so the response is not
// re-parsed again, fetches nothing and moves nothing. The next ordinary
// refresh then reports a still-broken feed as a parse error, keeping the
// catalog, and recovers once the feed is corrected.
func TestAResponseTodaysParserRefusesKeepsItsCatalog(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	fs := newFeedServer(t)
	t0 := e.clock.ms()
	fs.set(item{"One", t0 - 2*day, true}, item{"Two", t0 - day, true})
	p, _ := e.subscribe(fs.url("/feed"), nil)
	runDue(t, e.refresher(testFetcher(), Config{}))
	if e.episodeRecord(p, "One", "metadata") == "" || e.episodeRecord(p, "Two", "metadata") == "" {
		t.Fatalf("the first refresh did not file the episodes: %v", e.records())
	}
	outcome := func() storage.ReparseOutcome {
		t.Helper()
		var o storage.ReparseOutcome
		if err := e.svc.Store.Read(ctx, func(tx *storage.ReadTx) error {
			var err error
			o, err = tx.Account(e.account).ReparseOutcome(p)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return o
	}

	// The stored response as ntp-go/1 left it, with the misplaced declaration.
	fs.with(func(fs *feedServer) { fs.extra = `<?xml version="1.0"?>` })
	setStored(t, e, p, func(s *feed.StoredResponse) {
		s.ParserVersion = "ntp-go/1"
		fs.with(func(fs *feedServer) { s.Body = fs.body() })
	})
	var pe *feed.ParseError
	if _, err := feed.Parse(ctx, stored(t, e, p).Body, fs.url("/feed"), e.clock.Now()); !errors.As(err, &pe) {
		t.Fatalf("today's parser reads the stored response: %v", err)
	}
	records, status, row, head := e.records(), e.podcastRecord(p, "refresh_status"), e.row(p), e.head()
	fs.seen()
	reparser := e.refresher(testFetcher(), Config{})
	reparser.ReparseAll(ctx)
	if got := e.records(); !reflect.DeepEqual(got, records) {
		t.Errorf("the re-parse changed the catalog:\nbefore %v\nafter  %v", records, got)
	}
	if got := e.podcastRecord(p, "refresh_status"); got != status {
		t.Errorf("the re-parse changed the refresh status: %s, was %s", got, status)
	}
	if got := e.row(p); !reflect.DeepEqual(got, row) {
		t.Errorf("the re-parse changed the podcast's schedule: %+v, was %+v", got, row)
	}
	if got := e.head(); got != head {
		t.Errorf("the re-parse wrote facts: head %d, was %d", got, head)
	}
	if s, o := stored(t, e, p), outcome(); s.ParserVersion != feed.ParserVersion || o != (storage.ReparseOutcome{}) {
		t.Errorf("the refused response's version is %q (outcome %+v), not today's", s.ParserVersion, o)
	}
	if rs := fs.seen(); len(rs) != 0 {
		t.Errorf("the re-parse fetched: %v", rs)
	}
	reparser.ReparseAll(ctx)
	if got := e.records(); !reflect.DeepEqual(got, records) {
		t.Errorf("a second re-parse changed the catalog")
	}

	// The next ordinary refresh of the still-broken feed: a parse error, the catalog kept.
	r := e.refresher(testFetcher(), Config{})
	e.clock.Advance(time.Hour)
	if _, err := r.refresh(ctx, key{e.account, p}, true); err != nil {
		t.Fatal(err)
	}
	if got := e.podcastRecord(p, "refresh_status"); !strings.Contains(got, `"label":"parser_exception"`) {
		t.Errorf("the broken feed's refresh status: %s", got)
	}
	if e.episodeRecord(p, "One", "metadata") == "" || e.episodeRecord(p, "Two", "metadata") == "" {
		t.Errorf("a failed refresh lost episodes: %v", e.records())
	}

	// The corrected feed: the refresh reads it and files its new episode.
	fs.with(func(fs *feedServer) { fs.extra = "" })
	fs.set(item{"One", t0 - 2*day, true}, item{"Two", t0 - day, true}, item{"Three", t0 - minute, true})
	e.clock.Advance(time.Hour)
	if _, err := r.refresh(ctx, key{e.account, p}, true); err != nil {
		t.Fatal(err)
	}
	if got := e.podcastRecord(p, "refresh_status"); strings.Contains(got, `"label"`) {
		t.Errorf("the corrected feed's refresh status still reports an error: %s", got)
	}
	if !strings.Contains(e.episodeRecord(p, "Three", "metadata"), `"title":"Three"`) {
		t.Errorf("the corrected feed's new episode was not filed: %v", e.records())
	}
	if s := stored(t, e, p); s.ParserVersion != feed.ParserVersion {
		t.Errorf("the new response's version: %q", s.ParserVersion)
	}
}
