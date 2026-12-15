package export

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/feed"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/importer/androiddb"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/ops"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
)

// androidItem is a FeedItem as Android 3.12.1's refresh matches it.
type androidItem struct {
	identifier, title, url, mime string
	pub                          int64 // ms; 0: none
	duration                     int64 // ms
}

// identifyingValue is FeedItem.getIdentifyingValue: the item identifier, else
// the media's download URL, else the title.
func (it androidItem) identifyingValue() string {
	switch {
	case it.identifier != "":
		return it.identifier
	case it.url != "":
		return it.url
	}
	return it.title
}

func canonicalTitle(s string) string {
	return strings.NewReplacer("“", `"`, "”", `"`, "„", `"`, "—", "-").Replace(strings.TrimSpace(s))
}

// seemDuplicates is FeedItemDuplicateGuesser.seemDuplicates (3.12.1).
func seemDuplicates(a, b androidItem) bool {
	if a.identifier != "" && a.identifier == b.identifier {
		return true
	}
	if a.url == "" || b.url == "" {
		return false
	}
	if a.url == b.url {
		return true
	}
	day := func(ms int64) string { return time.UnixMilli(ms).UTC().Format("01/02/06") }
	dates := a.pub != 0 && b.pub != 0 && day(a.pub) == day(b.pub)
	d := a.duration - b.duration
	mime := func(m string) string {
		if i := strings.IndexByte(m, '/'); i >= 0 {
			return m[:i]
		}
		return m
	}
	mimes := a.mime == "" || b.mime == "" || mime(a.mime) == mime(b.mime)
	t := canonicalTitle(a.title)
	return t != "" && t == canonicalTitle(b.title) && dates && d < 10*60_000 && d > -10*60_000 && mimes
}

// androidMatch is FeedDatabaseWriter's search for a refreshed item among the
// saved ones: findById (the identifying value), else the duplicate guesser's
// guessDuplicate (the download URL, else a similar title, date, duration and
// MIME type). It returns the saved item's index, or -1: a new item.
func androidMatch(saved []androidItem, item androidItem) int {
	for i, s := range saved {
		if s.identifyingValue() == item.identifyingValue() {
			return i
		}
	}
	for i, s := range saved {
		if item.url != "" && s.url == item.url {
			return i
		}
	}
	for i, s := range saved {
		if canonicalTitle(s.title) == canonicalTitle(item.title) && seemDuplicates(s, item) {
			return i
		}
	}
	return -1
}

// TestGUIDAliasRefreshAfterImport: an episode first evidenced under
// one GUID that a lookup alias now matches under another (a feed that
// changed the item's GUID, PROTOCOL §9.7) is exported with its registered
// GUID; Android's next refresh of the current feed matches the exported row
// rather than adding a duplicate.
func TestGUIDAliasRefreshAfterImport(t *testing.T) {
	ctx := context.Background()
	const feedURL = "https://alias.example.invalid/feed.xml"
	pub := int64(1767268800000) // 2026-01-01T12:00:00Z
	for _, sameEnclosure := range []bool{true, false} {
		t.Run(fmt.Sprintf("same enclosure %v", sameEnclosure), func(t *testing.T) {
			e := newEnv(t)
			src := filepath.Join(t.TempDir(), "source.db")
			title, url, guid, mime := "The Episode", "https://cdn.example.invalid/old.mp3", "old-guid", "audio/mpeg"
			u, ft := feedURL, "Alias Show"
			lib := &androiddb.Library{Feeds: []androiddb.Feed{{ID: 1, Title: &ft, URL: u, KeepUpdated: true,
				Settings: androiddb.Settings{AutoDownload: 1, PlaybackSpeed: -1, SkipSilence: 1, MinimalDuration: -1},
				Episodes: []androiddb.Episode{{ID: 1, FeedID: 1, GUID: &guid, Title: &title, PubDate: pub, Read: 1, AutoDownload: true,
					Media: &androiddb.Media{ID: 1, URL: &url, Size: 1000, MimeType: &mime, Duration: 1_800_000, Position: 0,
						PlayedDuration: 1_800_000, LastPlayedTime: pub + 86_400_000, CompletionDate: pub + 86_400_000}}}}}}
			if err := androiddb.WriteLibrary(ctx, src, lib); err != nil {
				t.Fatal(err)
			}
			e.importFile(src)
			// The feed now lists the episode under a new GUID (and perhaps a new
			// enclosure), same title and date: the server's GUID-change match.
			enclosure := url
			if !sameEnclosure {
				enclosure = "https://cdn.example.invalid/new.mp3"
			}
			rss := `<rss version="2.0" xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd"><channel><title>Alias Show</title>` +
				`<item><title>The Episode</title><guid>new-guid</guid><pubDate>` + time.UnixMilli(pub).UTC().Format(time.RFC1123Z) +
				`</pubDate><itunes:duration>30:00</itunes:duration><enclosure url="` + enclosure + `" length="1000" type="audio/mpeg"/></item>` +
				`</channel></rss>`
			f, err := feed.Parse(ctx, []byte(rss), feedURL, time.UnixMilli(e.clock))
			if err != nil {
				t.Fatal(err)
			}
			e.clock += 3_600_000
			var podcast string
			if err := e.svc.ServerCommit(ctx, e.account, func(c *protocol.ApplyContext) error {
				var err error
				if podcast, err = c.Account.PodcastByAlias(contract.NormalizeURL(feedURL)); err != nil || podcast == "" {
					return fmt.Errorf("no podcast at %s: %v", feedURL, err)
				}
				rc, err := ops.CaptureRefresh(c, podcast)
				if err != nil {
					return err
				}
				return ops.ApplyServerFetch(c, ops.ServerFetch{PodcastID: podcast, GenerationID: rc.GenerationID, RefreshBy: rc.RefreshBy,
					RefreshID: "a1a5a1a5-0000-4000-8000-000000000001", FetchTime: e.clock, Feed: f, Bases: rc.Bases, Namespace: c.Namespace})
			}); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "export.db")
			e.export(path, roundTripExportTime)
			tables := readTables(t, path)
			if len(tables["FeedItems"]) != 1 {
				t.Fatalf("exported %d items, want the one episode", len(tables["FeedItems"]))
			}
			row, media := tables["FeedItems"][0], tables["FeedMedia"][0]
			str := func(v any) string { s, _ := v.(string); return s }
			saved := []androidItem{{identifier: str(row["item_identifier"]), title: str(row["title"]), url: str(media["download_url"]),
				mime: str(media["mime_type"]), pub: row["pubDate"].(int64), duration: media["duration"].(int64)}}
			current := androidItem{identifier: "new-guid", title: "The Episode", url: enclosure, mime: "audio/mpeg", pub: pub, duration: 1_800_000}
			if androidMatch(saved, current) != 0 {
				t.Errorf("Android's refresh would add the episode again: saved %+v, the feed's %+v", saved[0], current)
			}
		})
	}
}
